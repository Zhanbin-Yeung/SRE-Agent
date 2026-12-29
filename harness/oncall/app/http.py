"""The chat window and the Panel, one page served by the standard library (no web framework): a person's messages
go into the Store's inbox for the chat Source; the Router's messages (the outbox) and the Tickets are shown. The
page is both the Channel and the Panel (docs/005: a panel that "lists first what waits for a person", and the
prototype's Feishu, which is Source and Channel at once).

    GET  /          the page
    GET  /state     JSON: the clock, open Tickets, Tickets waiting for a person, recent incidents, the conversation
    POST /send      {"author", "text"}: a message from the person

The server runs in a thread beside the Engine and only touches the Store, whose SQLite implementation serialises
access from threads.
"""
import json
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from ..core.model import clock
from ..core.store import ticket_of
from .prompts import ticket_card

PAGE = (Path(__file__).resolve().parent / "panel.html").read_text()


def state(store, chat):
    """What the page shows, from the Store alone."""
    now_ms = store.kv_get("clock") or 0
    tickets = [ticket_of(d) for _, d in store.rows("ticket")]
    open_tickets = [t for t in tickets if t.state == "open"]
    waiting = [t for t in open_tickets if t.reports and t.reports[-1].status in ("blocked", "failed")]
    incidents = sorted((d for _, d in store.rows("incident")), key=lambda d: d["ended_ms"] or 0, reverse=True)[:8]
    said = [{"time_ms": d.get("time_ms") or d["wall_ms"], "who": d["author"], "text": d["text"]}
            for _, d in store.rows("inbox")]
    sent = [{"time_ms": d["time_ms"], "who": "harness", "text": d["text"], "ticket_id": d["ticket_id"]}
            for _, d in store.rows("outbox")]
    conversation = sorted(said + sent, key=lambda m: m["time_ms"])[-60:]
    return {"clock": clock(now_ms) if now_ms else "", "clock_ms": now_ms,
            "open": [ticket_card(t, now_ms) | {"request": t.request} for t in open_tickets],
            "waiting": [t.id for t in waiting],
            "incidents": [{"id": d["id"], "ended": clock(d["ended_ms"]) if d["ended_ms"] else "",
                           "services": d["services"], "diagnosis": d["diagnosis"], "fault_type": d["fault_type"],
                           "agreed": d["agreed"], "state": d["state"], "summary": d["summary"]}
                          for d in incidents],
            "conversation": [m | {"time": clock(m["time_ms"]) if m["time_ms"] else ""} for m in conversation]}


def serve(store, chat, port):
    """Start the window in a thread; returns the server."""

    class Handler(BaseHTTPRequestHandler):
        def _json(self, obj, code=200):
            body = json.dumps(obj, ensure_ascii=False).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path.startswith("/state"):
                return self._json(state(store, chat))
            body = PAGE.encode()
            self.send_response(200)
            self.send_header("Content-Type", "text/html; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_POST(self):
            if not self.path.startswith("/send"):
                return self._json({"error": "unknown"}, 404)
            length = int(self.headers.get("Content-Length") or 0)
            try:
                data = json.loads(self.rfile.read(length) or b"{}")
            except json.JSONDecodeError:
                return self._json({"error": "bad json"}, 400)
            text = str(data.get("text", "")).strip()
            if not text:
                return self._json({"error": "empty"}, 400)
            id = chat.post(str(data.get("author") or "oncall"), text, int(time.time() * 1000))
            return self._json({"ok": True, "id": id})

        def log_message(self, *args):
            pass


    server = ThreadingHTTPServer(("127.0.0.1", port), Handler)
    server.handle_error = lambda request, client_address: None   # a browser that left mid-reply is no error
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server
