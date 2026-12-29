"""The Router Session: a judgement asked on its card alone, a person answered as a chat with tools (Dispatch),
the chat window's actions, and the records the `read` tool serves.

    python -m pytest tests
"""
import json

from oncall.app.session import RouterSession
from oncall.core.engine import Engine
from oncall.core.store import MemoryStore
from oncall.executors.oracle import OracleExecutor
from oncall.policy import Policy
from oncall.sources.alerts import AlertReplay
from helpers import EVENT, FakeClient, ScriptedAssessment, ScriptedDispatch, ScriptedReplies, act, engine, said, utc_ms


def test_session_judgement_alone_person_as_chat():
    """A judgement is the system prompt and its card, nothing else; a person's message is the chat window so far,
    what they wrote and a card, with tools until the Router answers in plain text (its thinking sent back within
    the request); only the model call is kept."""
    client, store = FakeClient(), MemoryStore()
    session = RouterSession(client, store, Policy())
    for i in range(3):
        session.ask("admission", {"batch": i})
    assert [len(m) for m in client.sent] == [2, 2, 2]                 # system and card, every time
    assert client.sent[-1][0]["content"].rstrip().endswith(Policy().rules[-1][1])   # the Policy section is last
    assert json.loads(client.sent[-1][1]["content"]) == {"ask": "admission", "batch": 2}
    call = {"id": "c1", "type": "function", "function": {"name": "takeover", "arguments": json.dumps({"ticket_id": "t001"})}}
    client.script = [{"content": "", "reasoning_content": "接手", "tool_calls": [call]}, {"content": "[t001] 你来处理。"}]
    chat = [{"role": "user", "content": "[2026-10-21 07:30:00 UTC] me: 现在怎么样"},
            {"role": "assistant", "content": "[2026-10-21 07:30:00 UTC] 没有开着的工单。"}]
    text, calls = session.converse(chat, ["[2026-10-21 07:35:00 UTC] me: t001 我接手"], {"open_tickets": []},
                                   tools=[], run_tool=lambda name, args: {"done": True})
    first, second = client.sent[-2], client.sent[-1]
    assert [m["role"] for m in first] == ["system", "user", "assistant", "user", "user"]
    assert first[1:3] == chat and first[3]["content"].endswith("t001 我接手")
    assert second[5]["reasoning_content"] == "接手" and second[6]["role"] == "tool"
    assert text == "[t001] 你来处理。" and calls == [{"name": "takeover", "args": {"ticket_id": "t001"},
                                                  "result": {"done": True}}]
    assert [d["kind"] for _, d in store.rows("model_call")] == ["admission"] * 3 + ["dispatch"]


def test_dispatch_looks_up_then_answers():
    """A person's question: the Router asks for a lookup, the Session runs it, the Router answers from the rows."""
    from oncall.app.dispatch import Dispatch
    from oncall.core.model import Trigger
    e, _ = engine()
    e.run()
    call = {"id": "c1", "type": "function", "function": {"name": "read", "arguments": json.dumps({"resource": "ticket/t002"})}}
    client = FakeClient([{"content": "", "tool_calls": [call]}, {"content": "[t002] 根因 payment。"}])
    session = RouterSession(client, e.store, Policy())
    route = Dispatch(session, e.store, Policy()).route([Trigger("chat/1", "chat", utc_ms(7, 40, 0), kind="message",
                                                                 text="t002 怎么样了", author="me")],
                                                        e.tickets, utc_ms(7, 40, 0))
    assert route["text"] == "[t002] 根因 payment。" and route["actions"] == []
    tool_msg = client.sent[1][-1]                             # the lookup's rows went back as a tool message
    assert tool_msg["role"] == "tool" and json.loads(tool_msg["content"])["diagnosis"] == "payment"
    call_row = e.store.rows("model_call")[-1][1]
    assert call_row["tools"][0]["name"] == "read" and call_row["kind"] == "dispatch"


def test_staged_actions_are_checked_when_called():
    """An action is checked against the Tickets as the earlier actions of the same message leave them, and only
    recorded; the Engine carries them out with the answer."""
    from oncall.app.dispatch import Staged
    e, _ = engine()
    e.run(stop_ms=utc_ms(7, 35, 0))
    staged = Staged(e.tickets, Policy())
    assert staged.run("takeover", {"ticket_id": "t002"})["done"]
    assert not staged.run("takeover", {"ticket_id": "t002"})["done"]          # already the person's
    assert not staged.run("approve", {"ticket_id": "t002"})["done"]           # nothing proposed
    assert staged.run("open", {"minutes": 5})["result"].startswith("investigation t003 opens")
    assert staged.run("stop", {"ticket_id": "t002"})["done"] and not staged.run("rerun", {"ticket_id": "t002"})["done"]
    assert not staged.run("attach", {"ticket_id": "t009"})["done"]
    assert [a["action"] for a in staged.actions] == ["takeover", "open", "stop"]
    assert e._ticket("t002").handler == "" and e._ticket("t002").state == "open"   # nothing done yet


def test_admission_card_names_no_recording():
    """An alert on Assessment's card has no id: a replayed id carries the recording's name, the injected fault."""
    from oncall.app.prompts import alert_card
    card = json.dumps([alert_card(t) for t in AlertReplay(EVENT).triggers()[:5]], ensure_ascii=False)
    assert "paymentFailure" not in card and EVENT not in card and '"time": "2026-10-21 07:' in card


def test_messages_taken_together_are_answered_together():
    """Two messages the chat Source hands over at once are one request: the Router sees both, its actions use both,
    and each message is disposed of."""
    from oncall.sources.chat import ChatSource
    store = MemoryStore()
    chat = ChatSource(store)
    dispatch = ScriptedDispatch([said("[t002] 你来处理，恢复时告诉你。", act("takeover", "t002"),
                                      act("notify", "t002", when="recovered"))])
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
               dispatch=dispatch, chat=chat, store=store, log=lambda s: None)
    e.run(stop_ms=utc_ms(7, 35, 0))
    chat.post("me", "t002 我接手", 0)
    chat.post("me", "恢复了告诉我", 0)
    e.receive(utc_ms(7, 35, 10))
    t = e._ticket("t002")
    assert dispatch.seen == [["t002 我接手", "恢复了告诉我"]]
    assert t.handler == "me" and t.asks[0]["when"] == "recovered" and t.asks[0]["text"] == "t002 我接手\n恢复了告诉我"
    assert [store.get("disposition", f"chat/{i}")["outcome"] for i in (1, 2)] == ["takeover+notify"] * 2


def test_chat_window_left_out_names_its_tickets():
    """Past CHAT_CHARS the oldest page is left out; one line in its place says from when the window starts and names
    the Tickets the left-out messages were about, by what they opened on; it stays the same until the next cut."""
    from oncall.app.dispatch import CHAT_CHARS, Dispatch
    from oncall.core.model import Trigger
    e, _ = engine()
    e.run()
    store, d = e.store, Dispatch(None, e.store, Policy())
    for i in range(30):                                   # ~33k characters, half of them about t002
        store.put("outbox", f"x{i:02d}", {"ticket_id": "t002" if i < 15 else "", "text": "[t002] " * 0 + "x" * 1100,
                                         "time_ms": utc_ms(8, 0, i)})
    store.insert("inbox", {"author": "me", "text": "t001 是什么", "taken": 1, "time_ms": utc_ms(8, 0, 1)})
    now = utc_ms(9, 0, 0)
    ask = [Trigger("chat/99", "chat", now, kind="message", text="?", author="me")]
    assert not d.chat(ask, e.tickets, now)[0]["content"].startswith("[The chat window")   # not over yet
    for i in range(30, 40):
        store.put("outbox", f"x{i:02d}", {"ticket_id": "", "text": "y" * 1100, "time_ms": utc_ms(8, 1, i - 30)})
    window = d.chat(ask, e.tickets, now)
    note = window[0]["content"]
    assert note.startswith("[The chat window starts at 2026-10-21 08:0") and "t002 (opened on checkout:" in note
    assert "t001 (opened on" in note and sum(len(m["content"]) for m in window[1:]) <= CHAT_CHARS
    store.put("outbox", "x99", {"ticket_id": "", "text": "z", "time_ms": utc_ms(8, 2, 0)})
    assert d.chat(ask, e.tickets, now)[0]["content"] == note                              # same until the next cut


def test_person_instructions():
    """Stop, mark as noise, and open an investigation on request; a message to a blocked Ticket runs it again."""
    from oncall.sources.chat import ChatSource
    store = MemoryStore()
    chat = ChatSource(store)
    dispatch = ScriptedDispatch([said("[t001] 已按误报停止。", act("noise", "t001")),
                                 said("[t002] 已开始排查。", act("open", minutes=10)),
                                 said("[t003] 收到。", act("attach", "t003"))])
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(answer_from=2), ScriptedAssessment(), ScriptedReplies(),
               dispatch=dispatch, chat=chat, store=store, log=lambda s: None)
    e.run(stop_ms=utc_ms(7, 29, 0))                           # t001 (the noise burst) is open
    chat.post("me", "t001 是误报，别管了", 0)
    chat.post("me", "看一下 payment 最近 10 分钟", 0)
    now = utc_ms(7, 30, 0)
    with store.transaction():
        e._set_clock(now)
        for m in chat.take(now):
            e._triggers([m], now)
    e.effects.run_due(now, e._prepare, e._apply, e._gave_up, e.log)
    t1, req = e._ticket("t001"), e._ticket("t002")            # the request opened t002
    assert t1.state == "stopped" and t1.end_reason.startswith("marked as noise by me")
    assert store.rows("feedback")[0][1]["ticket_id"] == "t001" and store.get("incident", "t001")
    assert req.request == "看一下 payment 最近 10 分钟" and req.mandate.strength == "explicit"
    assert req.window == (now - 10 * 60000, now) and req.event_id == EVENT and req.running
    assert [d["text"] for _, d in store.rows("outbox")] == ["[t001] 已按误报停止。", "[t002] 已开始排查。"]
    e.run(stop_ms=utc_ms(7, 35, 30))                          # t003 opened on the fault at 07:34:28; its first run
    fault = e._ticket("t003")                                 # ... finds nothing (answer_from=2): blocked at 07:35:28
    assert fault.reports[-1].status == "blocked" and not fault.running
    chat.post("me", "t003 再查一下", 0)
    now = utc_ms(7, 35, 40)
    with store.transaction():
        e._set_clock(now)
        for m in chat.take(now):
            e._triggers([m], now)
    e.effects.run_due(now, e._prepare, e._apply, e._gave_up, e.log)
    assert fault.inputs[0].text == "t003 再查一下" and fault.running   # the message released the blocked Ticket
    e.run()
    assert fault.state == "ended" and fault.diagnosis == "payment"
    assert req.state == "open" and req.reports[-1].status == "blocked"   # the request found nothing: waits for the person
    dispatch.routes.append(said("[t002] 再查一次。", act("rerun", "t002")))
    chat.post("me", "t002 再查一次", 0)
    now = e.now_ms + 1000
    with store.transaction():
        e._set_clock(now)
        for m in chat.take(now):
            e._triggers([m], now)
    e.effects.run_due(now, e._prepare, e._apply, e._gave_up, e.log)
    e.run()
    assert req.state == "ended" and req.end_reason == "answered" and req.diagnosis == "payment"
    assert store.get("incident", "t002")["request"] == "看一下 payment 最近 10 分钟"


def test_takeover_handback_and_asks():
    """A person takes a Ticket over (nothing runs or is proposed, the alerts are still watched), asks to be told
    when it recovers, hands it back (it runs again); the ask is fulfilled by the recovery and put to the replies."""
    from oncall.executors.mitigate import FakeCommands, Mitigation
    from oncall.sources.chat import ChatSource
    store = MemoryStore()
    chat = ChatSource(store)
    dispatch = ScriptedDispatch([said("[t002] 你来处理，恢复时告诉你。", act("takeover", "t002"),
                                      act("notify", "t002", when="recovered")),
                                 said("[t002] 交回，继续查。", act("handback", "t002"))])
    replies = ScriptedReplies()
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), replies, dispatch=dispatch,
               chat=chat, mitigation=Mitigation(FakeCommands()), store=store, log=lambda s: None)
    e.run(stop_ms=utc_ms(7, 35, 0))                           # t002's first run is in progress
    fault = e._ticket("t002")
    chat.post("me", "支付我接手了，恢复了告诉我", 0)
    now = utc_ms(7, 35, 10)
    with store.transaction():
        e._set_clock(now)
        for m in chat.take(now):
            e._triggers([m], now)
    e.effects.run_due(now, e._prepare, e._apply, e._gave_up, e.log)
    assert fault.handler == "me" and fault.asks[0]["when"] == "recovered" and fault.asks[0]["done_ms"] is None
    e.run(stop_ms=utc_ms(7, 37, 0))                           # the run ends 07:35:28; later alerts arrive 07:36:28
    assert len(fault.assignments) == 1 and len(fault.alerts) == 7 and not fault.running   # no re-run, still subscribed
    assert not fault.proposal and fault.conclusion["state"] == "preliminary"
    from oncall.core.tickets import notes
    assert notes(fault)["owes"].startswith("nothing from the harness: me handles it")
    chat.post("me", "t002 交回给你", 0)
    now = utc_ms(7, 37, 10)
    with store.transaction():
        e._set_clock(now)
        for m in chat.take(now):
            e._triggers([m], now)
    e.effects.run_due(now, e._prepare, e._apply, e._gave_up, e.log)
    assert fault.handler == "" and fault.running                # handed back: the owed run starts
    e.run()
    assert fault.state == "ended" and fault.agreed and fault.proposal["state"] == "proposed"
    assert fault.asks[0]["done_ms"] == fault.ended_ms
    assert ("t002", "ended", "支付我接手了，恢复了告诉我") in replies.asks_seen
    assert any(d["text"] == "[t002] recovered, as you asked" for _, d in store.rows("outbox"))
    record = store.get("incident", "t002")
    assert record["handler"] == "" and record["asks"][0]["done_ms"] and \
        any(x["what"].startswith("me asked to be told when recovered") for x in record["timeline"])


def test_what_a_person_on_call_asks_first_is_in_the_cards():
    """How bad it is, what to do and at what risk, what changed: the first message's card carries the alerts' values,
    the proposal says its risk, its way back and how far the alerts have recovered, there is one proposal per Ticket
    for the session worker to assess, and an action that really ran is a recent change at the next admission."""
    from oncall.app.prompts import alerts_by_service, ended_card
    from oncall.core import tickets as lifecycle
    from oncall.executors import runbook
    from oncall.executors.mitigate import FakeCommands, Mitigation
    from oncall.executors.rca_agent import notes_lines
    from oncall.sources.chat import ChatSource
    assert "副本" in runbook.build("config", "currency", "podCrashLoop").risk
    assert runbook.build("flag_off", "payment", "codeDefect").undo
    assert runbook.build("escalate", "rca-worker3", "nodeCpuHigh").risk == ""          # an escalation risks nothing

    store = MemoryStore()
    chat = ChatSource(store)
    e = Engine(AlertReplay(EVENT), Policy(auto_actions=()), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
               chat=chat, dispatch=ScriptedDispatch([said("[t002] 批准。", act("approve", "t002"))]),
               mitigation=Mitigation(FakeCommands(), rehearsal=False), store=store, log=lambda s: None)
    e.run(stop_ms=utc_ms(7, 37, 30))
    fault = e._ticket("t002")
    groups = alerts_by_service(fault)
    seen = {g["service"]: g["rules"] for g in groups}
    assert set(seen) == {"accounting", "checkout", "fraud-detection", "payment"}
    assert seen["checkout"]["错误率告警"].endswith("(threshold 5)") and float(seen["checkout"]["错误率告警"].split()[0]) > 5
    assert sum(g["alerts"] for g in groups) == len(fault.alerts) and groups[0]["first"].endswith(" UTC")
    assert [g["first"] for g in groups] == sorted(g["first"] for g in groups)
    proposed = next(d["text"] for _, d in store.rows("outbox") if d["text"].startswith("[t002] 建议动作"))
    assert "风险：" in proposed and "撤销：" in proposed and "条告警已恢复 0 条" in proposed
    n = lifecycle.notes(fault)
    assert n["proposal"]["state"] == "proposed" and n["proposal"]["risk"] and not n["actions"]
    assert any(x.startswith("- action proposed (proposed): 把 payment 的 1 个功能开关") for x in notes_lines(fault))
    chat.post("me", "批准 t002", 0)
    e.receive(utc_ms(7, 38, 0))
    assert lifecycle.notes(fault)["actions"][0]["rehearsal"] is False
    assert any("action run at 07:38:00 UTC" in x for x in notes_lines(fault))
    e.run()
    # what the harness did is on the ended Ticket the next admission sees, with what the alerts did after it
    card = ended_card(fault, fault.ended_ms + 60000)
    assert card["actions"] == ["flag_off on payment"] and card["outcome"] == "recovered"


def test_lookups_recall_what_was_done():
    """What the Router can recall of the past is what the lookups return: a Ticket with its actions and whether they
    showed, a run with its evidence lines, the incidents that ended in a window; no tool repeats the card."""
    from oncall.app.lookups import TOOLS, Lookups
    from oncall.executors.mitigate import FakeCommands, Mitigation
    store = MemoryStore()
    e = Engine(AlertReplay(EVENT), Policy(), OracleExecutor(), ScriptedAssessment(), ScriptedReplies(),
               mitigation=Mitigation(FakeCommands(), rehearsal=False), store=store, log=lambda s: None)
    e.run()
    now, lk = e.now_ms, Lookups(store, e.tickets)
    assert [t["function"]["name"] for t in TOOLS] == ["read"]
    ticket = lk.read("ticket/t002", now)
    assert ticket["actions"][0]["action"] == "flag_off on payment" and ticket["actions"][0]["mandate"] == "standing"
    assert ticket["actions"][0]["ran"] == "ok" and ticket["actions"][0]["showed"] in ("yes", "no")
    assert ticket["marked_noise"] is False
    assert lk.read("ticket/t002/runs", now)[0]["evidence"]
    ended = lk.read("incidents?minutes=30", now)
    assert {d["id"] for d in ended} == {t.id for t in e.tickets if t.ended_ms and t.ended_ms >= now - 30 * 60_000}
    assert lk.read("incidents?minutes=30", now + 60 * 60_000) == []
    assert "resources" in lk.read("ticket/t002/whatever", now)
    worker = Lookups(store, e.tickets, scope="t002")   # a session worker: its Ticket, the ended ones, incidents, runbook
    assert worker.read("ticket/t002", now)["id"] == "t002" and "outside what" in worker.read("alerts", now)["error"]
    record = worker.read("incident/t002", now)
    assert record["actions"][0]["action"] == "flag_off on payment" and any("flag_off" in x for x in record["timeline"])
    assert worker.read("runbook", now)["diagnosis"] == "payment (httpError5xx)"
    assert worker.read("runbook?service=currency&fault=podCrashLoop", now)["diagnosis"] == "currency (podCrashLoop)"
    assert "no incident record" in worker.read("incident/t404", now)["error"]
    assert next(d for d in ended if d["id"] == "t002")["actions"][0]["action"] == "flag_off on payment"
