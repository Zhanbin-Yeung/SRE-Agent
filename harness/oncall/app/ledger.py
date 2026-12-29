"""The noise ledger: the Tickets people marked as false alarms, grouped by the alerts each opened on, beside the
other ended Tickets that opened on the same alerts and were not marked. It is for whoever edits the Policy by hand
(oncall/policy.py); nothing in the harness reads it to decide anything. The two counts go together because the
same opening can be a false alarm one day and the start of a fault the next: on the train replays, Tickets that
opened on checkout, frontend and frontend-proxy latency were false 5 times and a fault 32 times, so "marked as
noise 3 times" alone would invite a rule that hides faults.

    python -m oncall.app.ledger results/<run>/state
"""
import argparse

from ..core.store import ticket_of


def opening(ticket):
    """What a Ticket opened on: the services and alert rules of its first minute."""
    first = min(a.time_ms for a in ticket.alerts)
    return tuple(sorted({f"{a.service}: {a.title}" for a in ticket.alerts if a.time_ms == first}))


def noise_ledger(store):
    """Per opening that a person marked at least once: the marked Tickets and the ended ones not marked, most
    marked first."""
    marked = {d["ticket_id"] for _, d in store.rows("feedback") if d.get("kind") == "noise"}
    by = {}
    for _, d in store.rows("ticket"):
        t = ticket_of(d)
        if not t.alerts or t.state == "open":
            continue
        row = by.setdefault(opening(t), {"opening": list(opening(t)), "marked_noise": [], "not_marked": []})
        row["marked_noise" if t.id in marked else "not_marked"].append(t.id)
    rows = [r for r in by.values() if r["marked_noise"]]
    return sorted(rows, key=lambda r: (-len(r["marked_noise"]), len(r["not_marked"])))


def main():
    from .store import SqliteStore
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("store", help="a Store directory (results/<run>/state)")
    store = SqliteStore(ap.parse_args().store)
    rows = noise_ledger(store)
    if not rows:
        print("no Ticket was marked as a false alarm")
    for r in rows:
        print(f"marked {len(r['marked_noise'])} ({', '.join(r['marked_noise'])}), "
              f"not marked {len(r['not_marked'])} ({', '.join(r['not_marked']) or '-'})")
        for a in r["opening"]:
            print(f"    {a}")
    store.close()


if __name__ == "__main__":
    main()
