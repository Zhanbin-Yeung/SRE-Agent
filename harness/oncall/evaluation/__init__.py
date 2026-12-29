"""Evaluation: replaying recorded events through the harness and grading the outcome. The only code that reads the
answer side (rca_agent's manifest and answer keys), to choose events and to score; nothing an Engine runs does.

    replay.py   command line: which events, which Executor, which accept mode; one event at a time or all as one
                stream, resumable; writes results/<name>/
    scenarios.py
                continuous-interaction scenarios with a scripted person at the window (takeover and asks, hand-back,
                references across two Tickets, a revised diagnosis, a dissent and its third opinion, a question for
                the session worker, questions after a Ticket ended and about ignored alerts, similar symptoms with different causes), each checked in code; writes results/scenarios/
    score.py    one event's record against its injection: false Tickets, the fault's Ticket, whether the first claim
                and what two runs agreed on were right, what a second opinion added, minutes to each message,
                messages per event
"""
