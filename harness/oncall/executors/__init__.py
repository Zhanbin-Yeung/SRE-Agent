"""Executors (the prototype's src/executor): what runs one Assignment. `run(source, ticket, now_ms)` investigates
the Ticket with the telemetry up to `now_ms` and returns a Report with the answer and how long the run took; the
Ticket draws its conclusion from its Reports and says which worker a run is for (core/tickets.py).

    rca_agent.py   the local worker: rca_agent's ReAct loop, unchanged, with the teacher (DeepSeek) or the trained
                   student (vLLM); every run starts from nothing
    session_worker.py
                   the session worker: the same loop and tools on a cloud model that keeps one conversation per
                   Ticket; third opinions, a person's messages and the choice of action on a conclusion
    oracle.py      answers from the injection record (and chooses the repair of the injection); for exercising
                   the harness without a model, never a result
    scripted.py    answers a fixed sequence of claims and texts, and chooses from a fixed preference (tests,
                   interaction scenarios)
    runbook.py     the actions that may act on a diagnosis and the only commands that may run: a reference for the
                   one choosing, and the boundary that refuses what cannot act on the diagnosis
    mitigate.py    the mitigation Executor: the chosen action on a Ticket's conclusion, run under the Policy's
                   standing Mandate or once a person approved, and its undo
"""
