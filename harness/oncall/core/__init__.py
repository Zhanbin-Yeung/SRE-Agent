"""The domain core, independent of any Source, model or Executor (the prototype's src/core):

    model.py     the objects: Trigger, Decision, Mandate, Ticket, Assignment, Report
    evals.py     the Gate (deterministic layer of Eval) and how candidates are batched for Assessment
    tickets.py   a Ticket's lifecycle: opening, Inputs, the conclusion drawn from its Reports, which worker a run
                 is owed to, the investigation notes, ending
    effects.py   stored work: what to do after a decision, written before it is done, retried when it fails
    store.py     the Store's interface, the in-memory Store, the objects as documents
    runs.py      where an Executor's run happens: inline in a replay, in the background at the window and live
    engine.py    the loop that runs one Source's stream through all of it on a simulated clock, and restarts
"""
