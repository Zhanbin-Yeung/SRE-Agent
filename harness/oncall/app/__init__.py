"""The Router's side (the prototype's src/app): the main Session, its decisions and their cards, the Store, the
window and the runtime.

    client.py       the Router's model client (DeepSeek over HTTP; one try, then the Engine's fallback)
    session.py      the Router Session: a judgement on one card; a person's message as a chat with tools
    prompts.py      the cards an alert and a Ticket are summarised into; where prompts/ is
    assessment.py   Assessment: accept / attach / ignore a batch of candidate alerts
    replies.py      what a person is told after a Report or when a Ticket ends
    records.py      the Router's summary for a Ticket's incident record
    dispatch.py     a person's message: the chat window, the actions as tools, checked then carried out
    lookups.py      the Router's tools: queries over the Store it may run to answer a person
    ledger.py       the noise ledger: false alarms people marked, beside the same openings unmarked, for the Policy's editor
    incidents.py    the incident record itself: built from the Ticket, rendered as Markdown, ranked by likeness
    experience.py   the session worker's lessons across incidents: written on what verified a conclusion, read back
    store.py        the SQLite Store (core/store.py has the interface and the in-memory one)
    http.py         the chat window and Panel, served by the standard library (panel.html is the page)
    runtime.py      the composition root: Store, Session, Sources, Executor, Engine, window
"""
