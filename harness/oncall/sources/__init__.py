"""Sources (the prototype's src/sources): where Triggers come from, each on its lane.

    alerts.py   the alert stream of recorded injection events, replayed by timestamp: one event, or several as one
                stream (a live loop over the monitoring rules would be a further implementation)
    chat.py     a person's messages at the chat window, which is also the Channel
    live.py     the VM's recorder, now: the rules evaluated there every minute; telemetry exported on demand
"""
