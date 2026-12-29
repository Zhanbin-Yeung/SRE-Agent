"""Where Assignments run: the prototype's Workers are sessions of their own that report back to the Router, so the
Router is never waiting on one (docs/003-execution.md). Here an Executor's run is a call that takes as long as the
investigation takes, so where it is called decides whether the Engine can do anything else meanwhile.

    inline        the run happens when it is started and its Report is there at once. For a replay without a pace:
                  its clock jumps to the next thing due, so there is nothing to answer in between.
    background    the run happens on a thread of its own; the Engine goes on taking alerts and a person's messages
                  and finds the Report when the run ends. For a paced Engine (the window, the live Source), where a
                  person asks "where are we" while the investigation is still going, takes the Ticket over, or
                  another incident starts. At most `workers` runs at a time; the rest wait their turn.

Either way a run that raises ends as a Report with the error (the Assignment fails, as in the prototype), and a
run is given a copy of its Ticket: the Engine keeps changing the Ticket while the run reads it. A run is cut
between two model requests, the only place a worker's loop waits long (its client wrapped in `Stoppable`): when
its Ticket is stopped (`cancel`: its Report would be dropped anyway, so the rest of the run is spent for nothing),
and when it has run longer than LIMIT_S (a request hanging on its retries, or a model that will not finish), so
the Assignment fails and the Ticket can run again instead of waiting on it for good. A Ticket a person took over
lets its run finish: what it finds is still the person's to read. Runs do not survive the process: the restart
rule ends them as `dropped` and launches again.
"""
import queue
import threading
import time

from .model import Report

LIMIT_S = 15 * 60       # a run's wall time before it is cut: about four times the longest run seen (student and cloud)
_current = threading.local()


class Stopped(Exception):
    """Raised in a run that should end now: its Ticket was stopped, or it ran past LIMIT_S."""


def stop_reason():
    """Why the run on this thread should end now, or '' (no run here, or it may go on)."""
    run = getattr(_current, "run", None)
    if run is None:
        return ""
    if run["cancel"].is_set():
        return run["why"]
    if time.monotonic() - run["started"] > LIMIT_S:
        return f"the run took longer than {LIMIT_S // 60} minutes"
    return ""


class Stoppable:
    """A chat client that asks, before each request, whether its run should end, and raises Stopped if so. A
    worker's loop catches it like any error: the episode ends there, with what it had."""

    def __init__(self, client):
        self.client = client

    def __getattr__(self, name):
        return getattr(self.client, name)

    def chat(self, messages, tools=None, **kw):
        why = stop_reason()
        if why:
            raise Stopped(why)
        return self.client.chat(messages, tools=tools, **kw)


class Runs:
    def __init__(self, background=False, workers=4):
        self.background = background
        self.in_flight = 0                       # started and not yet taken (the Engine's thread only)
        self._done = queue.SimpleQueue()
        self._slots = threading.BoundedSemaphore(workers)
        self._runs = {}                          # key -> the run's cancel event and why, while it runs

    def start(self, key, started_ms, run):
        """Start `run()` (-> Report) for the Assignment `key`, dispatched at `started_ms`."""
        self.in_flight += 1
        self._runs[key] = {"cancel": threading.Event(), "why": ""}
        if self.background:
            threading.Thread(target=self._do, args=(key, started_ms, run, True), daemon=True).start()
        else:
            self._do(key, started_ms, run, False)

    def cancel(self, key, why):
        """Cut the run of `key` at its next model request, if it is still going."""
        run = self._runs.get(key)
        if run is not None:
            run["why"] = why
            run["cancel"].set()

    def _do(self, key, started_ms, run, wait):
        if wait:
            self._slots.acquire()
        _current.run = self._runs[key]
        _current.run["started"] = time.monotonic()
        try:
            report = run()
        except Exception as exc:  # noqa: BLE001 - whatever broke the run, the Assignment fails with it
            report = Report(end_reason=f"error: {type(exc).__name__}: {exc}"[:300])
        finally:
            _current.run = None
            self._runs.pop(key, None)
            if wait:
                self._slots.release()
        self._done.put((key, started_ms, report))

    def take(self):
        """The runs that ended since last asked: [(key, started_ms, Report)]."""
        ended = []
        while True:
            try:
                ended.append(self._done.get_nowait())
            except queue.Empty:
                break
        self.in_flight -= len(ended)
        return ended
