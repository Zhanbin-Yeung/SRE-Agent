"""oncall: an on-call harness around a root-cause-analysis agent, after the Super-agent domain model
(github.com/deepseek-ai/dsh-superagent-prototype, docs/): Source -> Trigger -> Eval (Gate, Assessment) -> Ticket ->
Assignment -> Executor -> Report -> a person. The agent (rca_agent's ReAct loop and its trained student) is used
unchanged as the Executor; everything here decides what reaches it, when, and what a person is told.

Packages, laid out as the prototype's src/:
    core/        the domain: model, Gate and batching, Ticket lifecycle, stored work, the Store's interface, the
                 Engine (with restarts)
    policy.py    the Policy: accept mode (off / observe / auto), the rules Assessment judges by
    app/         the Router Session and its decisions (Assessment, replies, records, dispatch) with their cards;
                 the SQLite Store; the chat window and Panel; the runtime. Prompts live in ../prompts/
    sources/     the alert stream of recorded events (one event or many as a stream), the chat window's messages,
                 the VM's live alerts
    executors/   rca_agent's loop (teacher or student), an oracle for exercising the flow, the runbook and the
                 mitigation Executor
    vm/          the VM the shop runs on, over SSH: the live alert script, exports, the actions
    evaluation/  replay and scoring; the only code that reads the answer side

The agent's package, rca_agent, is imported from the repository root (RCA_AGENT, default: the folder above harness/).
"""
import os
import sys
from pathlib import Path

RCA_AGENT = Path(os.environ.get("RCA_AGENT", Path(__file__).resolve().parents[2]))
if str(RCA_AGENT) not in sys.path:
    sys.path.insert(0, str(RCA_AGENT))
