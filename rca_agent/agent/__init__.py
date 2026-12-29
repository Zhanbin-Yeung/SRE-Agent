"""The agent: a ReAct loop over structured tools that read one case through the data layer. Teacher collection,
student rewriting, evaluation and RL all run this same code, so what the model sees in training is what it sees in
use; tests/test_agent.py replays collected trajectories and fails if any tool output or prompt changes.

    tools.py         the tools: topology, anomaly scan, metrics, logs, events, traces, metric dictionary, SQL, submit
    tool_schemas.py  the tool definitions the model sees (no imports, so the vLLM environment can read them too)
    prompts.py       everything else the model reads: system prompt, question, budget note, labelling turn
    loop.py          one episode: model turns and tool calls until submit_answer (at most 20 calls), then the
                     labelling turn that maps the diagnosis onto the dataset's fault types

Design: one query tool per kind of data, each comparing the question window with the 30 minutes before it; logs
grouped into templates with counts; outputs capped (4,000 characters) with paging hints; mistakes returned as
"ERROR: ..." with a hint instead of ending the episode; no tool ever names a root cause; no shell and no file access,
so answers cannot leak; simple parameters (entity IDs, times) that a small model learns easily. The fault-type list
is shown only after the agent submits, so it diagnoses from the data rather than picking from a list.

    from rca_agent.data import aiops2025
    from rca_agent.agent.tools import Context, call_tool
    ctx = Context(aiops2025.load_case("27956295-84"))
    print(call_tool(ctx, "scan_anomalies", {}))
"""
