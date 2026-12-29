"""Evaluation: the student solves held-out cases as the agent and its trajectories are scored.

    evaluate.py   the one entry point: a model served by vLLM solves the cases of a split, then score.py scores them
    score.py      the scoring rules: OpenRCA's own evaluation, the AIOps2025 challenge's formula, RCA100's protocol, and
                  for our validation cases the rubric plus RCA100's protocol
"""
