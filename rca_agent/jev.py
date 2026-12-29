"""Jev, TypeSafe AI's decision model (https://docs.typesafe.ai/api): a text and named options in, a probability per
option out, from a version that is pinned. Used to read which fault type a reason names (answers/type_reader.py) and
to pre-screen trajectories collected with private feedback (sft/triage_feedback.py). Needs TYPESAFE_API_KEY
(`source ~/.typesafe_env`)."""
import os
import time

import requests

URL = "https://api.typesafe.ai/v1/systemone"
MODEL = "jev-1.14.0"


def choice(state, instructions, criteria, long_context=False):
    """(chosen option, confidence, {option: probability}) for one choice question about `state`."""
    key = os.environ.get("TYPESAFE_API_KEY")
    if not key:
        raise RuntimeError("TYPESAFE_API_KEY is not set (source ~/.typesafe_env)")
    body = {"model": MODEL, "state": state, "questions": {"q": {
        "type": "choice", "instructions": instructions, "criteria": criteria}}}
    headers = {"Authorization": f"Bearer {key}"}
    if long_context:
        headers["TypeSafe-Danger-Zone-Long-Context"] = "true"
    for attempt in range(6):
        try:
            r = requests.post(URL, json=body, timeout=180, headers=headers)
        except requests.RequestException:      # many parallel readers: the server may drop a connection mid-handshake
            if attempt == 5:
                raise
            time.sleep(2 ** attempt)
            continue
        if r.status_code == 200:
            d = r.json()
            if d.get("model") != MODEL:
                raise RuntimeError(f"asked for {MODEL}, answered by {d.get('model')}")
            a = d["answers"]["q"]
            return a["choice"], float(a["confidence"]), a["probabilities"]
        if r.status_code in (429, 500, 502, 503, 504, 529):     # 529: TypeSafe overloaded (its errors page)
            time.sleep(2 ** attempt)
            continue
        raise RuntimeError(f"Jev error {r.status_code}: {r.text[:300]}")
    raise RuntimeError("Jev kept failing")
