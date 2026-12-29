"""Which fault type a free text names, read by Jev (TypeSafe AI's decision model: a text and named options in, a
probability per option out; https://docs.typesafe.ai/api). Used wherever a text must be mapped onto a vocabulary of
fault types:
  eval/score.py                AIOps2025's and RCA100's own scoring judges the reason text, not a type picked from a
                               list (AIOps2025 README: keywords, else "取语义相似度最高值"; RCA100 gives the agent no list)
  rubric.py                    the type gate (a reason that plainly names another type than the one the agent chose fails it) and
                               whether it says the fault plainly (read with confidence)
  sft/collect_teacher.py       the blind label of a diagnosis written after private feedback
  dpo/relabel.py               which of two look-alike types a failed run's reason names (read_between)
Jev was chosen over an LLM asked to name the type (DeepSeek, the teacher's own model) and over embedding similarity:
it reads as accurately as the LLM, is from neither the teacher's nor the student's model family, returns a
calibrated confidence and is pinned to a version. Only the first WORDS words count, as in AIOps2025 (against keyword
stuffing). The options are the vocabulary's types with their one-line descriptions, plus "none".

Every reading is cached in data/labels/type_reads/<vocabulary>.jsonl, keyed by the model, the options and the text:
reruns and tests reuse it, and a score never changes once read. New texts need TYPESAFE_API_KEY
(`source ~/.typesafe_env`).
"""
import hashlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor
from functools import lru_cache
from pathlib import Path
from typing import NamedTuple

from .. import jev

ROOT = Path(__file__).resolve().parents[2]
CACHE = ROOT / "data/labels/type_reads"
MODEL = jev.MODEL
WORDS = 20
NONE = "none"
INSTRUCTIONS = "Which fault type does this root-cause reason name?"


class Reading(NamedTuple):
    type: str            # a type of the vocabulary, or "none"
    confidence: float


@lru_cache(maxsize=None)
def vocabulary(name):
    """type -> one-line description, for a dataset's vocabulary: AIOps2025's 18 types, our cases' types, RCA100's
    taxonomy (named as its fault ids name them, httpError5xx; answers.rca100.canonical compares them)."""
    if name == "aiops2025":
        from ..data.aiops2025.fault_types import FAULT_TYPE_DESCRIPTIONS
        return dict(FAULT_TYPE_DESCRIPTIONS)
    if name == "casegen":
        from ..data.casegen.fault_types import FAULT_TYPE_DESCRIPTIONS
        return dict(FAULT_TYPE_DESCRIPTIONS)
    if name == "rca100":
        t = json.loads((ROOT / "data/raw/RCA100/answer_key/taxonomy.json").read_text())
        return {k.split("-", 1)[1]: d["description"] for k, d in t["fault_definitions"].items()}
    raise ValueError(f"no fault-type vocabulary {name!r}")


def first_words(text, words=WORDS):
    return " ".join(str(text or "").split()[:words])


class Reader:
    def __init__(self, name):
        self.name = name
        self.criteria = {**vocabulary(name), NONE: "The reason names none of these fault types."}
        tag = hashlib.sha1(json.dumps([MODEL, INSTRUCTIONS, self.criteria], ensure_ascii=False).encode()).hexdigest()
        self.tag = tag[:12]
        self.path = CACHE / f"{name}.jsonl"
        self.lock = threading.Lock()
        self.cache = {}
        if self.path.exists():
            for line in open(self.path):
                r = json.loads(line)
                if r["tag"] == self.tag:
                    self.cache[r["text"]] = Reading(r["type"], r["confidence"])

    def _ask(self, text):
        typ, conf, _ = jev.choice(text, INSTRUCTIONS, self.criteria)
        return Reading(typ, conf)

    def read_many(self, texts, words=WORDS, workers=16):
        """A Reading per text (its first `words` words, or all of it with words=None); an empty text reads as none
        without asking."""
        cut = [first_words(t, words) if words else " ".join(str(t or "").split()) for t in texts]
        todo = sorted({t for t in cut if t and t not in self.cache})
        if todo:
            with ThreadPoolExecutor(workers) as ex:
                got = list(ex.map(self._ask, todo))
            with self.lock:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                with open(self.path, "a") as f:
                    for t, g in zip(todo, got):
                        self.cache[t] = g
                        f.write(json.dumps({"tag": self.tag, "model": MODEL, "text": t, "type": g.type,
                                            "confidence": g.confidence}, ensure_ascii=False) + "\n")
        return [self.cache[t] if t else Reading(NONE, 1.0) for t in cut]

    def read(self, text, words=WORDS):
        return self.read_many([text], words)[0]


@lru_cache(maxsize=None)
def reader(name):
    return Reader(name)


BETWEEN = CACHE / "between.jsonl"
BETWEEN_INSTRUCTIONS = "Which of these fault types does this root-cause reason describe?"
NEITHER = "neither"
_between, _between_lock = {}, threading.Lock()


def read_between(name, items, workers=32):
    """Jev on whole reasons against two named types of vocabulary `name` (and "neither"): items [(text, a, b)] ->
    [(choice, confidence, {option: probability})]. Used where the question is which of two look-alikes a reason
    names (dpo/relabel.py), not which of all the types: against the whole list Jev's top reading often
    lands on a third neighbour. Cached in data/labels/type_reads/between.jsonl, keyed by the model, the text and the
    options (with their descriptions, so the vocabularies never mix). More than ~100 parallel readers had the endpoint
    drop connections; 32 run cleanly."""
    desc = vocabulary(name)
    if not _between and BETWEEN.exists():
        for line in open(BETWEEN):
            r = json.loads(line)
            _between[r["key"]] = r

    def key_opts(text, a, b):
        opts = {t: desc[t] for t in sorted([a, b])}
        opts[NEITHER] = "The reason names neither of these two fault types, or does not tell them apart."
        return hashlib.sha1(json.dumps([MODEL, BETWEEN_INSTRUCTIONS, text, opts]).encode()).hexdigest(), opts

    def ask(item):
        k, opts = key_opts(*item)
        if k not in _between:
            c, conf, probs = jev.choice(item[0], BETWEEN_INSTRUCTIONS, opts)
            r = {"key": k, "choice": c, "conf": conf, "probs": probs}
            with _between_lock:
                _between[k] = r
                with open(BETWEEN, "a") as f:
                    f.write(json.dumps(r) + "\n")
        r = _between[k]
        return r["choice"], r["conf"], r["probs"]

    with ThreadPoolExecutor(workers) as ex:
        return list(ex.map(ask, items))
