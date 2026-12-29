"""Which reply tokens of a pair carry its preference: DPO token weights (1 counted, 0 not) for train.py --weights.

    ~/venv-vllm/bin/python -m rca_agent.dpo.focus [dir]     # <dir>/{train,heldout}.jsonl -> <dir>/focus.pt
                                                            # (default data/dpo/pairs)

A reply is the agent's note and its tool calls. Counted, on each side:
  - the note (what it concluded and what it will check next);
  - each call's tool name and the arguments that say what it looks at or what it concludes (KEEP_ARGS: the entity,
    metrics, keyword...; of a SQL query only its quoted values and the table it reads, the way query_metrics names an
    entity and metrics; submit_answer's root causes; choose_fault_type's labels);
then, among those, any run of MIN_SHARED or more tokens that the other side has too is not counted: the same words on
both sides carry no preference. Nor are the digit fragments that removal leaves between shared spans, nor, on the
chosen side, a call that repeats an earlier query of the run (a solved run that asked for the same series four times
would teach asking four times; a failed run's repeats stay counted and are pushed down).
Not counted: the chat template's tool-call format, the time window and paging of a query (in SQL also its timestamps,
aggregates, aliases and ordering, which are most of a query's tokens), and the answer's evidence, explanation and
reasoning trace, which restate what the run already showed.
Why: two continuations share most of their tokens (the same format and phrasing), and summed over all of them DPO
pulled both sides down together (likelihood displacement). What stays counted is the fault type picked, the reading
that decided the case and what each side chose to query.
"""
import difflib
import json
import re
from pathlib import Path

import torch

from ..sft.train import END, HDR, THINK, tokenizer
from .train import pair_encodings

ROOT = Path(__file__).resolve().parents[2]
MIN_SHARED = 4
FRAGMENT = 3
KEEP_ARGS = {"entity", "metrics", "metric", "service", "pod", "keyword", "level", "sql", "trace_id", "object", "type",
             "entity_type", "reason", "root_causes", "fault_types"}
CALL = re.compile(r"<function=([^>\n]+)>(.*?)</function>", re.S)
ARG = re.compile(r"<parameter=([^>\n]+)>\n(.*?)\n</parameter>", re.S)
SQL_TARGET = re.compile(r"'[^']*'|\b(?:FROM|JOIN)\s+(\w+)", re.I)     # its quoted values and the table it reads
TIME = re.compile(r"'\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}")


def decision_spans(text, repeats=True):
    """Character ranges of the counted parts of every assistant reply in a rendered conversation. repeats=False leaves
    out a call that asks for what an earlier call of the run already asked for (same tool, same counted arguments)."""
    out, pos, seen = [], 0, set()
    while (h := text.find(HDR, pos)) >= 0:
        s = h + len(HDR)
        s += len(THINK) if text.startswith(THINK, s) else 0
        e = text.index(END, s)
        reply = text[s:e]
        k = reply.find("<tool_call>")
        out.append((s, s + (k if k >= 0 else len(reply))))
        for c in CALL.finditer(reply):
            spans = [(s + c.start(1), s + c.end(1))]
            for m in ARG.finditer(c.group(2)):
                v = s + c.start(2) + m.start(2)
                if m.group(1) == "sql":
                    spans += [(v + q.start(1), v + q.end(1)) if q.group(1) else
                              (v + q.start(), v + q.end()) for q in SQL_TARGET.finditer(m.group(2))
                              if not TIME.match(q.group())]
                elif m.group(1) in KEEP_ARGS:
                    spans.append((v, v + len(m.group(2))))
            sig = tuple(text[a:b] for a, b in spans)
            if repeats or sig not in seen:
                out += spans
            seen.add(sig)
        pos = e + len(END)
    return out


def _side(p, side, enc, tok, repeats):
    """(target token ids, counted flags), in the trainer's target order."""
    cont = p[side] if isinstance(p[side], list) else [p[side]]
    msgs = [dict(m, loss=False) if m["role"] == "assistant" else m for m in p["prompt"]] + cont
    text = tok.apply_chat_template(msgs, tools=p["tools"], tokenize=False, enable_thinking=False)
    rendered = tok(text, return_offsets_mapping=True, add_special_tokens=False)
    ids, labels = enc
    assert rendered["input_ids"] == ids
    spans = decision_spans(text, repeats)
    tgt = [i for i in range(1, len(ids)) if labels[i] != -100]
    # a token overlapping a counted range counts (a tool name may share its first token with "<function=")
    return [ids[i] for i in tgt], [any(a < e and b > s for s, e in spans) for a, b in
                                   (rendered["offset_mapping"][i] for i in tgt)]


def _drop_fragments(ids, keep, tok):
    """Counted runs of at most FRAGMENT tokens without a letter (digits left between shared spans) are not counted."""
    i = 0
    while i < len(keep):
        if not keep[i]:
            i += 1
            continue
        j = i
        while j < len(keep) and keep[j]:
            j += 1
        if j - i <= FRAGMENT and not re.search(r"[A-Za-z]", tok.decode(ids[i:j])):
            keep[i:j] = [False] * (j - i)
        i = j


def weights(p, tok):
    # the chosen side's repeated queries are not reinforced; the rejected side's stay counted (pushed down)
    (ca, ka), (cb, kb) = [_side(p, side, enc, tok, side == "rejected")
                          for side, enc in zip(("chosen", "rejected"), pair_encodings(p, tok))]
    ia, ib = [i for i, k in enumerate(ka) if k], [i for i, k in enumerate(kb) if k]
    sm = difflib.SequenceMatcher(None, [ca[i] for i in ia], [cb[i] for i in ib], autojunk=False)
    for blk in sm.get_matching_blocks():
        if blk.size >= MIN_SHARED:
            for t in range(blk.size):
                ka[ia[blk.a + t]] = kb[ib[blk.b + t]] = False
    _drop_fragments(ca, ka, tok)
    _drop_fragments(cb, kb, tok)
    return torch.tensor(ka, dtype=torch.float32), torch.tensor(kb, dtype=torch.float32)


def main(d):
    tok, out, shares = tokenizer(), {}, []
    for name in ("train", "heldout"):
        for line in open(d / f"{name}.jsonl"):
            p = json.loads(line)
            try:
                wc, wr = weights(p, tok)
            except ValueError:              # longer than the trainer's MAX_LEN: the trainer skips it too
                continue
            out[p["id"]] = (wc, wr)
            shares.append((wc.mean().item(), wr.mean().item()))
    torch.save(out, d / "focus.pt")
    med = lambda xs: sorted(xs)[len(xs) // 2]
    print(f"{len(out)} pairs -> {d / 'focus.pt'}; counted share median chosen {med([a for a, _ in shares]):.0%}, "
          f"rejected {med([b for _, b in shares]):.0%}; pairs with a side at 0: {sum(1 for a, b in shares if not a or not b)}")


if __name__ == "__main__":
    import sys
    main(Path(sys.argv[1]) if len(sys.argv) > 1 else ROOT / "data/dpo/pairs")
