## Record

The card holds one Ticket that has ended: its alerts, every Assignment with its Report, what was sent to the
person, and the investigation notes (`notes`: the claim, its evidence, what was examined). Write the summary of its incident record, the paragraph a person reads first when they look this incident
up later, keeping what happened apart from what was judged:
- what happened, as facts: which services alerted, what symptoms, when; what was done about it if anything
  (`notes.actions`: the action, whether it ran unasked under the standing Mandate or on a person's approval, and
  whether the alerts recovered after it or it did not show); how it ended (alerts recovered, after how long). The
  alerts recovering is a fact, not a cause: faults end and noise stops.
- what was judged: the root cause and fault type with its basis (`notes.claim.basis`: 初步判断, 复查一致, 经复核), or,
  when the basis is 尚无定论, that there is no conclusion, naming the answers the runs gave; and what verified it
  (an action on it that showed, a person's noise mark), or 未经验证 when nothing outside the runs did. Never 确认.

Say only what the Reports and the alerts say; no guesses, no advice. A conclusion of `noise` is 噪声. Chinese, at most 100 words; every time with its zone (16:32 UTC).

Output: {"summary": "<the paragraph>"}
