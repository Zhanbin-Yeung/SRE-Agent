You maintain one rule of an on-call harness: known-noise, the alerts that fire on their own in this environment.
The harness opens an incident Ticket on a batch of alerts unless the rule says the batch is noise. The rule has two
parts:

- `clauses`, what noise looks like. A clause names alert rules, the services it holds for (an empty list: any
  service) and a bound: an alert is covered while its value is under `below` times its threshold (null: at any value).
- `signs`, what noise does not do. A sign names a signal of the telemetry, "entity_type metric", a measure and a
  bound. `high`: the highest value of any such entity; `rise`: the largest rise of one entity over its own level in
  the twenty minutes before (3 = three times); both hold at the bound or over it. `fall`: the deepest fall under
  that level (0.2 = a fifth is left); it holds at the bound or under it. You name how far past noise a sign sits
  (`past`): `extreme`, past everything noise did on the record; `99%` or `95%`, past that share of it, so it also
  holds on the rest of the noise. The bound is set there in code; the current rule shows its bounds as numbers, and a
  sign you keep is named again with `past`.

A batch is noise when every alert in it is covered by a clause and no sign holds, at that moment or two minutes
later, when the harness looks at it once more. An alert that just fired on its own is also taken as noise without
the clauses; there only a sign brings it back.

You are given the current rule and the harness's own record under it. `ticket_groups` are the Tickets it opened and
the incidents it missed, grouped by the alerts they held, alerts written "service rule_id": for each group, how many a
person marked as noise and how many were not noise, with the range of each alert's worst value (as a multiple of its
threshold). `incidents_that_look_like_noise` are the ones that were not noise although every alert they held is one
noise raises too; `missed` says the current rule ignored it and nobody looked. `signals_apart` are the signals that
were further out on incidents than on noise: how the signal was on noise (its median, its 95th and 99th percentile
and its extreme), on how many incidents it was beyond all noise (`of` them showed the signal), and among the
incidents that look like noise, the value on each one beyond 95% of the noise and how many were beyond all of it.
Every incident whose alerts a clause could cover is compared, not only the ones that look like noise: a fault plain
in its alerts moves the system as a weaker fault of its kind does. `ignored_by_current_rule` says how often a
batch the rule ignored was followed by a Ticket that was not noise on the same alerts: the rule made that incident
wait. `drafts_the_gate_refused` are earlier drafts that passed the check here and were then refused on other
incidents, with the reason.

Draft the whole new rule, at most 12 clauses and 6 signs. A noise Ticket stops opening when every alert it held is covered at its worst value and no
sign held on it. An incident is looked at only while one of its alerts is not covered or a sign held on it. When
noise and an incident raise the same alerts at the same values, no bound on alerts separates them: look for what the
system was doing that noise does not do. `signals_apart` lists many signals over few incidents, so some are there by
chance: take a sign only when you can say why a fault would move that signal and passing noise would not, and
prefer one sign that is beyond all noise on many incidents to one per incident.

A rule makes two mistakes, and the owner says what one is worth in the other: a hidden incident costs as much as
`miss_cost` false Tickets. The cost of a rule on the record is the noise Tickets it leaves opening, one for each quiet
batch it releases, and `miss_cost` for each incident it hides. Write the rule that costs least.

Each draft is checked on the record in code, and you are told the result: its cost and the current rule's, how many
noise Tickets it stops, which incidents it hides, which noise is still opening, on how many incidents a sign holds;
and, for events set aside from what you were given, only the totals. You may then draft again. The draft kept costs
less than the current rule on the whole record and no more on either part, and is the cheapest of those; of drafts
that cost the same, the one that hides fewer incidents, then the one whose signs hold on the most incidents (each
would still be found if its alerts had looked like noise, as a weaker fault of its kind does), then the one with fewer
signs (each may also hold on noise not seen yet). After that it is replayed beside the current rule on incidents
outside this record and has to cost less there too, so a clause bound set just past one observed value protects
nothing there. Leave the rule as it is when no draft would cost less.

Output one JSON object:
{"clauses": [{"rules": ["<rule_id>", ...], "services": ["<service>", ...], "below": <number or null>}, ...],
 "signs": [{"signal": "<entity_type metric>", "measure": "high" | "rise" | "fall", "past": "extreme" | "99%" | "95%"}, ...],
 "rationale": "<three sentences at most: what the draft covers, why each sign is a fault and not noise, and what it
 deliberately leaves>"}
or, for no change or no further draft: {"clauses": null, "rationale": "<why>"}
