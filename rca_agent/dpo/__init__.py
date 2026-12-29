"""Preference learning at the student's decision point, after SFT and before RL.

The SFT student's failures on its training cases are mostly the conclusion: the component, time and evidence are right
and the fault type is wrong. DPO teaches that decision from the student's own runs: from the same evidence, the
conclusion it reaches when it is right against the one it reached when it was wrong.

    resubmit.py   from the state before a failed run's submission, the student redoes the submission N times
                  -> data/trajectories/<dataset>_student/sft-epoch1-resubmit/
    relabel.py    AIOps2025 runs where only the label was wrong: the teacher's blind review, then a person checks each
                  pair (data/dpo/relabel_checked.txt)
    pairs.py      the training set: decision pairs (a right redo against a wrong submission on the same evidence) and
                  the checked relabels, dominant one-sided directions capped, a replay -> data/dpo/pairs/
    focus.py      which reply tokens of a pair carry its preference -> data/dpo/pairs/focus.pt
    train.py      DPO with a LoRA on the SFT model (the adapter off is the reference) -> runs/dpo/

The student's runs on the training cases come from eval/evaluate.py (--split train --samples 4) with the rubric's
verdict on each (rubric.csv beside them).
"""
