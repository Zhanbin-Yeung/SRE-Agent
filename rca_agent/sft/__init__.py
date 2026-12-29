"""SFT: collect the teacher's trajectories, keep those the rubric passes, assemble the SFT set, train.

    collect_teacher.py      the teacher (DeepSeek) solves every training case N times -> data/trajectories/<dataset>/
    filter_trajectories.py  which trajectories become SFT data: the rubric's verdict (-> rubric.csv), their ranking,
                            the picks, and whether one collected with feedback is accepted
    triage_feedback.py      Jev pre-sorts trajectories collected with private feedback for the human review
    build_dataset.py        format the picked trajectories (sft_picks) -> data/sft/{train.jsonl, manifest.csv}
    count_tokens.py         token lengths with the student's tokenizer and chat template (vLLM environment)
    train.py                LoRA SFT; plot_training.py its curves
"""
