"""The trainer: veRL's synchronous PPO trainer with Dr. GRPO advantages plus a turn-level credit from the policy's
own belief (the idea of IGPO, arXiv 2510.14967). scripts/train_rl.sh runs it:

    python -m rca_agent.rl.train <veRL hydra overrides>

Why a turn term: a rollout is ~16 turns and one answer, and the outcome advantage pushes all turns alike. On the
cases the policy sometimes solves, the typical error is the right component with the wrong mechanism: the evidence
that separates the two is in the tool outputs early, but the run settles on the wrong mechanism midway. The belief
b_t = log P(true answer | conversation after turn t) (rl/rollout.py) moves where a turn moves the investigation
towards or away from the truth.

For the turns t = 1 .. T-1 before the one that submits, s_t = b_t - b_{t-1}, and turn t's tokens get

    A + clip(weight x (s_t - mean_t s_t))

with A Dr. GRPO's outcome advantage (the reward minus its group's mean, not divided by the std), computed by veRL.
The s_t are raw differences, so a rollout's terms telescope: stating a conclusion early earns no more than reaching it
late. Centring on the rollout's own mean makes them sum to zero: the term says which turns helped, and how good the
rollout was is left to A. The clip keeps the sign of A: the term takes at most RHO of a non-zero A away, and is at
most `cap` in A's direction or where A = 0. The submitting turn and the labelling turn get only A: they are the answer
the reward judges. weight = 0 is plain Dr. GRPO (tests/test_rl.py).

veRL 0.9.1's v1 trainer computes the advantage from the rewards only; TurnCreditTrainer (trainer mode "turn_credit")
runs that and adds the turn terms to the stored advantages. TaskRunner registers the mode in the Ray actor that
builds the trainer (main_ppo.run_ppo's hook); veRL's files are not edited.
"""
import statistics

import numpy as np
import ray
import transfer_queue as tq
from tensordict import TensorDict
from verl.trainer.main_ppo import TaskRunnerV1
from verl.trainer.ppo.v1.trainer_sync import PPOTrainerSync
from verl.workers.utils.padding import response_to_nested

MODE = "turn_credit"
RHO = 0.5


def turn_scores(beliefs, scored):
    """s_1 .. s_scored from the beliefs before each reply (beliefs[k] = before reply k + 1)."""
    return [beliefs[k] - beliefs[k - 1] for k in range(1, scored + 1)]


def turn_terms(outcome, beliefs, scored, weight, cap):
    """The term added to each of the first `scored` turns of a rollout whose outcome advantage is `outcome`."""
    s = turn_scores(beliefs, scored)
    if weight == 0 or not s:
        return [0.0] * len(s)
    mean = statistics.fmean(s)
    lo, hi = (-RHO * outcome, cap) if outcome > 0 else (-cap, -RHO * outcome) if outcome < 0 else (-cap, cap)
    return [min(max(weight * (v - mean), lo), hi) for v in s]


def add_turn_terms(adv, mask, credits, weight, cap):
    """Advantages (B, L) with each rollout's turn terms added on its turns' tokens, and their statistics.
    `credits[i]` is rollout i's extra_fields["turn_credit"] (rl/rollout.py) or None."""
    adv = adv.clone()
    terms, outcomes, clipped = [], [], 0
    for i, c in enumerate(credits):
        nz = mask[i].nonzero()
        if not c or len(nz) == 0:
            continue
        a = float(adv[i, nz[0, 0]])
        outcomes.append(abs(a))
        xs = turn_terms(a, c["beliefs"], c["scored"], weight, cap)
        free = turn_terms(a, c["beliefs"], c["scored"], weight, float("inf"))
        for (start, end), x, f in zip(c["spans"], xs, free):
            adv[i, start:end] += x * mask[i, start:end]
            terms.append(abs(x))
            clipped += x != f
    term, outcome = float(np.mean(terms)) if terms else 0.0, float(np.mean(outcomes)) if outcomes else 0.0
    return adv, {"turn_credit/term_abs_mean": term, "turn_credit/outcome_abs_mean": outcome,
                 "turn_credit/term_to_outcome": term / outcome if outcome else 0.0,
                 "turn_credit/clipped_frac": clipped / len(terms) if terms else 0.0, "turn_credit/turns": len(terms)}


class TurnCreditTrainer(PPOTrainerSync):
    """veRL's synchronous trainer, plus the turn terms (algorithm.turn_credit.weight / .cap)."""

    def _compute_advantage(self, batch, metrics):
        batch = super()._compute_advantage(batch, metrics)
        tc = self.config.algorithm.get("turn_credit") or {}
        weight, cap = float(tc.get("weight", 0.0)), float(tc.get("cap", 0.0))
        metrics["turn_credit/weight"] = weight
        if weight == 0:
            return batch
        fields = tq.kv_batch_get(keys=batch.keys, partition_id=batch.partition_id,
                                 select_fields=["response_mask", "advantages", "extra_fields"])
        extra = fields["extra_fields"]
        credits = [(e or {}).get("turn_credit") for e in (extra.tolist() if hasattr(extra, "tolist") else extra)]
        padded = fields.select("response_mask", "advantages").to_padded_tensor()
        adv, stats = add_turn_terms(padded["advantages"], padded["response_mask"], credits, weight, cap)
        metrics.update(stats)
        tq.kv_batch_put(keys=batch.keys, partition_id=batch.partition_id, fields=TensorDict(
            {"advantages": response_to_nested(adv, fields["response_mask"])}, batch_size=len(batch)))
        return batch


@ray.remote
class TaskRunner(TaskRunnerV1.__ray_actor_class__):
    """veRL's TaskRunnerV1, registering TurnCreditTrainer as trainer mode MODE in its own process."""

    def run(self, config):
        from verl.trainer.ppo.v1 import trainer_base
        from rca_agent.rl.train import TurnCreditTrainer    # by module name, not a pickled copy
        trainer_base.TRAINER_REGISTRY.setdefault(MODE, TurnCreditTrainer)
        return super().run(config)


def main():
    import hydra
    from verl.trainer import main_ppo

    @hydra.main(config_path=main_ppo.__file__.rsplit("/", 1)[0] + "/config", config_name="ppo_trainer",
                version_base=None)
    def run(config):
        main_ppo.auto_set_device(config)
        main_ppo.validate_config(config=config, use_reference_policy=main_ppo.need_reference_policy(config),
                                 use_critic=main_ppo.need_critic(config))
        from rca_agent.rl.train import TaskRunner         # by module name, so Ray imports it in the actor
        main_ppo.run_ppo(config, task_runner_class=TaskRunner)
    run()


if __name__ == "__main__":
    main()
