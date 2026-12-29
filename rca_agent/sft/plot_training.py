"""Training curves of an SFT run, from the per-step log train.py writes (<run>/log.jsonl).

    python -m rca_agent.sft.plot_training runs/sft          # -> runs/sft/training.png

Three panels on one step axis (loss, learning rate, gradient norm): their scales differ, so they are not put on one
plot with two y-axes. Vertical rules mark epoch boundaries; each epoch is labelled with its mean loss.
"""
import json
import sys
from pathlib import Path

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402

SURFACE, GRID, TEXT, TEXT_2, SERIES = "#fcfcfb", "#e4e3df", "#0b0b0b", "#52514e", "#2a78d6"


def plot(run):
    run = Path(run)
    rows = [json.loads(line) for line in open(run / "log.jsonl")]
    steps = [r["step"] for r in rows]
    epochs = sorted({r["epoch"] for r in rows})
    plt.rcParams.update({"font.size": 10, "text.color": TEXT, "axes.labelcolor": TEXT_2, "xtick.color": TEXT_2,
                         "ytick.color": TEXT_2, "axes.edgecolor": GRID, "axes.linewidth": 1})
    fig, axes = plt.subplots(3, 1, figsize=(9, 7.5), sharex=True, facecolor=SURFACE,
                             gridspec_kw={"height_ratios": [2.2, 1, 1], "hspace": 0.35})
    panels = [("loss", "Training loss (mean over target tokens of each 8-trajectory step)"),
              ("lr", "Learning rate"), ("grad_norm", "Gradient norm (before clipping at 1.0)")]
    for ax, (key, title) in zip(axes, panels):
        ax.set_facecolor(SURFACE)
        ax.plot(steps, [r[key] for r in rows], color=SERIES, lw=2, solid_joinstyle="round", solid_capstyle="round")
        ax.set_title(title, loc="left", fontsize=10.5, color=TEXT, pad=6)
        ax.grid(axis="y", color=GRID, lw=1)
        ax.spines[["top", "right"]].set_visible(False)
        ax.tick_params(length=0)
        for e in epochs[1:]:
            first = min(r["step"] for r in rows if r["epoch"] == e)
            ax.axvline(first - 0.5, color=TEXT_2, lw=1, alpha=0.35)
    top = axes[0]
    lo, hi = top.get_ylim()
    for e in epochs:
        sel = [r for r in rows if r["epoch"] == e]
        mean = sum(r["loss"] for r in sel) / len(sel)
        mid = (sel[0]["step"] + sel[-1]["step"]) / 2
        top.text(mid, hi - (hi - lo) * 0.04, f"epoch {e}: mean {mean:.3f}", ha="center", va="top", color=TEXT_2,
                 fontsize=9)
    axes[1].ticklabel_format(axis="y", style="sci", scilimits=(-3, 3))
    axes[-1].set_xlabel("optimizer step")
    last = rows[-1]
    fig.suptitle(f"{run.name}: step {last['step']}, {last['elapsed_min']:.0f} min, "
                 f"{last['tokens_per_s']} tokens/s, peak memory {max(r['max_mem_gb'] for r in rows)} GB",
                 x=0.06, ha="left", fontsize=11, color=TEXT)
    out = run / "training.png"
    fig.savefig(out, dpi=150, bbox_inches="tight", facecolor=SURFACE)
    print(out)


if __name__ == "__main__":
    plot(sys.argv[1])
