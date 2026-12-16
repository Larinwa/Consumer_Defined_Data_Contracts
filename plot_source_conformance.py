"""Create the paper's source-contract comparison from a saved gate report."""
import argparse
import json
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.lines import Line2D

RULES = [
    ("pickup_zone_validity", "Pickup-zone validity"),
    ("dropoff_zone_validity", "Drop-off-zone validity"),
    ("trip_duration_validity", "Positive elapsed duration"),
    ("trip_distance_validity", "Positive finite distance"),
    ("request_pickup_ordering", "Request-to-pickup ordering"),
    ("trip_duration_consistency", "Reported duration consistency"),
]
SERIES = [
    ("hvfhv", "hvfhv", "HVFHV", "#245b91", "o", -0.16),
    ("yellow_taxi", "yellow", "Yellow Taxi", "#ad4c2e", "s", 0.16),
]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--report", type=Path, required=True)
    parser.add_argument("--output", type=Path,
                        default=Path("images/Figure_3_Source_Contract_Conformance.png"))
    args = parser.parse_args()
    report = json.loads(args.report.read_text(encoding="utf-8-sig"))
    partitions = {p["source"]: p for p in report["partitions"]}
    if any(source not in partitions for source, *_ in SERIES):
        raise ValueError("Select the original two-source gate report, not the fault run.")
    if any(p.get("preparation", {}).get("controlled_fault_injection")
           for p in partitions.values()):
        raise ValueError("Use the original control report.")
    observations = []
    thresholds = set()
    for source, prefix, label, colour, marker, offset in SERIES:
        entries = {r["id"]: r for r in partitions[source]["source_validation"]["rules"]}
        for i, (suffix, _) in enumerate(RULES):
            key = prefix + "_" + suffix
            if key not in entries:
                if source == "yellow_taxi" and i >= 4:
                    continue  # Not applicable, not zero.
                raise ValueError(f"Missing expected rule: {key}")
            r = entries[key]
            if r["status"] not in ("PASS", "FAIL") or r["unit"] != "percent":
                raise ValueError(f"Unexpected result for {key}")
            value = float(r["value"])
            if not math.isfinite(value) or not 0 <= value <= 100:
                raise ValueError(f"Invalid percentage for {key}")
            req = r["requirements"]
            if set(req) != {"mustBeGreaterOrEqualTo"}:
                raise ValueError(f"Expected a lower-bound threshold for {key}")
            threshold = float(req["mustBeGreaterOrEqualTo"])
            if not 0 <= threshold <= 100:
                raise ValueError(f"Invalid threshold for {key}")
            if (value >= threshold) != (r["status"] == "PASS"):
                raise ValueError(f"Recorded verdict inconsistent: {key}")
            thresholds.add(threshold)
            observations.append((i, value, colour, marker, offset))
    if len(thresholds) != 1:
        raise ValueError("A shared threshold line would misrepresent differing requirements.")
    threshold = thresholds.pop()

    plt.rcParams.update({"font.family": "DejaVu Serif", "font.size": 10})
    fig, ax = plt.subplots(figsize=(8.8, 4.5))
    for i in range(len(RULES)):
        if i % 2 == 0:
            ax.axhspan(i - .43, i + .43, color="#f4f5f7", zorder=0)
    ax.axvline(threshold, color="#4a4a4a", lw=1.2, ls="--", zorder=2)
    low = max(0, min(value for _, value, *_ in observations) - .4)
    low = min(low, max(0, threshold - .4))
    span = max(1, 100 - low)
    for i, value, colour, marker, offset in observations:
        ax.scatter(value, i + offset, marker=marker, s=36, color=colour, zorder=3)
        display = f"{value:.5f}" if 99.995 <= value < 100 else f"{value:.2f}"
        ax.annotate(display + "%", (value, i + offset), xytext=(6, 0),
                    textcoords="offset points", va="center", fontsize=9, color=colour)
    ax.set_yticks(range(len(RULES)), [title for _, title in RULES])
    ax.set_ylim(len(RULES) - .38, -.65)
    ax.set_xlim(low, 100 + .23 * span)
    step = .5 if span < 4 else 5 if span < 25 else 10
    start = math.ceil(low / step) * step
    ticks = [start + i*step for i in range(int((100-start)/step)+1)]
    ax.set_xticks(ticks)
    ax.set_xlabel("Records satisfying requirement (%)", fontsize=11)
    for name in ("top", "right", "left"):
        ax.spines[name].set_visible(False)
    ax.tick_params(axis="y", length=0, pad=9)
    ax.grid(axis="x", color="#dedede", lw=.6, zorder=0)
    handles = [Line2D([0], [0], marker=marker, color=colour, ls="None", label=label)
               for _, _, label, colour, marker, _ in SERIES]
    handles.append(Line2D([0], [0], color="#4a4a4a", ls="--",
                          label=f"{threshold:g}% threshold"))
    ax.legend(handles=handles, loc="lower left", bbox_to_anchor=(0, 1.01),
              ncol=3, frameon=False, fontsize=9)
    fig.text(.28, .035,
             "Only applicable percentage-based rules are shown; horizontal scale is expanded.",
             fontsize=8.5, color="#444444")
    fig.subplots_adjust(left=.28, right=.985, top=.85, bottom=.18)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output, dpi=300, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    print(f"Source report: {args.report}")
    print(f"Generated: {args.output}")


if __name__ == "__main__":
    main()