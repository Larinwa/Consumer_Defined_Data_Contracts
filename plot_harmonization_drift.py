"""Generate Figure 4 from paired original and fault-injected gate reports."""
import argparse
import json
import math
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt


def read_partition(path):
    report = json.loads(path.read_text(encoding="utf-8-sig"))
    return next(p for p in report["partitions"] if p["source"] == "hvfhv")


def metrics(partition):
    validation = partition["validation"]["harmonisation_validation"]
    rules = {rule["id"]: rule for rule in validation["rules"]}
    count = partition["preparation"]["staged_records"]
    distance = rules["harmonization_distance_fidelity"]
    speed = rules["harmonization_speed_plausibility"]
    if count <= 0 or distance["requirements"] != {"mustBe": 0}:
        raise ValueError("Unexpected population or distance requirement")
    mismatches = distance["value"]
    pct = speed["value"]
    threshold = speed["requirements"]["mustBeGreaterOrEqualTo"]
    if not (0 <= mismatches <= count and math.isfinite(pct) and 0 <= pct <= 100):
        raise ValueError("Invalid metric")
    if distance["status"] != ("PASS" if mismatches == 0 else "FAIL"):
        raise ValueError("Inconsistent distance verdict")
    if speed["status"] != ("PASS" if pct >= threshold else "FAIL"):
        raise ValueError("Inconsistent speed verdict")
    return count, mismatches, pct, threshold


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--control", required=True, type=Path)
    parser.add_argument("--fault", required=True, type=Path)
    parser.add_argument("--output", type=Path,
                        default=Path("images/Figure_4_Harmonization_Unit_Drift.png"))
    args = parser.parse_args()
    control, fault = read_partition(args.control), read_partition(args.fault)
    for key in ("raw_sha256", "source_contract_sha256",
                "target_contract_sha256", "binding_sha256"):
        if control[key] != fault[key]:
            raise ValueError(f"Experimental inputs differ: {key}")
    if control["preparation"].get("controlled_fault_injection"):
        raise ValueError("Control report contains a fault")
    injection = fault["preparation"].get("controlled_fault_injection")
    if not injection or injection["scenario"] != "hvfhv_kilometres_labelled_as_miles":
        raise ValueError("Select the unit-mismatch experiment report")
    a, b = metrics(control), metrics(fault)
    if a[0] != b[0] or a[3] != b[3]:
        raise ValueError("Population or threshold differs between runs")
    if any(p["source_gate"] != "proceed" for p in (control, fault)):
        raise ValueError("Both source gates must have admitted the partition")

    plt.rcParams.update({"font.family": "DejaVu Serif", "font.size": 10})
    fig, axes = plt.subplots(1, 2, figsize=(9, 4.6))
    labels = ["Original", "Unit mismatch"]
    colours = ["#245b91", "#ad4c2e"]
    fidelity = [100 * (1 - m[1] / m[0]) for m in (a, b)]
    ax = axes[0]
    ax.bar(labels, fidelity, color=colours, width=.55, zorder=3)
    ax.set_title("(a) Distance mapping fidelity", pad=14)
    ax.set_ylabel("Records matching expected distance (%)")
    ax.set_ylim(0, 112)
    ax.set_yticks(range(0, 101, 20))
    for i, (m, v) in enumerate(zip((a, b), fidelity)):
        ax.text(i, v + 3, f"{v:.2f}%", ha="center", color=colours[i], weight="bold")
        ax.text(i, 52 if v > 80 else 16, f"{m[1]:,}\ndiscrepancies",
                ha="center", va="center", fontsize=9, color="white" if v > 80 else colours[i])
    ax = axes[1]
    speed = [a[2], b[2]]
    ax.scatter([0, 1], speed, color=colours, s=65, zorder=4)
    ax.axhline(a[3], color="#444444", linestyle="--", linewidth=1.2, zorder=2,
               label=f"{a[3]:g}% requirement")
    ax.set_xticks([0, 1], labels)
    ax.set_xlim(-.55, 1.55)
    ax.set_ylim(min(min(speed), a[3]) - 1.3, 101.5)
    ax.set_title("(b) Average-speed plausibility", pad=14)
    ax.set_ylabel("Records satisfying speed criterion (%)")
    for i, v in enumerate(speed):
        ax.annotate(f"{v:.2f}%", (i, v), xytext=(0, 9),
                    textcoords="offset points", ha="center", color=colours[i], weight="bold")
    ax.legend(loc="center", frameon=False, fontsize=9)
    for ax in axes:
        ax.spines[["top", "right"]].set_visible(False)
        ax.grid(axis="y", alpha=.2, zorder=0)
    fig.text(.5, .025, f"Same {a[0]:,} eligible HVFHV records in both runs; "
             "panel (b) uses an expanded vertical scale.", ha="center", fontsize=9)
    fig.tight_layout(rect=(0, .065, 1, 1), w_pad=2.5)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(args.output, dpi=300, facecolor="white", bbox_inches="tight")
    plt.close(fig)
    print(f"Generated: {args.output}")


if __name__ == "__main__":
    main()
