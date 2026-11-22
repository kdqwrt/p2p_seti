
import json
import statistics
from collections import Counter
from pathlib import Path

import matplotlib.pyplot as plt


ROOT = Path(__file__).resolve().parent
RESULTS = ROOT / "results"


def main():
    source = RESULTS / "multihop_pilot.json"

    with source.open(encoding="utf-8") as file:
        rows = json.load(file)

    if not rows:
        raise ValueError("No experiment results")

    trials = [row["trial"] for row in rows]
    rpc = [row["rpc_count"] for row in rows]
    iterations = [row["iterations"] for row in rows]
    durations = [row["duration_ms"] for row in rows]

    successful = sum(row["found"] for row in rows)
    multihop = sum(row["multihop"] for row in rows)

    summary = {
        "total_searches": len(rows),
        "successful_searches": successful,
        "multihop_searches": multihop,
        "success_rate_percent": round(
            100 * successful / len(rows), 2
        ),
        "rpc_mean": statistics.mean(rpc),
        "rpc_min": min(rpc),
        "rpc_max": max(rpc),
        "iterations_mean": statistics.mean(iterations),
        "iterations_min": min(iterations),
        "iterations_max": max(iterations),
        "duration_mean_ms": round(
            statistics.mean(durations), 3
        ),
        "duration_median_ms": round(
            statistics.median(durations), 3
        ),
        "duration_min_ms": min(durations),
        "duration_max_ms": max(durations),
    }

    # График 1: RPC и итерации по испытаниям.
    fig, ax = plt.subplots(figsize=(10, 5))

    ax.plot(
        trials,
        rpc,
        marker="o",
        label="RPC requests",
    )

    ax.plot(
        trials,
        iterations,
        marker="s",
        linestyle="--",
        label="Lookup iterations",
    )

    ax.set_title("Multihop lookup: RPC and iterations")
    ax.set_xlabel("Trial")
    ax.set_ylabel("Count")
    ax.set_xticks(trials)
    ax.set_ylim(bottom=0)
    ax.grid(True, alpha=0.3)
    ax.legend()

    fig.tight_layout()
    fig.savefig(
        RESULTS / "multihop_rpc_iterations.png",
        dpi=180,
    )
    plt.close(fig)

    # График 2: время каждого поиска.
    fig, ax = plt.subplots(figsize=(10, 5))

    ax.bar(trials, durations)
    ax.set_title("Multihop lookup duration")
    ax.set_xlabel("Trial")
    ax.set_ylabel("Duration (ms)")
    ax.set_xticks(trials)
    ax.set_ylim(bottom=0)
    ax.grid(axis="y", alpha=0.3)

    fig.tight_layout()
    fig.savefig(
        RESULTS / "multihop_duration.png",
        dpi=180,
    )
    plt.close(fig)

    # График 3: распределение контактов по k-bucket.
    buckets_before = Counter()
    buckets_after = Counter()

    for row in rows:
        for bucket, count in row["buckets_before"].items():
            buckets_before[int(bucket)] += count

        for bucket, count in row["buckets_after"].items():
            buckets_after[int(bucket)] += count

    bucket_ids = sorted(
        set(buckets_before) | set(buckets_after)
    )

    fig, ax = plt.subplots(figsize=(11, 5))

    positions = list(range(len(bucket_ids)))
    width = 0.38

    ax.bar(
        [x - width / 2 for x in positions],
        [buckets_before[b] for b in bucket_ids],
        width=width,
        label="Before lookup",
    )

    ax.bar(
        [x + width / 2 for x in positions],
        [buckets_after[b] for b in bucket_ids],
        width=width,
        label="After lookup",
    )

    ax.set_title("K-bucket contact distribution")
    ax.set_xlabel("K-bucket index")
    ax.set_ylabel("Contacts across all trials")
    ax.set_xticks(positions, bucket_ids)
    ax.grid(axis="y", alpha=0.3)
    ax.legend()

    fig.tight_layout()
    fig.savefig(
        RESULTS / "multihop_bucket_distribution.png",
        dpi=180,
    )
    plt.close(fig)

    summary_path = RESULTS / "multihop_summary.json"

    summary_path.write_text(
        json.dumps(
            summary,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )

    print("=== MULTIHOP PILOT STATISTICS ===")

    for key, value in summary.items():
        print(f"{key}: {value}")

    print()
    print("Created:")
    print(" - multihop_summary.json")
    print(" - multihop_rpc_iterations.png")
    print(" - multihop_duration.png")
    print(" - multihop_bucket_distribution.png")


if __name__ == "__main__":
    main()
