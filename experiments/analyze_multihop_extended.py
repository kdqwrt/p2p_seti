
import csv
import json
import statistics
from pathlib import Path

import matplotlib.pyplot as plt


RESULTS = Path(__file__).resolve().parent / "results"


def load_json(filename):
    with (RESULTS / filename).open(
        encoding="utf-8"
    ) as file:
        return json.load(file)


def main():
    pilot = load_json("multihop_pilot.json")
    extended = load_json("multihop_extended.json")

    # Добавляем количество узлов к первым 10 поискам.
    rows = [
        {"nodes": 3, **row}
        for row in pilot
    ] + extended

    groups = {
        count: [
            row for row in rows
            if row["nodes"] == count
        ]
        for count in (3, 4, 5)
    }

    summary = []

    for count, trials in groups.items():
        rpc = [row["rpc_count"] for row in trials]
        iterations = [
            row["iterations"] for row in trials
        ]
        durations = [
            row["duration_ms"] for row in trials
        ]

        summary.append({
            "nodes": count,
            "trials": len(trials),
            "successful": sum(
                bool(row["found"]) for row in trials
            ),
            "confirmed_multihop": sum(
                bool(row["multihop"]) for row in trials
            ),
            "mean_rpc": statistics.mean(rpc),
            "mean_iterations": statistics.mean(iterations),
            "mean_duration_ms": round(
                statistics.mean(durations), 3
            ),
            "min_duration_ms": min(durations),
            "max_duration_ms": max(durations),
        })

    # Сохраняем общую статистику.
    json_path = RESULTS / "multihop_20_summary.json"
    csv_path = RESULTS / "multihop_20_summary.csv"

    json_path.write_text(
        json.dumps(
            summary,
            ensure_ascii=False,
            indent=2,
        ),
        encoding="utf-8",
    )

    with csv_path.open(
        "w",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(summary[0]),
        )
        writer.writeheader()
        writer.writerows(summary)

    counts = [row["nodes"] for row in summary]

    # График 1. Среднее число RPC и итераций.
    fig, ax = plt.subplots(figsize=(9, 5))

    ax.plot(
        counts,
        [row["mean_rpc"] for row in summary],
        marker="o",
        label="Mean RPC count",
    )

    ax.plot(
        counts,
        [row["mean_iterations"] for row in summary],
        marker="s",
        linestyle="--",
        label="Mean iterations",
    )

    ax.set_title("Lookup complexity by network size")
    ax.set_xlabel("Number of nodes")
    ax.set_ylabel("Mean count")
    ax.set_xticks(counts)
    ax.set_ylim(bottom=0)
    ax.grid(True, alpha=0.3)
    ax.legend()

    fig.tight_layout()
    fig.savefig(
        RESULTS / "multihop_20_rpc_iterations.png",
        dpi=180,
    )
    plt.close(fig)

    # График 2. Среднее время поиска.
    fig, ax = plt.subplots(figsize=(9, 5))

    ax.bar(
        counts,
        [
            row["mean_duration_ms"]
            for row in summary
        ],
        width=0.55,
    )

    ax.set_title("Mean lookup duration by network size")
    ax.set_xlabel("Number of nodes")
    ax.set_ylabel("Duration (ms)")
    ax.set_xticks(counts)
    ax.set_ylim(bottom=0)
    ax.grid(axis="y", alpha=0.3)

    fig.tight_layout()
    fig.savefig(
        RESULTS / "multihop_20_duration.png",
        dpi=180,
    )
    plt.close(fig)

    # График 3. Успешность поиска.
    fig, ax = plt.subplots(figsize=(9, 5))

    rates = [
        100 * row["confirmed_multihop"] / row["trials"]
        for row in summary
    ]

    ax.bar(counts, rates, width=0.55)

    ax.set_title("Confirmed multihop success rate")
    ax.set_xlabel("Number of nodes")
    ax.set_ylabel("Success rate (%)")
    ax.set_xticks(counts)
    ax.set_ylim(0, 105)
    ax.grid(axis="y", alpha=0.3)

    fig.tight_layout()
    fig.savefig(
        RESULTS / "multihop_20_success.png",
        dpi=180,
    )
    plt.close(fig)

    print("=== COMBINED MULTIHOP STATISTICS ===")

    for row in summary:
        print(
            f"{row['nodes']} nodes: "
            f"trials={row['trials']} "
            f"successful={row['successful']} "
            f"multihop={row['confirmed_multihop']} "
            f"mean_rpc={row['mean_rpc']} "
            f"mean_iterations={row['mean_iterations']} "
            f"mean_duration_ms={row['mean_duration_ms']}"
        )

    print()
    print("Total searches:", len(rows))
    print(
        "Confirmed multihop:",
        sum(bool(row["multihop"]) for row in rows),
    )

    print()
    print("Created:")
    print(" - multihop_20_summary.json")
    print(" - multihop_20_summary.csv")
    print(" - multihop_20_rpc_iterations.png")
    print(" - multihop_20_duration.png")
    print(" - multihop_20_success.png")


if __name__ == "__main__":
    main()
