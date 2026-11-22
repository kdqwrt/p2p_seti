
import csv
import json
import statistics
from collections import defaultdict
from pathlib import Path
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
RESULTS_DIR = ROOT / "experiments" / "results"

SOURCE = RESULTS_DIR / "comparison_20261122T200847230798Z.json"
OUTPUT = RESULTS_DIR / "comparison_200_runs_statistics.csv"



def create_comparison_chart(rows):
    scenarios = [
        "normal",
        "bootstrap-failure",
        "alternative-path",
        "node-failure",
        "recovery",
    ]

    tcp = {
        row["scenario"]: row["average_duration_ms"]
        for row in rows
        if row["transport"] == "tcp"
    }

    tls = {
        row["scenario"]: row["average_duration_ms"]
        for row in rows
        if row["transport"] == "tls"
    }

    x = list(range(len(scenarios)))
    width = 0.35

    fig, ax = plt.subplots(figsize=(12, 6))

    ax.bar(
        [i - width / 2 for i in x],
        [tcp[s] for s in scenarios],
        width,
        label="TCP",
    )

    ax.bar(
        [i + width / 2 for i in x],
        [tls[s] for s in scenarios],
        width,
        label="TLS 1.3",
    )

    ax.set_xticks(x)
    ax.set_xticklabels(scenarios, rotation=15)
    ax.set_ylabel("Average lookup time (ms)")
    ax.set_title("TCP vs TLS 1.3 — P2P fault tolerance")
    ax.legend()
    ax.grid(axis="y", alpha=0.25)

    fig.tight_layout()

    output = RESULTS_DIR / "tcp_vs_tls_comparison.png"
    fig.savefig(output, dpi=200)
    plt.close(fig)

    print("График:", output)



def create_fast_scenarios_chart(rows):
    """Сравнение TCP и TLS для быстрых сценариев."""

    scenarios = ["normal", "recovery"]

    tcp = {
        row["scenario"]: row["average_duration_ms"]
        for row in rows
        if row["transport"] == "tcp"
    }

    tls = {
        row["scenario"]: row["average_duration_ms"]
        for row in rows
        if row["transport"] == "tls"
    }

    x = list(range(len(scenarios)))
    width = 0.35

    fig, ax = plt.subplots(figsize=(9, 5))

    ax.bar(
        [i - width / 2 for i in x],
        [tcp[s] for s in scenarios],
        width,
        label="TCP",
    )

    ax.bar(
        [i + width / 2 for i in x],
        [tls[s] for s in scenarios],
        width,
        label="TLS 1.3",
    )

    ax.set_xticks(x)
    ax.set_xticklabels(scenarios)
    ax.set_ylabel("Average lookup time (ms)")
    ax.set_title("TCP vs TLS 1.3 — Fast lookup scenarios")
    ax.legend()
    ax.grid(axis="y", alpha=0.25)

    fig.tight_layout()

    output = RESULTS_DIR / "tcp_vs_tls_fast_scenarios.png"
    fig.savefig(output, dpi=200)
    plt.close(fig)

    print("График быстрых сценариев:", output)


def main():
    data = json.loads(SOURCE.read_text(encoding="utf-8"))

    # Получаем транспорт и сценарий каждого эксперимента
    # из исходного порядка запуска: сначала TCP, затем TLS.
    groups = defaultdict(list)


    # Используем порядок групп из исходной сводки.
    # В каждой группе должно быть указанное число запусков.
    position = 0

    for item in data["summary"]:
        scenario = item["scenario"]
        transport = item["transport"]
        runs_count = item["runs"]

        if transport not in ("tcp", "tls"):
            raise ValueError(
                f"Неизвестный транспорт: {transport}"
            )

        group_results = data["runs"][
            position:position + runs_count
        ]

        if len(group_results) != runs_count:
            raise ValueError(
                "Количество запусков не совпадает со сводкой"
            )

        for result in group_results:
            if result["scenario"] != scenario:
                raise ValueError(
                    "Порядок запусков не совпадает со сводкой"
                )

            groups[(scenario, transport)].append(result)

        position += runs_count

    if position != len(data["runs"]):
        raise ValueError(
            "В JSON остались необработанные результаты"
        )


    rows = []

    for (scenario, transport), results in groups.items():
        successful = [
            result
            for result in results
            if result.get("success")
        ]

        durations = [
            result["lookup"]["duration_ms"]
            for result in successful
            if "lookup" in result
        ]

        rows.append({
            "scenario": scenario,
            "transport": transport,
            "runs": len(results),
            "successful": len(successful),
            "success_rate": round(
                len(successful) / len(results) * 100, 2
            ),
            "average_duration_ms": round(
                statistics.mean(durations), 3
            ) if durations else None,
            "median_duration_ms": round(
                statistics.median(durations), 3
            ) if durations else None,
            "min_duration_ms": round(
                min(durations), 3
            ) if durations else None,
            "max_duration_ms": round(
                max(durations), 3
            ) if durations else None,
            "std_duration_ms": round(
                statistics.stdev(durations), 3
            ) if len(durations) >= 2 else None,
        })

    if not rows:
        raise ValueError("В файле отсутствуют результаты экспериментов")

    with OUTPUT.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=list(rows[0].keys()),
        )
        writer.writeheader()
        writer.writerows(rows)

    print("Всего экспериментальных групп:", len(rows))
    print("Всего запусков:", sum(row["runs"] for row in rows))
    print("Успешных:", sum(row["successful"] for row in rows))
    print("CSV:", OUTPUT)
    create_comparison_chart(rows)
    create_fast_scenarios_chart(rows)


if __name__ == "__main__":
    main()
