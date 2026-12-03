
from __future__ import annotations

import csv
import json
import math
import statistics
from collections import defaultdict
from pathlib import Path
from xml.sax.saxutils import escape


ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "experiments" / "results"


def percentile95(values):
    if not values:
        return None

    ordered = sorted(values)
    index = math.ceil(0.95 * len(ordered)) - 1
    return ordered[index]


def analyze_rounds(samples):
    groups = defaultdict(list)

    for sample in samples:
        groups[int(sample["round"])].append(sample)

    result = []

    for round_number, group in sorted(groups.items()):
        successful = [
            float(item["latency_ms"])
            for item in group
            if item["success"]
        ]

        total = len(group)
        count = len(successful)
        failed = total - count

        result.append({
            "round": round_number,
            "total": total,
            "successful": count,
            "failed": failed,
            "success_rate": count / total,
            "mean_latency_ms": (
                statistics.mean(successful)
                if successful else None
            ),
            "median_latency_ms": (
                statistics.median(successful)
                if successful else None
            ),
            "p95_latency_ms": percentile95(successful),
            "max_latency_ms": (
                max(successful) if successful else None
            ),
        })

    return result


def read_samples(path):
    samples = []

    with path.open(
        "r",
        encoding="utf-8",
        newline="",
    ) as file:
        reader = csv.DictReader(file)

        for row in reader:
            samples.append({
                "round": int(row["round"]),
                "request": int(row["request"]),
                "latency_ms": float(row["latency_ms"]),
                "success": (
                    row["success"].strip().lower() == "true"
                ),
                "error_category": row["error_category"],
            })

    return samples


def save_summary(rounds, path):
    fields = [
        "round",
        "total",
        "successful",
        "failed",
        "success_rate",
        "mean_latency_ms",
        "median_latency_ms",
        "p95_latency_ms",
        "max_latency_ms",
    ]

    with path.open(
        "w",
        newline="",
        encoding="utf-8",
    ) as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        writer.writeheader()
        writer.writerows(rounds)


def build_svg_chart(rounds, metric, title, output):
    """
    Строит простой SVG-график без
    дополнительных библиотек.
    """

    width = 900
    height = 480

    left = 85
    right = 40
    top = 65
    bottom = 85

    plot_width = width - left - right
    plot_height = height - top - bottom

    valid = [
        (r["round"], r[metric])
        for r in rounds
        if r[metric] is not None
    ]

    if not valid:
        return False

    max_value = max(value for _, value in valid)
    y_max = max(max_value * 1.15, 1.0)

    min_round = min(r["round"] for r in rounds)
    max_round = max(r["round"] for r in rounds)

    def point_x(round_number):
        if min_round == max_round:
            return left + plot_width / 2

        return (
            left
            + (round_number - min_round)
            / (max_round - min_round)
            * plot_width
        )

    def point_y(value):
        return top + plot_height * (1 - value / y_max)

    elements = [
        f'<svg xmlns="http://www.w3.org/2000/svg" '
        f'width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        f'<text x="{width / 2}" y="32" '
        f'text-anchor="middle" font-size="22" '
        f'font-family="Arial">{escape(title)}</text>',
    ]

    for index in range(5):
        value = y_max * index / 4
        y = point_y(value)

        elements.append(
            f'<line x1="{left}" y1="{y:.1f}" '
            f'x2="{width - right}" y2="{y:.1f}" '
            'stroke="#e1e5eb" stroke-width="1"/>'
        )

        elements.append(
            f'<text x="{left - 12}" y="{y + 5:.1f}" '
            f'text-anchor="end" font-family="Arial" '
            f'font-size="13">{value:.1f}</text>'
        )

    elements.append(
        f'<line x1="{left}" y1="{top}" '
        f'x2="{left}" y2="{height - bottom}" '
        'stroke="#333" stroke-width="2"/>'
    )

    elements.append(
        f'<line x1="{left}" y1="{height - bottom}" '
        f'x2="{width - right}" y2="{height - bottom}" '
        'stroke="#333" stroke-width="2"/>'
    )

    points = " ".join(
        f"{point_x(number):.1f},{point_y(value):.1f}"
        for number, value in valid
    )

    elements.append(
        f'<polyline points="{points}" '
        'fill="none" stroke="#2864b4" '
        'stroke-width="3"/>'
    )

    for number, value in valid:
        x = point_x(number)
        y = point_y(value)

        elements.append(
            f'<circle cx="{x:.1f}" cy="{y:.1f}" '
            'r="5" fill="#2864b4"/>'
        )

        elements.append(
            f'<text x="{x:.1f}" y="{y - 12:.1f}" '
            f'text-anchor="middle" font-family="Arial" '
            f'font-size="12">{value:.2f}</text>'
        )

    for record in rounds:
        x = point_x(record["round"])

        elements.append(
            f'<text x="{x:.1f}" y="{height - bottom + 25}" '
            f'text-anchor="middle" font-family="Arial" '
            f'font-size="13">{record["round"]}</text>'
        )

    elements.append(
        f'<text x="{width / 2}" y="{height - 20}" '
        'text-anchor="middle" font-family="Arial" '
        'font-size="15">Round</text>'
    )

    elements.append("</svg>")

    output.write_text(
        "\n".join(elements),
        encoding="utf-8",
    )

    return True


def main():
    source = RESULTS / "e6_long_run.csv"

    if not source.exists():
        raise FileNotFoundError(
            f"Experiment results not found: {source}"
        )

    samples = read_samples(source)
    rounds = analyze_rounds(samples)

    if not rounds:
        raise ValueError("No experiment data")

    summary_path = RESULTS / "e6_round_summary.csv"
    report_path = RESULTS / "E6_LONG_RUN_ANALYSIS.md"

    save_summary(rounds, summary_path)

    build_svg_chart(
        rounds,
        "mean_latency_ms",
        "E6-6: Mean PING latency by round (ms)",
        RESULTS / "e6_mean_latency.svg",
    )

    build_svg_chart(
        rounds,
        "p95_latency_ms",
        "E6-6: P95 PING latency by round (ms)",
        RESULTS / "e6_p95_latency.svg",
    )

    build_svg_chart(
        rounds,
        "failed",
        "E6-6: Failed RPC by round",
        RESULTS / "e6_failed_requests.svg",
    )

    first = rounds[0]
    last = rounds[-1]

    def format_ms(value):
        return f"{value:.3f}" if value is not None else "N/A"

    report_lines = [
        "# E6-6. Анализ стабильности TLS RPC",
        "",
        "## Результаты по сериям",
        "",
        "| Серия | Запросы | Успешные | Ошибки | Средняя задержка, мс | P95, мс |",
        "|---|---:|---:|---:|---:|---:|",
    ]

    for record in rounds:
        report_lines.append(
            f"| {record['round']} "
            f"| {record['total']} "
            f"| {record['successful']} "
            f"| {record['failed']} "
            f"| {format_ms(record['mean_latency_ms'])} "
            f"| {format_ms(record['p95_latency_ms'])} |"
        )

    report_lines.extend([
        "",
        "## Сравнение первой и последней серии",
        "",
        f"- Первая серия: {format_ms(first['mean_latency_ms'])} мс.",
        f"- Последняя серия: {format_ms(last['mean_latency_ms'])} мс.",
    ])

    if (
        first["mean_latency_ms"] is not None
        and last["mean_latency_ms"] is not None
        and first["mean_latency_ms"] > 0
    ):
        change = (
            last["mean_latency_ms"]
            / first["mean_latency_ms"]
            - 1
        ) * 100

        report_lines.append(
            f"- Изменение средней задержки: {change:+.2f}%."
        )

    total_failed = sum(r["failed"] for r in rounds)

    report_lines.extend([
        "",
        "## Ошибки",
        "",
        f"- Всего ошибок RPC: {total_failed}.",
        "",
        "## Ограничения эксперимента",
        "",
        "Выполнены последовательные PING-запросы "
        "между двумя локальными TLS-узлами.",
        "Результаты не доказывают долговременную "
        "устойчивость сети при многочасовой работе.",
        "Изменение задержки между двумя сериями "
        "само по себе не доказывает наличие или "
        "отсутствие деградации.",
        "",
    ])

    report_path.write_text(
        "\n".join(report_lines),
        encoding="utf-8",
    )

    print("\n========== E6-6 ROUND ANALYSIS ==========")

    for record in rounds:
        print(
            f"Round {record['round']}: "
            f"success={record['successful']}/{record['total']}, "
            f"failed={record['failed']}, "
            f"mean={format_ms(record['mean_latency_ms'])} ms, "
            f"p95={format_ms(record['p95_latency_ms'])} ms"
        )

    print(f"\nSummary: {summary_path}")
    print(f"Report:  {report_path}")
    print("Charts:  e6_mean_latency.svg")
    print("         e6_p95_latency.svg")
    print("         e6_failed_requests.svg")
    print("=========================================")


if __name__ == "__main__":
    main()
