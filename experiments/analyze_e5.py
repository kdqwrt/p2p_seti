
from __future__ import annotations

import csv
import html
import statistics
from collections import defaultdict
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "experiments" / "results"

INPUT_CSV = RESULTS / "tls_node_scaling.csv"
SUMMARY_CSV = RESULTS / "e5_scaling_summary.csv"
REPORT_MD = RESULTS / "E5_RESULTS.md"


def read_trials(path: Path) -> list[dict]:
    if not path.is_file():
        raise FileNotFoundError(
            f"Scaling results not found: {path}"
        )

    rows = []

    with path.open(
        "r",
        encoding="utf-8-sig",
        newline="",
    ) as file:
        reader = csv.DictReader(file)

        for row in reader:
            rows.append({
                "nodes": int(row["nodes"]),
                "trial": int(row["trial"]),
                "requests": int(row["requests"]),
                "successful": int(row["successful"]),
                "failed": int(row["failed"]),
                "rps": float(row["rps"]),
                "mean_ms": float(row["mean_ms"]),
                "median_ms": float(row["median_ms"]),
                "p95_ms": float(row["p95_ms"]),
            })

    if not rows:
        raise ValueError("No experiment results")

    return rows


def calculate_summary(
    rows: list[dict],
) -> list[dict]:
    groups = defaultdict(list)

    for row in rows:
        groups[row["nodes"]].append(row)

    summary = []

    for nodes, samples in sorted(groups.items()):
        summary.append({
            "nodes": nodes,
            "trials": len(samples),
            "requests": sum(
                row["requests"] for row in samples
            ),
            "successful": sum(
                row["successful"] for row in samples
            ),
            "failed": sum(
                row["failed"] for row in samples
            ),
            "mean_rps": statistics.mean(
                row["rps"] for row in samples
            ),
            "mean_latency_ms": statistics.mean(
                row["mean_ms"] for row in samples
            ),
            "mean_p95_ms": statistics.mean(
                row["p95_ms"] for row in samples
            ),
        })

    return summary


def save_summary(rows: list[dict]) -> None:
    fields = [
        "nodes",
        "trials",
        "requests",
        "successful",
        "failed",
        "mean_rps",
        "mean_latency_ms",
        "mean_p95_ms",
    ]

    with SUMMARY_CSV.open(
        "w",
        newline="",
        encoding="utf-8-sig",
    ) as file:
        writer = csv.DictWriter(
            file,
            fieldnames=fields,
        )

        writer.writeheader()

        for row in rows:
            writer.writerow({
                key: (
                    round(row[key], 3)
                    if isinstance(row[key], float)
                    else row[key]
                )
                for key in fields
            })


def save_svg_chart(
    rows: list[dict],
    *,
    field: str,
    title: str,
    ylabel: str,
    filename: str,
) -> None:
    width = 850
    height = 480

    left = 95
    right = 40
    top = 85
    bottom = 80

    plot_width = width - left - right
    plot_height = height - top - bottom

    values = [row[field] for row in rows]
    labels = [row["nodes"] for row in rows]

    maximum = max(values) * 1.15
    maximum = maximum if maximum > 0 else 1.0

    def x_position(index):
        if len(rows) == 1:
            return left + plot_width / 2

        return (
            left
            + index * plot_width / (len(rows) - 1)
        )

    def y_position(value):
        return (
            top
            + plot_height
            - value / maximum * plot_height
        )

    parts = [
        f'<svg xmlns="http://www.w3.org/2000/svg" '
        f'width="{width}" height="{height}" '
        f'viewBox="0 0 {width} {height}">',
        '<rect width="100%" height="100%" fill="white"/>',
        '<style>'
        'text { font-family: Arial, sans-serif; }'
        '</style>',
        f'<text x="{width / 2}" y="38" '
        f'text-anchor="middle" font-size="21" '
        f'font-weight="bold">{html.escape(title)}</text>',
    ]

    for tick in range(5):
        value = maximum * tick / 4
        y = y_position(value)

        parts.append(
            f'<line x1="{left}" y1="{y:.2f}" '
            f'x2="{width-right}" y2="{y:.2f}" '
            f'stroke="#e0e5eb"/>'
        )
        parts.append(
            f'<text x="{left-12}" y="{y+5:.2f}" '
            f'text-anchor="end" font-size="13" '
            f'fill="#526176">{value:.1f}</text>'
        )

    points = " ".join(
        f"{x_position(i):.2f},{y_position(value):.2f}"
        for i, value in enumerate(values)
    )

    parts.append(
        f'<polyline points="{points}" '
        f'fill="none" stroke="#2864b4" '
        f'stroke-width="3"/>'
    )

    for i, (nodes, value) in enumerate(
        zip(labels, values)
    ):
        x = x_position(i)
        y = y_position(value)

        parts.append(
            f'<circle cx="{x:.2f}" cy="{y:.2f}" '
            f'r="6" fill="#2864b4"/>'
        )
        parts.append(
            f'<text x="{x:.2f}" y="{y-15:.2f}" '
            f'text-anchor="middle" font-size="14" '
            f'fill="#183d73">{value:.2f}</text>'
        )
        parts.append(
            f'<text x="{x:.2f}" y="{top+plot_height+27}" '
            f'text-anchor="middle" font-size="14">'
            f'{nodes}</text>'
        )

    parts.append(
        f'<text x="{width/2}" y="{height-18}" '
        f'text-anchor="middle" font-size="15">'
        'Количество узлов</text>'
    )
    parts.append(
        f'<text x="25" y="{height/2}" '
        f'transform="rotate(-90 25 {height/2})" '
        f'text-anchor="middle" font-size="15">'
        f'{html.escape(ylabel)}</text>'
    )

    parts.append("</svg>")

    (RESULTS / filename).write_text(
        "\n".join(parts),
        encoding="utf-8",
    )


def save_report(summary: list[dict]) -> None:
    lines = [
        "# Спринт 5. Результаты испытаний",
        "",
        "## E5-5. Масштабирование TLS-сети",
        "",
        "Транспорт: TLS 1.3. "
        "Испытания выполнялись на локальном компьютере.",
        "",
        "| Узлы | Серии | Запросы | Ошибки | "
        "Средний RPS | Средняя задержка, мс | "
        "Средний p95, мс |",
        "|---:|---:|---:|---:|---:|---:|---:|",
    ]

    for row in summary:
        lines.append(
            f'| {row["nodes"]} '
            f'| {row["trials"]} '
            f'| {row["requests"]} '
            f'| {row["failed"]} '
            f'| {row["mean_rps"]:.2f} '
            f'| {row["mean_latency_ms"]:.2f} '
            f'| {row["mean_p95_ms"]:.2f} |'
        )

    lines.extend([
        "",
        "![Пропускная способность](e5_scaling_rps.svg)",
        "",
        "![Средняя задержка](e5_scaling_latency.svg)",
        "",
        "Значения p95 в таблице усреднены по сериям; "
        "это не общий p95 всех запросов.",
        "",
        "## Интерпретация",
        "",
        "Результаты характеризуют прямые PING-запросы "
        "от одного инициатора с ограниченным параллелизмом. "
        "Они не подтверждают масштабируемость всей DHT.",
        "",
        "## Дополнительные испытания",
        "",
        "Результаты E5-3, E5-4 и E5-6 зафиксированы "
        "в выводах соответствующих тестов. "
        "Для воспроизводимого отчёта необходимо "
        "также сохранять их измерения в файлы.",
        "",
    ])

    REPORT_MD.write_text(
        "\n".join(lines),
        encoding="utf-8",
    )


def main() -> None:
    RESULTS.mkdir(parents=True, exist_ok=True)

    trials = read_trials(INPUT_CSV)
    summary = calculate_summary(trials)

    save_summary(summary)

    save_svg_chart(
        summary,
        field="mean_rps",
        title="TLS: пропускная способность",
        ylabel="Запросов в секунду (RPS)",
        filename="e5_scaling_rps.svg",
    )

    save_svg_chart(
        summary,
        field="mean_latency_ms",
        title="TLS: средняя задержка RPC",
        ylabel="Задержка, мс",
        filename="e5_scaling_latency.svg",
    )

    save_report(summary)

    print("\n========== E5-7 ANALYSIS ==========")

    for row in summary:
        print(
            f'Nodes={row["nodes"]:2d}: '
            f'RPS={row["mean_rps"]:.2f}, '
            f'latency={row["mean_latency_ms"]:.2f} ms, '
            f'errors={row["failed"]}'
        )

    print("\nCreated:")
    print(SUMMARY_CSV)
    print(RESULTS / "e5_scaling_rps.svg")
    print(RESULTS / "e5_scaling_latency.svg")
    print(REPORT_MD)


if __name__ == "__main__":
    main()
