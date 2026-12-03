
from experiments.analyze_e6_long_run import (
    analyze_rounds,
    percentile95,
    build_svg_chart,
)


def test_percentile95():
    assert percentile95([10, 20, 30, 40]) == 40
    assert percentile95([]) is None


def test_analyze_two_rounds():
    samples = [
        {"round": 1, "success": True, "latency_ms": 10},
        {"round": 1, "success": True, "latency_ms": 20},
        {"round": 2, "success": True, "latency_ms": 30},
        {"round": 2, "success": False, "latency_ms": 40},
    ]

    result = analyze_rounds(samples)

    assert len(result) == 2

    assert result[0]["total"] == 2
    assert result[0]["successful"] == 2
    assert result[0]["failed"] == 0
    assert result[0]["mean_latency_ms"] == 15

    assert result[1]["total"] == 2
    assert result[1]["successful"] == 1
    assert result[1]["failed"] == 1
    assert result[1]["mean_latency_ms"] == 30


def test_all_failed_round():
    samples = [
        {"round": 1, "success": False, "latency_ms": 50},
    ]

    result = analyze_rounds(samples)

    assert result[0]["failed"] == 1
    assert result[0]["mean_latency_ms"] is None
    assert result[0]["p95_latency_ms"] is None


def test_empty_analysis():
    assert analyze_rounds([]) == []


def test_svg_creation(tmp_path):
    rounds = [
        {"round": 1, "mean_latency_ms": 10},
        {"round": 2, "mean_latency_ms": 15},
    ]

    path = tmp_path / "chart.svg"

    created = build_svg_chart(
        rounds,
        "mean_latency_ms",
        "Test chart",
        path,
    )

    assert created is True
    assert path.exists()
    assert "<svg" in path.read_text(encoding="utf-8")


def test_svg_without_values(tmp_path):
    rounds = [
        {"round": 1, "mean_latency_ms": None},
    ]

    path = tmp_path / "empty.svg"

    created = build_svg_chart(
        rounds,
        "mean_latency_ms",
        "Empty chart",
        path,
    )

    assert created is False
    assert not path.exists()
