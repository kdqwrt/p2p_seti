
from experiments.tls_long_run import summarize_samples


def test_all_successful():
    samples = [
        {"latency_ms": 10.0, "success": True},
        {"latency_ms": 20.0, "success": True},
        {"latency_ms": 30.0, "success": True},
    ]

    result = summarize_samples(samples, 0.5)

    assert result["total"] == 3
    assert result["successful"] == 3
    assert result["failed"] == 0
    assert result["success_rate"] == 1.0
    assert result["mean_latency_ms"] == 20.0
    assert result["median_latency_ms"] == 20.0
    assert result["p95_latency_ms"] == 30.0


def test_failed_requests():
    samples = [
        {"latency_ms": 10.0, "success": True},
        {"latency_ms": 20.0, "success": False},
    ]

    result = summarize_samples(samples, 1.0)

    assert result["total"] == 2
    assert result["successful"] == 1
    assert result["failed"] == 1
    assert result["success_rate"] == 0.5


def test_all_failed():
    samples = [
        {"latency_ms": 20.0, "success": False},
        {"latency_ms": 30.0, "success": False},
    ]

    result = summarize_samples(samples, 1.0)

    assert result["successful"] == 0
    assert result["failed"] == 2
    assert result["mean_latency_ms"] is None
    assert result["p95_latency_ms"] is None


def test_empty_samples():
    result = summarize_samples([], 1.0)

    assert result["total"] == 0
    assert result["success_rate"] == 0.0


def test_throughput():
    samples = [
        {"latency_ms": 10.0, "success": True}
        for _ in range(20)
    ]

    result = summarize_samples(samples, 2.0)

    assert result["throughput_rps"] == 10.0
