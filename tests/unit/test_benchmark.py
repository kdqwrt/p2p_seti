
import pytest

from p2p.metrics.benchmark import BenchmarkCollector


def test_collect_samples():
    collector = BenchmarkCollector("PING")
    collector.add(10.0)
    collector.add(20.0)
    collector.add(30.0)

    result = collector.result()

    assert result.name == "PING"
    assert result.count == 3
    assert result.min_ms == 10.0
    assert result.max_ms == 30.0
    assert result.mean_ms == 20.0
    assert result.median_ms == 20.0
    assert result.p95_ms == 30.0


def test_negative_sample_rejected():
    collector = BenchmarkCollector("PING")

    with pytest.raises(ValueError):
        collector.add(-1.0)


def test_empty_samples_rejected():
    collector = BenchmarkCollector("PING")

    with pytest.raises(ValueError):
        collector.result()


def test_measure_operation():
    collector = BenchmarkCollector("operation")

    value = collector.measure(lambda: 42)

    assert value == 42
    assert len(collector.samples_ms) == 1
    assert collector.samples_ms[0] >= 0


def test_measure_records_failed_operation():
    collector = BenchmarkCollector("operation")

    def failing_operation():
        raise RuntimeError("Failure")

    with pytest.raises(RuntimeError):
        collector.measure(failing_operation)

    assert len(collector.samples_ms) == 1



@pytest.mark.asyncio
async def test_measure_async():
    collector = BenchmarkCollector("PING")

    async def operation():
        return "PONG"

    result = await collector.measure_async(operation)

    assert result == "PONG"
    assert len(collector.samples_ms) == 1
    assert collector.samples_ms[0] >= 0


@pytest.mark.asyncio
async def test_measure_async_records_failure():
    collector = BenchmarkCollector("PING")

    async def operation():
        raise RuntimeError("RPC failed")

    with pytest.raises(RuntimeError, match="RPC failed"):
        await collector.measure_async(operation)

    assert len(collector.samples_ms) == 1
