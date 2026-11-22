
import pytest

from experiments.bootstrap_topologies import build_topology


@pytest.mark.parametrize(
    "topology",
    ["star", "ring"],
)
def test_bootstrap_topology_configuration(topology):
    plan = build_topology(topology, count=5)

    assert plan["node_count"] == 5
    assert len(plan["nodes"]) == 5

    # Первый узел запускается без bootstrap.
    assert plan["nodes"][0]["bootstrap_nodes"] == []

    # Проверяем порядок запуска.
    assert [
        node["start_order"]
        for node in plan["nodes"]
    ] == [1, 2, 3, 4, 5]

    if topology == "star":
        # Все остальные узлы используют первый.
        for node in plan["nodes"][1:]:
            assert node["bootstrap_nodes"] == [0]

        assert plan["closing_edge"] is None

    else:
        # Каждый следующий узел использует предыдущий.
        for index in range(1, 5):
            assert (
                plan["nodes"][index]["bootstrap_nodes"]
                == [index - 1]
            )

        # Кольцо замыкается последним узлом на первый.
        assert plan["closing_edge"] == [4, 0]


def test_bootstrap_topologies_are_different():
    star = build_topology("star", count=5)
    ring = build_topology("ring", count=5)

    star_edges = {
        (node["node"], peer)
        for node in star["nodes"]
        for peer in node["bootstrap_nodes"]
    }

    ring_edges = {
        (node["node"], peer)
        for node in ring["nodes"]
        for peer in node["bootstrap_nodes"]
    }

    ring_edges.add(tuple(ring["closing_edge"]))

    assert star_edges != ring_edges

    assert len(star_edges) == 4
    assert len(ring_edges) == 5
