"""Тесты демонстрационных данных, сброса и очистки узла."""

from helpers import id_for_node  # добавляет coordinator/ в sys.path

import query_parser  # noqa: E402
from demo import DEMO_QUERIES  # noqa: E402

DEMO_VERTICES = 12
DEMO_EDGES = 14


def totals(client, key):
    return [n[key] for n in client.get("/health").json()["nodes"]]


def test_demo_queries_are_valid_create_statements():
    parsed = [query_parser.parse(q) for q in DEMO_QUERIES]
    vertices = [q for q in parsed if isinstance(q, query_parser.CreateVertex)]
    edges = [q for q in parsed if isinstance(q, query_parser.CreateEdge)]
    assert len(vertices) == DEMO_VERTICES
    assert len(edges) == DEMO_EDGES
    assert len(vertices) + len(edges) == len(parsed)


def test_demo_reset_loads_graph_on_both_nodes(cluster):
    client, _ = cluster
    response = client.post("/demo/reset")
    assert response.status_code == 200
    assert response.json()["vertices"] == DEMO_VERTICES
    assert response.json()["edges"] == DEMO_EDGES
    per_node = totals(client, "vertices")
    assert sum(per_node) == DEMO_VERTICES
    assert min(per_node) > 0  # данные есть на обоих узлах
    assert sum(totals(client, "edges")) == DEMO_EDGES


def test_demo_graph_has_cross_node_edges(cluster):
    client, _ = cluster
    client.post("/demo/reset")
    graph = client.get("/graph").json()
    node_of = {v["id"]: v["node"] for v in graph["vertices"]}
    cross = [e for e in graph["edges"] if node_of[e["from_id"]] != node_of[e["to_id"]]]
    assert len(cross) >= 3


def test_demo_reset_clears_old_data_and_is_repeatable(cluster):
    client, _ = cluster
    custom = id_for_node(0, "custom")
    client.post("/vertex", json={"id": custom, "label": "Person"})
    client.post("/demo/reset")
    assert client.get(f"/vertex/{custom}").status_code == 404
    assert client.post("/demo/reset").status_code == 200  # повтор без конфликта дубликатов
    assert sum(totals(client, "vertices")) == DEMO_VERTICES


def test_demo_reset_leaves_single_committed_transaction(cluster):
    client, _ = cluster
    client.post("/demo/reset")
    client.post("/demo/reset")
    listed = client.get("/tx").json()["transactions"]
    assert len(listed) == 1
    assert listed[0]["state"] == "committed"
    assert totals(client, "pending_transactions") == [0, 0]


def test_demo_reset_fails_if_node_is_offline(cluster):
    client, nodes = cluster
    nodes[1].state["offline"] = True
    assert client.post("/demo/reset").status_code == 503


def test_queries_work_on_demo_graph(cluster):
    client, _ = cluster
    client.post("/demo/reset")

    def run(text):
        return client.post("/query", json={"query": text}).json()["result"]

    friends = run("MATCH (anya)-[:FRIEND]->(x) RETURN x")
    assert sorted(v["id"] for v in friends["vertices"]) == ["boris", "gleb"]
    moscow = run('MATCH (x:Person {city: "Москва"}) RETURN x')
    assert moscow["count"] == 4
    assert run("MATCH (x:Person) RETURN x")["count"] == 9


def test_node_clear_removes_everything(node):
    node.post("/vertex", json={"id": "anya", "label": "Person"})
    node.post("/edge", json={"from_id": "anya", "to_id": "boris", "type": "FRIEND"})
    operation = {"type": "create_vertex", "vertex": {"id": "gleb", "label": "Person"}}
    node.post("/tx/prepare", json={"tx_id": "tx1", "operations": [operation]})

    assert node.post("/admin/clear").json()["cleared"] is True
    health = node.get("/health").json()
    assert (health["vertices"], health["edges"], health["pending_transactions"]) == (0, 0, 0)
    assert node.get("/tx/tx1").status_code == 404
    assert node.post("/vertex", json={"id": "anya", "label": "Person"}).status_code == 201


def test_node_clear_blocked_when_offline(node):
    node.post("/admin/mode", json={"offline": True})
    assert node.post("/admin/clear").status_code == 503