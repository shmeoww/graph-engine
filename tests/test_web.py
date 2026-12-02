"""Тесты поддержки веб-интерфейса: снимок графа, управление узлами, статика."""

from helpers import id_for_node


def test_snapshot_returns_committed_data(node):
    node.post("/vertex", json={"id": "anya", "label": "Person", "properties": {"name": "Аня"}})
    node.post("/edge", json={"from_id": "anya", "to_id": "boris", "type": "FRIEND"})
    data = node.get("/snapshot").json()
    assert [v["id"] for v in data["vertices"]] == ["anya"]
    assert data["edges"][0]["to_id"] == "boris"


def test_snapshot_hides_pending_data(node):
    operation = {"type": "create_vertex", "vertex": {"id": "anya", "label": "Person"}}
    node.post("/tx/prepare", json={"tx_id": "tx1", "operations": [operation]})
    assert node.get("/snapshot").json()["vertices"] == []


def test_graph_merges_snapshots_of_all_nodes(cluster):
    client, _ = cluster
    a, b = id_for_node(0), id_for_node(1)
    client.post("/vertex", json={"id": a, "label": "Person"})
    client.post("/vertex", json={"id": b, "label": "Person"})
    client.post("/edge", json={"from_id": a, "to_id": b, "type": "FRIEND"})
    data = client.get("/graph").json()
    assert {v["id"]: v["node"] for v in data["vertices"]} == {a: 1, b: 2}
    assert data["edges"][0]["node"] == 1
    assert data["unreachable"] == []


def test_graph_marks_unreachable_node(cluster):
    client, nodes = cluster
    client.post("/vertex", json={"id": id_for_node(0), "label": "Person"})
    client.post("/vertex", json={"id": id_for_node(1), "label": "Person"})
    nodes[1].state["offline"] = True
    data = client.get("/graph").json()
    assert data["unreachable"] == [2]
    assert [v["node"] for v in data["vertices"]] == [1]
    assert data["nodes"][1]["status"] == "unreachable"


def test_cluster_mode_toggle(cluster):
    client, _ = cluster
    assert client.post("/cluster/2/mode", json={"offline": True}).json()["offline"] is True
    statuses = [n["status"] for n in client.get("/health").json()["nodes"]]
    assert statuses == ["ok", "offline"]
    client.post("/cluster/2/mode", json={"offline": False})
    statuses = [n["status"] for n in client.get("/health").json()["nodes"]]
    assert statuses == ["ok", "ok"]


def test_cluster_mode_unknown_node(cluster):
    client, _ = cluster
    assert client.post("/cluster/9/mode", json={"offline": True}).status_code == 404


def test_web_ui_is_served_and_api_still_works(cluster):
    client, _ = cluster
    page = client.get("/")
    assert page.status_code == 200
    assert "Graph Engine" in page.text
    assert client.get("/app.js").status_code == 200
    assert client.get("/style.css").status_code == 200
    # статика не перекрывает API и документацию
    assert client.get("/health").json()["coordinator"] == "ok"
    assert client.get("/docs").status_code == 200