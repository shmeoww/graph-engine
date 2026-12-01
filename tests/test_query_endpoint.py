"""Тесты POST /query: разбор, выполнение на двух узлах и трассировка."""

from helpers import id_for_node


def run(client, text):
    return client.post("/query", json={"query": text})


def test_create_vertices_via_query_go_to_owner_nodes(cluster):
    client, _ = cluster
    a, b = id_for_node(0), id_for_node(1)
    ra = run(client, f'CREATE ({a}:Person {{name: "Аня"}})').json()
    rb = run(client, f'CREATE ({b}:Person {{name: "Глеб"}})').json()
    assert ra["result"]["node"] == "1"
    assert rb["result"]["node"] == "2"


def test_create_edge_and_match_neighbors_across_nodes(cluster):
    client, _ = cluster
    a, b = id_for_node(0), id_for_node(1)
    run(client, f'CREATE ({a}:Person {{name: "Аня"}})')
    run(client, f'CREATE ({b}:Person {{name: "Глеб"}})')
    assert run(client, f"CREATE ({a})-[:FRIEND]->({b})").status_code == 200
    result = run(client, f"MATCH ({a})-[:FRIEND]->(x) RETURN x").json()["result"]
    assert result["count"] == 1
    assert result["vertices"][0]["id"] == b
    assert result["vertices"][0]["properties"]["name"] == "Глеб"


def test_match_neighbors_filters_by_edge_type(cluster):
    client, _ = cluster
    a, b, c = id_for_node(0), id_for_node(1), id_for_node(1, "w")
    for v in (a, b, c):
        run(client, f"CREATE ({v}:Person)")
    run(client, f"CREATE ({a})-[:FRIEND]->({b})")
    run(client, f"CREATE ({a})-[:COLLEAGUE]->({c})")
    friends = run(client, f"MATCH ({a})-[:FRIEND]->(x) RETURN x").json()["result"]
    assert [v["id"] for v in friends["vertices"]] == [b]
    everyone = run(client, f"MATCH ({a})-[]->(x) RETURN x").json()["result"]
    assert everyone["count"] == 2


def test_search_by_property_queries_all_nodes(cluster):
    client, _ = cluster
    a, b = id_for_node(0), id_for_node(1)
    run(client, f'CREATE ({a}:Person {{city: "Тула"}})')
    run(client, f'CREATE ({b}:Person {{city: "Тула"}})')
    run(client, f'CREATE ({id_for_node(0, "z")}:Person {{city: "Москва"}})')
    response = run(client, 'MATCH (x:Person {city: "Тула"}) RETURN x').json()
    assert response["result"]["count"] == 2
    searched_nodes = {s["where"] for s in response["trace"] if s["action"] == "search"}
    assert searched_nodes == {"node 1", "node 2"}


def test_match_by_id_asks_only_owner_node(cluster):
    client, _ = cluster
    b = id_for_node(1)
    run(client, f'CREATE ({b}:Person {{name: "Глеб"}})')
    response = run(client, f'MATCH (v {{id: "{b}"}}) RETURN v').json()
    assert response["result"]["count"] == 1
    lookups = [s for s in response["trace"] if s["action"] == "lookup vertices"]
    assert [s["where"] for s in lookups] == ["node 2"]


def test_trace_contains_parse_and_node_steps(cluster):
    client, _ = cluster
    response = run(client, f"CREATE ({id_for_node(0)}:Person)").json()
    assert response["trace"][0]["where"] == "coordinator"
    assert response["trace"][1]["where"] == "node 1"
    assert "ms" in response["trace"][1]


def test_syntax_error_returns_422(cluster):
    client, _ = cluster
    response = run(client, "DELETE (a)")
    assert response.status_code == 422
    assert "Syntax error" in response.json()["detail"]


def test_edge_to_missing_vertex_via_query(cluster):
    client, _ = cluster
    a = id_for_node(0)
    run(client, f"CREATE ({a}:Person)")
    response = run(client, f"CREATE ({a})-[:FRIEND]->(nobody)")
    assert response.status_code == 404


def test_query_fails_with_503_if_search_node_offline(cluster):
    client, nodes = cluster
    nodes[1].state["offline"] = True
    response = run(client, "MATCH (x:Person) RETURN x")
    assert response.status_code == 503