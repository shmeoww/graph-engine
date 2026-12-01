"""Тесты парсера мини-языка запросов."""

import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "coordinator"))

from query_parser import (  # noqa: E402
    CreateEdge, CreateVertex, MatchNeighbors, MatchVertices, QuerySyntaxError, parse,
)


def test_create_vertex_with_properties():
    q = parse('CREATE (anya:Person {name: "Аня", age: 21, active: true})')
    assert q == CreateVertex("anya", "Person", {"name": "Аня", "age": 21, "active": True})


def test_create_vertex_without_properties():
    assert parse("CREATE (v-ivan:Person)") == CreateVertex("v-ivan", "Person", {})


def test_create_edge():
    assert parse("CREATE (anya)-[:FRIEND]->(gleb)") == CreateEdge("anya", "FRIEND", "gleb")


def test_match_neighbors_with_and_without_type():
    q = parse("MATCH (anya)-[:FRIEND]->(x) RETURN x")
    assert q == MatchNeighbors("anya", "FRIEND", "x", "x")
    assert parse("MATCH (anya)-[]->(x) RETURN x").edge_type is None


def test_match_vertices_by_label_and_property():
    q = parse('MATCH (x:Person {name: "Аня"}) RETURN x')
    assert q == MatchVertices("x", "Person", {"name": "Аня"}, "x")


def test_match_by_id_and_match_all():
    assert parse('MATCH (v {id: "anya"}) RETURN v').properties == {"id": "anya"}
    assert parse("MATCH (x) RETURN x") == MatchVertices("x", None, {}, "x")


def test_keywords_are_case_insensitive():
    assert isinstance(parse("create (a:Person)"), CreateVertex)
    assert isinstance(parse("match (x) return x"), MatchVertices)


def test_numbers_and_null_values():
    q = parse('CREATE (a:T {x: 3, y: 2.5, z: null, s: "a\\"b"})')
    assert q.properties == {"x": 3, "y": 2.5, "z": None, "s": 'a"b'}


@pytest.mark.parametrize("bad", [
    "DELETE (a)",
    "CREATE (a:Person",
    "CREATE (a)",
    "MATCH (a)-[:F]->(x)",
    "",
])
def test_syntax_errors(bad):
    with pytest.raises(QuerySyntaxError):
        parse(bad)


def test_return_variable_must_match_pattern():
    with pytest.raises(QuerySyntaxError):
        parse("MATCH (a)-[:F]->(x) RETURN y")