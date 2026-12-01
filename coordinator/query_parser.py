"""Парсер мини-языка запросов (подмножество Cypher).

Поддерживаются четыре вида запросов:
    CREATE (anya:Person {name: "Аня"})              - создать вершину
    CREATE (anya)-[:FRIEND]->(gleb)                 - создать ребро
    MATCH (anya)-[:FRIEND]->(x) RETURN x            - соседи вершины
    MATCH (x:Person {name: "Аня"}) RETURN x         - поиск по типу и свойствам
Идентификатор в круглых скобках при CREATE и в начале MATCH-пути - это id вершины.
В одиночном MATCH-шаблоне ключ id в свойствах означает поиск по идентификатору.
"""

import json
from dataclasses import dataclass, field

from lark import Lark, Transformer
from lark.exceptions import UnexpectedEOF, UnexpectedInput

GRAMMAR = r"""
start: create_vertex | create_edge | match_neighbors | match_vertices

create_vertex:   "CREATE"i "(" ID ":" NAME [props] ")"
create_edge:     "CREATE"i "(" ID ")" "-" "[" ":" NAME "]" "->" "(" ID ")"
match_neighbors: "MATCH"i "(" ID ")" "-" "[" [":" NAME] "]" "->" "(" ID ")" return_clause
match_vertices:  "MATCH"i "(" ID [":" NAME] [props] ")" return_clause

return_clause: "RETURN"i ID

props: "{" [pair ("," pair)*] "}"
pair: ID ":" value
value: STRING -> string
     | NUMBER -> number
     | "true"  -> true
     | "false" -> false
     | "null"  -> null

ID: /[^\W\d][\w\-]*/
NAME: /[^\W\d][\w]*/
STRING: /"([^"\\]|\\.)*"/
NUMBER: /-?\d+(\.\d+)?/

%import common.WS
%ignore WS
"""


class QuerySyntaxError(Exception):
    """Запрос не соответствует грамматике."""


@dataclass
class CreateVertex:
    id: str
    label: str
    properties: dict = field(default_factory=dict)


@dataclass
class CreateEdge:
    from_id: str
    type: str
    to_id: str


@dataclass
class MatchNeighbors:
    from_id: str
    edge_type: str | None
    var: str
    return_var: str


@dataclass
class MatchVertices:
    var: str
    label: str | None
    properties: dict
    return_var: str


class _ToAst(Transformer):
    """Превращает дерево разбора Lark в простые объекты запросов."""

    def start(self, items):
        return items[0]

    def ID(self, token):
        return str(token)

    def NAME(self, token):
        return str(token)

    def string(self, items):
        return json.loads(items[0])

    def number(self, items):
        text = str(items[0])
        return float(text) if "." in text else int(text)

    def true(self, items):
        return True

    def false(self, items):
        return False

    def null(self, items):
        return None

    def value(self, items):
        return items[0]

    def pair(self, items):
        return (items[0], items[1])

    def props(self, items):
        return dict(item for item in items if item is not None)

    def return_clause(self, items):
        return items[0]

    def create_vertex(self, items):
        vertex_id, label, props = items
        return CreateVertex(vertex_id, label, props or {})

    def create_edge(self, items):
        return CreateEdge(from_id=items[0], type=items[1], to_id=items[2])

    def match_neighbors(self, items):
        from_id, edge_type, var, return_var = items
        return MatchNeighbors(from_id, edge_type, var, return_var)

    def match_vertices(self, items):
        var, label, props, return_var = items
        return MatchVertices(var, label, props or {}, return_var)


_parser = Lark(GRAMMAR, parser="earley", ambiguity="resolve")
_to_ast = _ToAst()


def parse(text: str):
    """Разбирает текст запроса и возвращает объект запроса.

    При ошибке бросает QuerySyntaxError с указанием места ошибки.
    """
    try:
        tree = _parser.parse(text.strip())
    except UnexpectedEOF as exc:
        raise QuerySyntaxError("Syntax error: unexpected end of query") from exc
    except UnexpectedInput as exc:
        context = exc.get_context(text.strip()).strip()
        raise QuerySyntaxError(
            f"Syntax error at line {exc.line}, column {exc.column}:\n{context}"
        ) from exc

    query = _to_ast.transform(tree)
    if isinstance(query, MatchNeighbors) and query.return_var != query.var:
        raise QuerySyntaxError(
            f"RETURN must use the pattern variable '{query.var}', got '{query.return_var}'"
        )
    if isinstance(query, MatchVertices) and query.return_var != query.var:
        raise QuerySyntaxError(
            f"RETURN must use the pattern variable '{query.var}', got '{query.return_var}'"
        )
    return query