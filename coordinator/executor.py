"""Исполнитель запросов: превращает разобранный запрос в обращения к узлам.

Операции по идентификатору идут на один узел-владелец. Поиск по свойствам
рассылается на все узлы параллельно (fan-out), результаты объединяются (fan-in).
Каждый шаг записывается в трассировку: на каком узле, что и за сколько мс.
"""

import asyncio
import time
from collections import defaultdict

from fastapi import HTTPException

import cluster
import node_client
from query_parser import CreateEdge, CreateVertex, MatchNeighbors, MatchVertices


class Trace:
    """Журнал шагов выполнения запроса."""

    def __init__(self):
        self.steps: list[dict] = []

    def add(self, where: str, action: str, ms: float, count: int | None = None):
        step = {"where": where, "action": action, "ms": round(ms, 1)}
        if count is not None:
            step["count"] = count
        self.steps.append(step)

    async def node_call(self, node_url: str, action: str, method: str, path: str, **kwargs):
        """Обращение к узлу с замером времени и записью в трассировку."""
        started = time.perf_counter()
        where = f"node {cluster.nodes().index(node_url) + 1}"
        try:
            data = await node_client.call(method, node_url, path, **kwargs)
        except Exception:
            self.add(where, f"{action} (failed)", (time.perf_counter() - started) * 1000)
            raise
        count = None
        for key in ("vertices", "edges"):
            if isinstance(data, dict) and key in data:
                count = len(data[key])
        self.add(where, action, (time.perf_counter() - started) * 1000, count)
        return data


async def create_vertex(vertex: dict, trace: Trace) -> dict:
    return await trace.node_call(
        cluster.node_for(vertex["id"]), "create vertex", "POST", "/vertex", json=vertex
    )


async def create_edge(edge: dict, trace: Trace) -> dict:
    """Создаёт ребро на узле исходной вершины.

    Целевая вершина может лежать на другом узле, поэтому сначала проверяем её
    существование. Удаление вершин не поддерживается, поэтому проверка безопасна.
    Атомарные операции из нескольких шагов выполняет менеджер транзакций.
    """
    try:
        await trace.node_call(
            cluster.node_for(edge["to_id"]), "check target", "GET", f"/vertex/{edge['to_id']}"
        )
    except HTTPException as exc:
        if exc.status_code == 404:
            raise HTTPException(status_code=404, detail="Target vertex not found")
        raise
    return await trace.node_call(
        cluster.node_for(edge["from_id"]), "create edge", "POST", "/edge", json=edge
    )


async def get_neighbors(vertex_id: str, edge_type: str | None, trace: Trace) -> dict:
    params = {"type": edge_type} if edge_type else None
    return await trace.node_call(
        cluster.node_for(vertex_id), "get neighbors", "GET",
        f"/vertex/{vertex_id}/neighbors", params=params,
    )


async def fetch_vertices(ids: list[str], trace: Trace) -> dict[str, dict]:
    """Читает вершины по id: группирует по узлам-владельцам, один запрос на узел."""
    by_node: dict[str, list[str]] = defaultdict(list)
    for vertex_id in dict.fromkeys(ids):
        by_node[cluster.node_for(vertex_id)].append(vertex_id)

    responses = await asyncio.gather(*[
        trace.node_call(url, "lookup vertices", "POST", "/vertices/lookup", json={"ids": group})
        for url, group in by_node.items()
    ])
    return {v["id"]: v for response in responses for v in response["vertices"]}


async def _search_all_nodes(label, properties: dict, trace: Trace) -> list[dict]:
    """Поиск на всех узлах параллельно (fan-out) и объединение результатов (fan-in)."""
    responses = await asyncio.gather(*[
        trace.node_call(
            url, "search", "POST", "/search", json={"label": label, "properties": properties}
        )
        for url in cluster.nodes()
    ])
    merged = [v for response in responses for v in response["vertices"]]
    return sorted(merged, key=lambda v: v["id"])


async def execute(query, trace: Trace) -> dict:
    """Выполняет разобранный запрос и возвращает результат."""
    if isinstance(query, CreateVertex):
        created = await create_vertex(
            {"id": query.id, "label": query.label, "properties": query.properties}, trace
        )
        return {"created": "vertex", **created}

    if isinstance(query, CreateEdge):
        created = await create_edge(
            {"from_id": query.from_id, "to_id": query.to_id, "type": query.type}, trace
        )
        return {"created": "edge", **created}

    if isinstance(query, MatchNeighbors):
        neighbors = await get_neighbors(query.from_id, query.edge_type, trace)
        ids = [edge["to_id"] for edge in neighbors["edges"]]
        found = await fetch_vertices(ids, trace) if ids else {}
        vertices = [found[i] for i in dict.fromkeys(ids) if i in found]
        return {"vertices": vertices, "count": len(vertices)}

    if isinstance(query, MatchVertices):
        properties = dict(query.properties)
        vertex_id = properties.pop("id", None)
        if vertex_id is not None:
            # поиск по идентификатору: достаточно одного узла-владельца
            found = await fetch_vertices([str(vertex_id)], trace)
            vertices = [
                v for v in found.values()
                if (query.label is None or v["label"] == query.label)
                and all(v["properties"].get(k) == val for k, val in properties.items())
            ]
        else:
            vertices = await _search_all_nodes(query.label, properties, trace)
        return {"vertices": vertices, "count": len(vertices)}

    raise HTTPException(status_code=400, detail="Unsupported query")