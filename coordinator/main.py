"""Координатор: принимает запросы клиента, определяет узел-владельца
по хэшу идентификатора и пересылает запрос на нужный узел."""

import asyncio
import os

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

import node_client
from partition import node_index

# Адреса узлов задаются списком через запятую
NODES = [
    url.strip()
    for url in os.getenv("NODES", "http://localhost:8001,http://localhost:8002").split(",")
    if url.strip()
]

app = FastAPI(title="Graph coordinator")


class VertexIn(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    label: str = Field(min_length=1, max_length=50)
    properties: dict = Field(default_factory=dict)


class EdgeIn(BaseModel):
    from_id: str = Field(min_length=1, max_length=100)
    to_id: str = Field(min_length=1, max_length=100)
    type: str = Field(min_length=1, max_length=50)
    properties: dict = Field(default_factory=dict)


def node_for(vertex_id: str) -> str:
    """Адрес узла, на котором должна лежать вершина."""
    return NODES[node_index(vertex_id, len(NODES))]


@app.exception_handler(node_client.NodeUnavailable)
async def node_unavailable_handler(request, exc: node_client.NodeUnavailable):
    return JSONResponse(status_code=503, content={"detail": str(exc)})


@app.get("/health")
async def health():
    """Состояние координатора и всех узлов (опрашиваются параллельно)."""

    async def check(url: str):
        try:
            return {"url": url, **await node_client.call("GET", url, "/health")}
        except node_client.NodeUnavailable:
            return {"url": url, "status": "unreachable"}

    nodes = await asyncio.gather(*[check(url) for url in NODES])
    return {"coordinator": "ok", "nodes": list(nodes)}


@app.get("/route/{vertex_id}")
async def route(vertex_id: str):
    """Показывает, какому узлу принадлежит вершина (для отладки и демо)."""
    index = node_index(vertex_id, len(NODES))
    return {"vertex": vertex_id, "node_index": index, "node_url": NODES[index]}


@app.post("/vertex", status_code=201)
async def create_vertex(vertex: VertexIn):
    return await node_client.call(
        "POST", node_for(vertex.id), "/vertex", json=vertex.model_dump()
    )


@app.get("/vertex/{vertex_id}")
async def get_vertex(vertex_id: str):
    return await node_client.call("GET", node_for(vertex_id), f"/vertex/{vertex_id}")


@app.post("/edge", status_code=201)
async def create_edge(edge: EdgeIn):
    """Создаёт ребро на узле исходной вершины.

    Целевая вершина может лежать на другом узле, поэтому сначала
    проверяем её существование. Эта проверка пока не атомарна:
    транзакции (2PC) появятся на следующих рубежах.
    """
    try:
        await node_client.call("GET", node_for(edge.to_id), f"/vertex/{edge.to_id}")
    except HTTPException as exc:
        if exc.status_code == 404:
            raise HTTPException(status_code=404, detail="Target vertex not found")
        raise
    return await node_client.call(
        "POST", node_for(edge.from_id), "/edge", json=edge.model_dump()
    )


@app.get("/vertex/{vertex_id}/neighbors")
async def get_neighbors(vertex_id: str, type: str | None = None):
    params = {"type": type} if type else None
    return await node_client.call(
        "GET", node_for(vertex_id), f"/vertex/{vertex_id}/neighbors", params=params
    )