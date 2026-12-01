"""Координатор: принимает запросы клиента, определяет узел-владельца
по хэшу идентификатора и пересылает запрос на нужный узел."""

import asyncio
import time

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

import cluster
import executor
import node_client
import query_parser
from executor import Trace
from transactions import TransactionManager

app = FastAPI(title="Graph coordinator")
transactions = TransactionManager()

class VertexIn(BaseModel):
    id: str = Field(min_length=1, max_length=100)
    label: str = Field(min_length=1, max_length=50)
    properties: dict = Field(default_factory=dict)


class EdgeIn(BaseModel):
    from_id: str = Field(min_length=1, max_length=100)
    to_id: str = Field(min_length=1, max_length=100)
    type: str = Field(min_length=1, max_length=50)
    properties: dict = Field(default_factory=dict)


class QueryIn(BaseModel):
    query: str = Field(min_length=1, max_length=1000)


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

    nodes = await asyncio.gather(*[check(url) for url in cluster.nodes()])
    return {"coordinator": "ok", "nodes": list(nodes)}


@app.get("/route/{vertex_id}")
async def route(vertex_id: str):
    """Показывает, какому узлу принадлежит вершина (для отладки и демо)."""
    index = cluster.owner_index(vertex_id)
    return {"vertex": vertex_id, "node_index": index, "node_url": cluster.nodes()[index]}


@app.post("/vertex", status_code=201)
async def create_vertex(vertex: VertexIn):
    return await executor.create_vertex(vertex.model_dump(), Trace())


@app.get("/vertex/{vertex_id}")
async def get_vertex(vertex_id: str):
    return await node_client.call(
        "GET", cluster.node_for(vertex_id), f"/vertex/{vertex_id}"
    )


@app.post("/edge", status_code=201)
async def create_edge(edge: EdgeIn):
    return await executor.create_edge(edge.model_dump(), Trace())


@app.get("/vertex/{vertex_id}/neighbors")
async def get_neighbors(vertex_id: str, type: str | None = None):
    return await executor.get_neighbors(vertex_id, type, Trace())


@app.post("/query")
async def run_query(body: QueryIn):
    """Разбирает и выполняет текстовый запрос, возвращает результат и трассировку."""
    trace = Trace()
    started = time.perf_counter()
    try:
        query = query_parser.parse(body.query)
    except query_parser.QuerySyntaxError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    trace.add("coordinator", f"parse ({type(query).__name__})", (time.perf_counter() - started) * 1000)

    result = await executor.execute(query, trace)
    return {"query_type": type(query).__name__, "result": result, "trace": trace.steps}

@app.post("/tx/begin", status_code=201)
async def tx_begin():
    """Начинает транзакцию и возвращает её идентификатор."""
    return transactions.begin().view()


@app.post("/tx/{tx_id}/query")
async def tx_add_query(tx_id: str, body: QueryIn):
    """Добавляет в транзакцию операцию (запрос CREATE). Данные пока не затрагиваются."""
    return transactions.add_query(tx_id, body.query).view()


@app.post("/tx/{tx_id}/commit")
async def tx_commit(tx_id: str):
    """Фиксирует транзакцию протоколом двухфазной фиксации (2PC)."""
    return (await transactions.commit(tx_id)).view()


@app.post("/tx/{tx_id}/rollback")
async def tx_rollback(tx_id: str):
    """Отменяет транзакцию до COMMIT."""
    return (await transactions.rollback(tx_id)).view()


@app.post("/tx/{tx_id}/retry")
async def tx_retry(tx_id: str):
    """Повторно отправляет решение узлам, которые его не подтвердили."""
    return (await transactions.retry(tx_id)).view()


@app.get("/tx/{tx_id}")
async def tx_get(tx_id: str):
    """Состояние транзакции и её журнал."""
    return transactions.get(tx_id).view()


@app.get("/tx")
async def tx_list():
    """Последние транзакции, новые первыми."""
    return {"transactions": transactions.list_recent()}