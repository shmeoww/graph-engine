"""Координатор: принимает запросы клиента, определяет узел-владельца
по хэшу идентификатора, выполняет запросы и распределённые транзакции.
При запуске доводит до конца транзакции, незавершённые в журнале."""

import asyncio
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal

from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from fastapi.staticfiles import StaticFiles
from pydantic import BaseModel, Field

import cluster
import executor
import node_client
import query_parser
from demo import DEMO_QUERIES
from executor import Trace
from transactions import TransactionManager

transactions = TransactionManager()


@asynccontextmanager
async def lifespan(app: FastAPI):
    """При старте в фоне восстанавливаются транзакции из журнала."""
    task = asyncio.create_task(transactions.recover_in_background())
    yield
    task.cancel()


app = FastAPI(title="Graph coordinator", lifespan=lifespan)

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

class ModeIn(BaseModel):
    offline: bool


class CrashPointIn(BaseModel):
    point: Literal["after_prepare", "after_decision"] | None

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

@app.get("/graph")
async def graph():
    """Снимок всего графа для визуализации.

    Используется только интерфейсом: запросы исполняются распределённо
    и весь граф не читают. Недоступные узлы пропускаются и перечисляются отдельно.
    """

    async def fetch(url: str):
        try:
            return await node_client.call("GET", url, "/snapshot")
        except node_client.NodeUnavailable:
            return None

    snapshots = await asyncio.gather(*[fetch(url) for url in cluster.nodes()])
    nodes, vertices, edges, unreachable = [], [], [], []
    for index, data in enumerate(snapshots, start=1):
        if data is None:
            nodes.append({"index": index, "status": "unreachable"})
            unreachable.append(index)
            continue
        nodes.append({"index": index, "status": "ok"})
        vertices += [{**v, "node": index} for v in data["vertices"]]
        edges += [{**e, "node": index} for e in data["edges"]]
    return {"nodes": nodes, "vertices": vertices, "edges": edges, "unreachable": unreachable}


@app.post("/cluster/{index}/mode")
async def set_node_mode(index: int, body: ModeIn):
    """Включает или выключает имитацию отказа узла (нумерация узлов с 1)."""
    urls = cluster.nodes()
    if not 1 <= index <= len(urls):
        raise HTTPException(status_code=404, detail="Unknown node")
    return await node_client.call(
        "POST", urls[index - 1], "/admin/mode", json=body.model_dump()
    )

@app.post("/admin/crash-point")
async def set_crash_point(body: CrashPointIn):
    """Имитация отказа координатора для демонстрации восстановления.

    after_prepare  - процесс завершится после PREPARE, до записи решения;
    after_decision - после записи решения в журнал, до рассылки узлам.
    Срабатывает один раз, при следующем COMMIT.
    """
    transactions.crash_point = body.point
    return {"crash_point": body.point}


@app.post("/demo/reset")
async def demo_reset():
    """Очищает все узлы и загружает демонстрационный граф одной транзакцией 2PC."""
    await asyncio.gather(
        *[node_client.call("POST", url, "/admin/clear") for url in cluster.nodes()]
    )
    transactions.clear()
    tx = transactions.begin()
    for query in DEMO_QUERIES:
        transactions.add_query(tx.id, query)
    result = await transactions.commit(tx.id)
    if result.state != "committed":
        raise HTTPException(
            status_code=500, detail=f"Demo load failed: {result.reason or result.state}"
        )
    vertices = sum(1 for op in result.operations if op["type"] == "create_vertex")
    return {"tx_id": result.id, "vertices": vertices, "edges": len(result.operations) - vertices}

def find_web_dir() -> Path | None:
    """Папка веб-интерфейса: WEB_DIR, ./web (том в Docker) или ../web (репозиторий)."""
    here = Path(__file__).resolve().parent
    for candidate in (os.getenv("WEB_DIR"), here / "web", here.parent / "web"):
        if candidate and Path(candidate).is_dir():
            return Path(candidate)
    return None


# Статика подключается последней, чтобы маршруты API имели приоритет
WEB_DIR = find_web_dir()
if WEB_DIR is not None:
    app.mount("/", StaticFiles(directory=WEB_DIR, html=True), name="web")