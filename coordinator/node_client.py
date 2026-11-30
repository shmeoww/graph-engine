"""HTTP-клиент для обращения координатора к узлам хранения."""

import httpx
from fastapi import HTTPException

# Один общий клиент с таймаутом: зависший узел не должен вешать координатор
client = httpx.AsyncClient(timeout=2.0)


class NodeUnavailable(Exception):
    """Узел не отвечает или находится в режиме отказа."""

    def __init__(self, url: str):
        super().__init__(f"Node {url} is unavailable")
        self.url = url


async def call(method: str, node_url: str, path: str, **kwargs):
    """Отправляет запрос узлу и возвращает JSON-ответ.

    Ошибки узла (404, 409 и др.) пробрасываются клиенту как есть,
    а недоступность узла превращается в NodeUnavailable.
    """
    try:
        response = await client.request(method, node_url + path, **kwargs)
    except httpx.HTTPError as exc:
        raise NodeUnavailable(node_url) from exc

    if response.status_code == 503:
        raise NodeUnavailable(node_url)
    if response.status_code >= 400:
        detail = response.json().get("detail", "Node error")
        raise HTTPException(status_code=response.status_code, detail=detail)
    return response.json()