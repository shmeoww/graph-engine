"""Общие вспомогательные средства для тестов кластера."""

import importlib.util
import sys
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "coordinator"))

from partition import node_index  # noqa: E402


class RoutingTransport(httpx.AsyncBaseTransport):
    """Направляет запросы координатора в приложения узлов по имени хоста."""

    def __init__(self, apps):
        self.transports = {h: httpx.ASGITransport(app=a) for h, a in apps.items()}

    async def handle_async_request(self, request):
        return await self.transports[request.url.host].handle_async_request(request)


def load(name, path, monkeypatch, **env):
    """Загружает модуль с заданными переменными окружения."""
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    spec = importlib.util.spec_from_file_location(name, path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def id_for_node(index, prefix="v"):
    """Подбирает идентификатор, который попадёт на заданный узел (0 или 1)."""
    for i in range(1000):
        candidate = f"{prefix}{i}"
        if node_index(candidate, 2) == index:
            return candidate

class FlakyTransport(RoutingTransport):
    """Транспорт, который по условию имитирует сетевой сбой (таймаут)."""

    def __init__(self, apps, should_fail):
        super().__init__(apps)
        self.should_fail = should_fail

    async def handle_async_request(self, request):
        if self.should_fail(request):
            raise httpx.ReadTimeout("simulated timeout", request=request)
        return await super().handle_async_request(request)