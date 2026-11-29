"""pytest 公共夹具与 ASGI 测试助手。"""
from __future__ import annotations

import asyncio
import json
from typing import Any, Optional

import httpx
import pytest

from search_service.app import NoopHooks, create_app


@pytest.fixture
def app(tmp_path):
    application = create_app(db_path=str(tmp_path / "test.db"), ttl=3600.0)
    return application


@pytest.fixture
async def client(app):
    # ASGITransport 不驱动 lifespan，手动进入以初始化 app.state 中的服务
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    transport = httpx.ASGITransport(app=app)
    try:
        async with httpx.AsyncClient(
            transport=transport, base_url="http://test"
        ) as ac:
            yield ac
    finally:
        await lifespan.__aexit__(None, None, None)


class GateHooks(NoopHooks):
    """可在指定阶段阻塞并释放的测试钩子。"""

    def __init__(self) -> None:
        self.blocks: dict[str, asyncio.Event] = {}
        self.calls: dict[str, int] = {}

    def block(self, name: str) -> asyncio.Event:
        ev = asyncio.Event()
        self.blocks[name] = ev
        return ev

    def open(self, name: str) -> None:
        self.blocks[name].set()

    async def _run(self, name: str) -> None:
        self.calls[name] = self.calls.get(name, 0) + 1
        ev = self.blocks.get(name)
        if ev is not None and not ev.is_set():
            await ev.wait()

    async def before_plan(self, user: str) -> None:
        await self._run("before_plan")

    async def before_holds_start(self, doc_ids: list[str]) -> None:
        await self._run("before_holds_start")

    async def after_first_byte(self, doc_ids: list[str]) -> None:
        await self._run("after_first_byte")

    async def between_items(self, index: int, doc_id: str) -> None:
        await self._run("between_items")


@pytest.fixture
def hooks(app):
    gh = GateHooks()
    app.state.hooks = gh
    return gh


async def asgi_request(
    app,
    method: str,
    path: str,
    headers: Optional[dict[str, str]] = None,
    body: bytes = b"",
) -> dict[str, Any]:
    """完整收集一次 ASGI 调用的消息（httpx 常规请求的底层等价物）。"""
    hdrs = [(k.lower().encode(), v.encode()) for k, v in (headers or {}).items()]
    if body:
        hdrs.append((b"content-type", b"application/json"))
    messages: list[dict[str, Any]] = []
    sent = False

    async def receive():
        nonlocal sent
        if not sent:
            sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "headers": hdrs,
        "client": ("testclient", 50000),
        "server": ("testserver", 80),
    }
    await app(scope, receive, send)
    return _flatten(messages)


def _flatten(messages: list[dict[str, Any]]) -> dict[str, Any]:
    status = 200
    headers: dict[str, bytes] = {}
    body = bytearray()
    for m in messages:
        if m["type"] == "http.response.start":
            status = m["status"]
            headers = {k.decode(): v for k, v in m.get("headers", [])}
        elif m["type"] == "http.response.body":
            body.extend(m.get("body", b""))
    raw = bytes(body)
    parsed: Any = None
    if raw:
        try:
            parsed = json.loads(raw)
        except json.JSONDecodeError:
            parsed = None
    return {"status": status, "headers": headers, "body": raw, "json": parsed}


async def asgi_request_disconnect_after_first_body(
    app, method: str, path: str, headers: dict[str, str], body: bytes = b""
) -> dict[str, Any]:
    """模拟客户端在收到第一个 body 帧后立刻断连。

    返回首帧信息，并在 app 任务被取消后确保 finally 释放逻辑跑完。
    """
    hdrs = [(k.lower().encode(), v.encode()) for k, v in headers.items()]
    hdrs.append((b"content-type", b"application/json"))
    messages: list[dict[str, Any]] = []
    request_sent = False
    first_body = asyncio.Event()
    cancelled = False

    async def receive():
        nonlocal request_sent
        if not request_sent:
            request_sent = True
            return {"type": "http.request", "body": body, "more_body": False}
        # 客户端已断：持续报告 disconnect
        return {"type": "http.disconnect"}

    async def send(message):
        messages.append(message)
        if message["type"] == "http.response.body" and message.get("body"):
            first_body.set()

    scope = {
        "type": "http",
        "asgi": {"version": "3.0"},
        "http_version": "1.1",
        "method": method,
        "scheme": "http",
        "path": path,
        "raw_path": path.encode(),
        "query_string": b"",
        "headers": hdrs,
        "client": ("testclient", 50000),
        "server": ("testserver", 80),
    }

    task = asyncio.create_task(app(scope, receive, send))
    # 等首字节
    await asyncio.wait_for(first_body.wait(), timeout=5)
    task.cancel()
    try:
        await task
    except asyncio.CancelledError:
        cancelled = True
    return {
        "cancelled": cancelled,
        "first_messages": messages,
        "first_body": next(
            (m.get("body", b"")
             for m in messages if m["type"] == "http.response.body"),
            b"",
        ),
    }
