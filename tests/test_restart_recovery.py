"""进程重启后的恢复：会话/游标/旧修订/清除标记全部依赖 SQLite 持久化。"""
from __future__ import annotations

import pytest
from httpx import ASGITransport, AsyncClient

from search_service.app import create_app

pytestmark = pytest.mark.asyncio

ALICE = {"X-User": "alice"}


async def _client(db_path: str):
    app = create_app(db_path=db_path, ttl=3600.0)
    transport = ASGITransport(app=app)
    client = AsyncClient(transport=transport, base_url="http://test")
    # httpx 不自动跑 lifespan，手动进入
    await client.__aenter__()
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    return client, app, lifespan


async def _close(client, lifespan):
    await lifespan.__aexit__(None, None, None)
    await client.__aexit__(None, None, None)


async def test_session_and_cursor_survive_restart(tmp_path):
    db_path = str(tmp_path / "restart.db")
    client, app, lifespan = await _client(db_path)
    try:
        await client.post(
            "/documents",
            json={
                "doc_id": "d1", "title": "kw", "body": "old text",
                "tags": ["x"], "readers": ["alice"],
            },
            headers=ALICE,
        )
        r = await client.post(
            "/search/sessions",
            json={"query": "kw", "tags": [], "page_size": 5},
            headers=ALICE,
        )
        sid = r.json()["session_id"]
        cursor = r.json()["next_cursor"]
        # 改文档，制造需要保留的旧修订
        await client.post(
            "/documents",
            json={"doc_id": "d1", "title": "kw", "body": "new text",
                  "readers": ["alice"]},
            headers=ALICE,
        )
    finally:
        await _close(client, lifespan)

    # ---- 重启 ----
    client2, app2, lifespan2 = await _client(db_path)
    try:
        # 旧游标重送仍然有效，且读到的是会话固化的旧文本
        resp = await client2.get(
            f"/search/pages?cursor={cursor}", headers=ALICE
        )
        assert resp.status_code == 200
        items = resp.json()["items"]
        assert items and items[0]["body"] == "old text"
        assert "new text" not in resp.text

        # 新搜索命中的是新修订
        r2 = await client2.post(
            "/search/sessions",
            json={"query": "kw", "tags": [], "page_size": 5},
            headers=ALICE,
        )
        fresh = await client2.get(
            f"/search/pages?cursor={r2.json()['next_cursor']}",
            headers=ALICE,
        )
        assert fresh.json()["items"][0]["body"] == "new text"

        # 旧会话仍可显式关闭
        closed = await client2.delete(
            f"/search/sessions/{sid}", headers=ALICE
        )
        assert closed.status_code == 200
        gone = await client2.get(
            f"/search/pages?cursor={cursor}", headers=ALICE
        )
        assert gone.status_code == 410
    finally:
        await _close(client2, lifespan2)


async def test_purge_marker_survives_restart(tmp_path):
    db_path = str(tmp_path / "purge.db")
    client, app, lifespan = await _client(db_path)
    try:
        await client.post(
            "/documents",
            json={"doc_id": "d1", "title": "kw", "body": "top secret",
                  "readers": ["alice"]},
            headers=ALICE,
        )
        r = await client.post(
            "/search/sessions",
            json={"query": "kw", "tags": [], "page_size": 5},
            headers=ALICE,
        )
        cursor = r.json()["next_cursor"]
        assert (await client.post("/documents/d1/purge",
                                  headers=ALICE)).status_code == 200
    finally:
        await _close(client, lifespan)

    client2, app2, lifespan2 = await _client(db_path)
    try:
        # 重启后旧搜索仍读不到已清除字节
        resp = await client2.get(
            f"/search/pages?cursor={cursor}", headers=ALICE
        )
        assert resp.json()["items"] == []
        assert "top secret" not in resp.text
        # 幂等清除仍返回同一 purge 记录
        again = await client2.post("/documents/d1/purge", headers=ALICE)
        assert again.json()["already_purged"] is True
        # 新写入同 id 被拒绝（防止清除标记被覆盖）
        conflict = await client2.post(
            "/documents",
            json={"doc_id": "d1", "title": "kw", "body": "reborn",
                  "readers": ["alice"]},
            headers=ALICE,
        )
        assert conflict.status_code == 409
    finally:
        await _close(client2, lifespan2)


async def test_expiry_state_survives_restart(tmp_path):
    db_path = str(tmp_path / "ttl.db")
    client, app, lifespan = await _client(db_path)
    try:
        await client.post(
            "/documents",
            json={"doc_id": "d1", "title": "kw", "body": "x",
                  "readers": ["alice"]},
            headers=ALICE,
        )
        r = await client.post(
            "/search/sessions",
            json={"query": "kw", "tags": [], "page_size": 5},
            headers=ALICE,
        )
        cursor = r.json()["next_cursor"]
        assert r.json()["expires_at"] == 1000 + 3600
        # 旧时钟推进但不过期
        await client.post(
            "/admin/clock/advance", json={"seconds": 1000}, headers=ALICE
        )
    finally:
        await _close(client, lifespan)

    # 重启后是全新时钟（从 1000 起）；expires_clock=4600 已持久化，
    # 因此新时钟下会话仍然有效，推进越过 4600 后才失效。
    client2, app2, lifespan2 = await _client(db_path)
    try:
        still = await client2.get(
            f"/search/pages?cursor={cursor}", headers=ALICE
        )
        assert still.status_code == 200
        await client2.post(
            "/admin/clock/advance", json={"seconds": 3601}, headers=ALICE
        )
        expired = await client2.get(
            f"/search/pages?cursor={cursor}", headers=ALICE
        )
        assert expired.status_code == 410
    finally:
        await _close(client2, lifespan2)
