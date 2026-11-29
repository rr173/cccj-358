"""清除协议：首字节竞争、等待已开始响应、断连不卡死、幂等、GC 保护。"""
from __future__ import annotations

import asyncio

import pytest

from tests.conftest import (
    asgi_request,
    asgi_request_disconnect_after_first_body,
)

pytestmark = pytest.mark.asyncio

ALICE = {"X-User": "alice"}


async def _put(client, doc_id, title="kw", body="secret body",
               tags=None, readers=None):
    return await client.post(
        "/documents",
        json={
            "doc_id": doc_id, "title": title, "body": body,
            "tags": tags or [], "readers": readers or ["alice"],
        },
        headers=ALICE,
    )


async def _cursor(client, query="kw", page_size=10):
    r = await client.post(
        "/search/sessions",
        json={"query": query, "tags": [], "page_size": page_size},
        headers=ALICE,
    )
    return r.json()["next_cursor"]


async def test_purge_before_first_byte_drops_response(client, hooks, app):
    await _put(client, "d1")
    cursor = await _cursor(client)

    gate = hooks.block("before_holds_start")
    page_task = asyncio.create_task(
        client.get(f"/search/pages?cursor={cursor}", headers=ALICE)
    )
    # 等生成器跑到首字节前的钩子（租约仍全是 pending）
    await asyncio.wait_for(_wait_call(hooks, "before_holds_start"), timeout=5)

    purge = await client.post("/documents/d1/purge", headers=ALICE)
    assert purge.status_code == 200  # 没有已开始的响应，立即完成
    hooks.open("before_holds_start")

    resp = await page_task
    # 一个正文字节都没发出过：整条被静默剔除，空页且无泄露
    data = resp.json()
    assert data["items"] == []
    assert "secret body" not in resp.text
    gate.clear()

    # 持久化确认：修订字节已清除，标记保留
    db = app.state.db
    doc = await db.get_document("d1")
    rev = await db.get_revision(doc["current_rev_id"])
    assert rev["purged"] == 1
    assert rev["body"] is None and rev["title"] is None and rev["tags_json"] is None
    assert await db.get_purge("d1") is not None


async def test_purge_waits_for_started_response_then_completes(client, hooks):
    for i in range(4):
        await _put(client, f"d{i}", body=f"secret-{i}")
    cursor = await _cursor(client, page_size=4)

    # 首字节发出后挂住：响应已开始、租约仍持有
    gate = hooks.block("after_first_byte")
    page_task = asyncio.create_task(
        client.get(f"/search/pages?cursor={cursor}", headers=ALICE)
    )
    await asyncio.wait_for(_wait_call(hooks, "after_first_byte"), timeout=5)
    # 首字节已发出；此时发起清除，必须阻塞等待该响应结束
    purge_task = asyncio.create_task(
        client.post("/documents/d1/purge", headers=ALICE)
    )
    await asyncio.sleep(0.05)
    assert not purge_task.done()

    gate.set()
    purge_result = await asyncio.wait_for(purge_task, timeout=5)
    assert purge_result.json()["already_purged"] is False

    resp = await page_task
    # 已开始的响应可以完成，里面是首字节时刻之前读到的旧文本
    assert "secret-0" in resp.text

    # 清除完成后任何新搜索都读不到 d1 的字节，其它文档不受影响
    new_cursor = await _cursor(client)
    again = await client.get(
        f"/search/pages?cursor={new_cursor}", headers=ALICE
    )
    ids = [i["doc_id"] for i in again.json()["items"]]
    assert "d1" not in ids
    assert {"d0", "d2", "d3"}.issubset(set(ids))
    assert "secret-1" not in again.text


async def test_disconnect_unblocks_purge(client, hooks, app):
    for i in range(3):
        await _put(client, f"d{i}", body=f"secret-{i}")
    cursor = await _cursor(client, page_size=3)

    gate = hooks.block("after_first_byte")

    page_task = asyncio.create_task(
        client.get(f"/search/pages?cursor={cursor}", headers=ALICE)
    )
    await asyncio.wait_for(_wait_call(hooks, "after_first_byte"), timeout=5)

    purge_task = asyncio.create_task(
        client.post("/documents/d0/purge", headers=ALICE)
    )
    await asyncio.sleep(0.05)
    assert not purge_task.done()

    # 模拟客户端断连
    page_task.cancel()
    with pytest.raises((asyncio.CancelledError, Exception)):
        await page_task

    # 断连释放租约，清除必须能完成，不永久卡住
    purge_result = await asyncio.wait_for(purge_task, timeout=5)
    assert purge_result.status_code == 200
    assert app.state.registry.active_holds("d0") == 0
    gate.set()


async def test_disconnect_at_asgi_level_releases_hold(app, hooks):
    async with app.router.lifespan_context(app):
        await asgi_request(
            app, "POST", "/documents",
            headers={"x-user": "alice"},
            body=b'{"doc_id":"d1","title":"kw","body":"secret",'
            b'"readers":["alice"]}',
        )
        start = await asgi_request(
            app, "POST", "/search/sessions",
            headers={"x-user": "alice"},
            body=b'{"query":"kw","tags":[],"page_size":5}',
        )
        cursor = start["json"]["next_cursor"]

        gate = hooks.block("after_first_byte")
        result = await asgi_request_disconnect_after_first_body(
            app, "GET",
            f"/search/pages?cursor={cursor}",
            headers={"x-user": "alice"},
        )
        assert result["first_body"]  # 首字节确实发出
        # 给 finally 一个调度周期
        await asyncio.sleep(0.05)
        assert app.state.registry.active_holds("d1") == 0
        gate.set()


async def test_purge_is_idempotent(client):
    await _put(client, "d1")
    first = (await client.post("/documents/d1/purge", headers=ALICE)).json()
    second = (await client.post("/documents/d1/purge", headers=ALICE)).json()
    assert second["already_purged"] is True
    assert second["purge_id"] == first["purge_id"]


async def test_concurrent_purge_serialized_and_consistent(client, app):
    await _put(client, "d1")
    results = await asyncio.gather(
        *[
            client.post("/documents/d1/purge", headers=ALICE)
            for _ in range(5)
        ]
    )
    assert all(r.status_code == 200 for r in results)
    payloads = [r.json() for r in results]
    purge_ids = {p["purge_id"] for p in payloads}
    assert len(purge_ids) == 1  # 只有一个真正生效
    assert sum(1 for p in payloads if not p["already_purged"]) == 1
    # DB 中只有一条清除事件
    cur = await app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM purge_events WHERE doc_id='d1'"
    )
    assert (await cur.fetchone())["n"] == 1


async def test_purge_unknown_doc_404(client):
    resp = await client.post("/documents/nope/purge", headers=ALICE)
    assert resp.status_code == 404


async def test_purge_clears_old_revisions_of_all_sessions(client, app):
    # 两次修订；旧会话持有旧 rev，清除必须抹掉该文档所有修订的字节
    await _put(client, "d1", title="kw", body="v1 secret")
    c1 = await _cursor(client)
    await _put(client, "d1", title="kw", body="v2 secret")
    c2 = await _cursor(client)

    purge = await client.post("/documents/d1/purge", headers=ALICE)
    assert purge.status_code == 200

    for cursor in (c1, c2):
        resp = await client.get(
            f"/search/pages?cursor={cursor}", headers=ALICE
        )
        assert resp.json()["items"] == []
        assert "secret" not in resp.text


async def test_purge_timeout_does_not_delete_bytes(client, app):
    await _put(client, "d1")
    cursor = await _cursor(client)
    app.state.purge_wait_timeout = 0.2

    from tests.conftest import GateHooks

    gh = GateHooks()
    app.state.hooks = gh
    gate = gh.block("after_first_byte")

    page_task = asyncio.create_task(
        client.get(f"/search/pages?cursor={cursor}", headers=ALICE)
    )
    await asyncio.wait_for(_wait_call(gh, "after_first_byte"), timeout=5)

    resp = await client.post("/documents/d1/purge", headers=ALICE)
    assert resp.status_code == 503  # 超时兜底
    # 字节仍在
    doc = await app.state.db.get_document("d1")
    rev = await app.state.db.get_revision(doc["current_rev_id"])
    assert rev["purged"] == 0 and rev["body"] == "secret body"

    gate.set()
    await page_task
    # 响应结束后重试即可成功
    again = await client.post("/documents/d1/purge", headers=ALICE)
    assert again.status_code == 200


async def test_gc_keeps_revision_while_response_in_progress(client, hooks, app):
    await _put(client, "d1", title="kw", body="v1")
    start = await client.post(
        "/search/sessions",
        json={"query": "kw", "tags": [], "page_size": 5},
        headers=ALICE,
    )
    held_sid = start.json()["session_id"]
    cursor = start.json()["next_cursor"]
    await _put(client, "d1", title="kw", body="v2 current")

    gate = hooks.block("after_first_byte")
    page_task = asyncio.create_task(
        client.get(f"/search/pages?cursor={cursor}", headers=ALICE)
    )
    await asyncio.wait_for(_wait_call(hooks, "after_first_byte"), timeout=5)

    # 响应进行中关闭会话：触发旧修订 GC，但 d1 的旧 rev 正被在读响应保护
    closed = await client.delete(
        f"/search/sessions/{held_sid}", headers=ALICE
    )
    assert closed.status_code == 200
    db = app.state.db
    cur = await db.conn.execute(
        "SELECT COUNT(*) AS n FROM revisions WHERE doc_id='d1'"
    )
    assert (await cur.fetchone())["n"] == 2

    gate.set()
    await page_task
    # 响应结束、租约释放后，再关闭一个无关会话触发 GC，旧修订被回收
    other = await client.post(
        "/search/sessions",
        json={"query": "kw", "tags": [], "page_size": 5},
        headers=ALICE,
    )
    await client.delete(
        f"/search/sessions/{other.json()['session_id']}", headers=ALICE
    )
    cur = await db.conn.execute(
        "SELECT rev_id, body FROM revisions WHERE doc_id='d1' ORDER BY rev_no"
    )
    rows = list(await cur.fetchall())
    assert len(rows) == 1
    assert rows[0]["body"] == "v2 current"


async def _wait_call(hooks, name: str):
    while hooks.calls.get(name, 0) == 0:
        await asyncio.sleep(0.01)
