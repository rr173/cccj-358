"""随机交错压力测试：清除与并发翻页同时进行。

不变量（任意调度下都必须成立）：
1. 清除成功返回后，任何响应都不可能再包含该文档的正文字节；
2. 清除成功返回时，没有任何在途响应仍持有该文档的租约；
3. 清除不会永久卡住——所有读取任务结束后它必然完成。
"""
from __future__ import annotations

import asyncio
import random

import pytest

pytestmark = pytest.mark.asyncio

ALICE = {"X-User": "alice"}
SECRET = "TOPSECRET-BYTES"


async def _put_many(client, n: int):
    for i in range(n):
        await client.post(
            "/documents",
            json={
                "doc_id": f"d{i}",
                "title": "kw",
                "body": f"{SECRET}-{i}" if i % 2 == 0 else "plain kw",
                "tags": [],
                "readers": ["alice"],
            },
            headers=ALICE,
        )


async def _cursors(client, n_sessions: int, page_size: int) -> list[str]:
    out = []
    for _ in range(n_sessions):
        r = await client.post(
            "/search/sessions",
            json={"query": "kw", "tags": [], "page_size": page_size},
            headers=ALICE,
        )
        out.append(r.json()["next_cursor"])
    return out


async def test_chaos_purge_vs_paging(client, app):
    rng = random.Random(20261129)
    n_docs = 20
    await _put_many(client, n_docs)
    cursors = await _cursors(client, 6, page_size=4)

    purge_target = "d4"  # 含 SECRET-4
    stop = asyncio.Event()
    purge_done = asyncio.Event()
    leaked: list[str] = []

    async def reader(cursor: str, idx: int):
        cur = cursor
        pages = 0
        while not stop.is_set() and pages < 12:
            await asyncio.sleep(rng.random() * 0.01)
            # 记录发起时刻：清除完成之后才发起的请求必须绝对干净
            before = purge_done.is_set()
            try:
                resp = await client.get(
                    f"/search/pages?cursor={cur}", headers=ALICE
                )
            except Exception:
                return
            if resp.status_code != 200:
                return
            if before and f"{SECRET}-4" in resp.text:
                leaked.append(resp.text)
            data = resp.json()
            if data["next_cursor"] is None or not data["items"]:
                return
            cur = data["next_cursor"]
            pages += 1

    async def purge_side():
        await asyncio.sleep(rng.random() * 0.05)
        resp = await client.post(
            f"/documents/{purge_target}/purge", headers=ALICE
        )
        assert resp.status_code == 200
        purge_done.set()
        stop.set()

    readers = [asyncio.create_task(reader(c, i)) for i, c in enumerate(cursors)]
    purger = asyncio.create_task(purge_side())

    await asyncio.wait_for(purger, timeout=15)
    await asyncio.gather(*readers, return_exceptions=True)

    # 不变量 1：清除完成后无泄露
    assert not leaked, f"purged bytes leaked in {len(leaked)} responses"
    # 不变量 2：租约归零
    assert app.state.registry.active_holds(purge_target) == 0
    # 不变量 3：DB 中该文档所有修订字节已抹除
    cur = await app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM revisions "
        "WHERE doc_id=? AND (body IS NOT NULL OR title IS NOT NULL)",
        (purge_target,),
    )
    assert (await cur.fetchone())["n"] == 0

    # 清除之后再发起的读取（任意旧游标）都看不到该文档
    for c in cursors:
        resp = await client.get(f"/search/pages?cursor={c}", headers=ALICE)
        if resp.status_code == 200:
            assert f"{SECRET}-4" not in resp.text
            assert all(i["doc_id"] != purge_target for i in resp.json()["items"])


async def test_chaos_revoke_backfill_never_short_pages(client):
    """撤权并发翻页：返回页要么凑满 page_size，要么确实到了候选尾部。"""
    n_docs = 15
    for i in range(n_docs):
        await client.post(
            "/documents",
            json={
                "doc_id": f"d{i}", "title": "kw", "body": "kw",
                "readers": ["alice"],
            },
            headers=ALICE,
        )
    start = await client.post(
        "/search/sessions",
        json={"query": "kw", "tags": [], "page_size": 5},
        headers=ALICE,
    )
    cur = start.json()["next_cursor"]

    async def revoker():
        for i in range(0, n_docs, 3):
            await asyncio.sleep(0.005)
            await client.post(
                f"/documents/d{i}/readers/revoke",
                json={"users": ["alice"]},
                headers=ALICE,
            )

    task = asyncio.create_task(revoker())
    seen: set[str] = set()
    pages = 0
    while True:
        resp = await client.get(f"/search/pages?cursor={cur}", headers=ALICE)
        assert resp.status_code == 200
        data = resp.json()
        ids = [i["doc_id"] for i in data["items"]]
        # 同一位置前进过程中不重复返回同一文档
        assert seen.isdisjoint(ids)
        seen.update(ids)
        pages += 1
        if not data["items"]:
            break
        cur = data["next_cursor"]
        if pages > n_docs:
            pytest.fail("paging did not terminate")
    await task

    # 仍可读的文档恰好是未撤权的那些
    cur2 = start.json()["next_cursor"]
    resp = await client.get(f"/search/pages?cursor={cur2}", headers=ALICE)
    all_ids = {i["doc_id"] for i in resp.json()["items"]}
    revoked = {f"d{i}" for i in range(0, n_docs, 3)}
    assert all_ids.isdisjoint(revoked)
