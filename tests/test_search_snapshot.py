"""搜索快照与翻页语义：撤权补页、旧游标重送、新增权限、跨用户游标。"""
from __future__ import annotations

import pytest

from tests.conftest import asgi_request

pytestmark = pytest.mark.asyncio

ALICE = {"X-User": "alice"}
BOB = {"X-User": "bob"}


async def _put(client, doc_id: str, title: str, body: str,
              tags=None, readers=None):
    return await client.post(
        "/documents",
        json={
            "doc_id": doc_id, "title": title, "body": body,
            "tags": tags or [], "readers": readers,
        },
        headers=ALICE,
    )


async def _start(client, query="", tags=None, page_size=10, headers=None):
    return await client.post(
        "/search/sessions",
        json={"query": query, "tags": tags or [], "page_size": page_size},
        headers=headers or ALICE,
    )


async def _page(client, cursor, headers=None):
    return await client.get(
        f"/search/pages?cursor={cursor}", headers=headers or ALICE
    )


async def test_basic_ordering_score_then_docid(client):
    await _put(client, "d1", "alpha alpha", "alpha", readers=["alice"])
    await _put(client, "d2", "alpha", "alpha alpha alpha", readers=["alice"])
    await _put(client, "d3", "none", "match", readers=["alice"])
    r = await _start(client, query="alpha", page_size=10)
    page = await _page(client, r.json()["next_cursor"])
    data = page.json()
    ids = [i["doc_id"] for i in data["items"]]
    # d2 共 4 次，d1 共 3 次；d3 不命中
    assert ids == ["d2", "d1"]
    assert data["items"][0]["score"] == 4
    assert data["items"][1]["score"] == 3
    # 不返回总数
    assert "total" not in data and "count" not in data


async def test_tag_and_filter_and_case_insensitive(client):
    await _put(client, "d1", "Foo", "foo bar", tags=["a", "b"],
               readers=["alice"])
    await _put(client, "d2", "foo", "foo", tags=["a"], readers=["alice"])
    r = await _start(client, query="FOO", tags=["a", "b"], page_size=10)
    page = await _page(client, r.json()["next_cursor"])
    assert [i["doc_id"] for i in page.json()["items"]] == ["d1"]


async def test_snapshot_excludes_post_session_edits(client):
    await _put(client, "d1", "stable", "stable text", readers=["alice"])
    r = await _start(client, query="stable", page_size=10)
    cursor = r.json()["next_cursor"]

    # 会话后改标题/正文，再新增一篇命中文档
    await _put(client, "d1", "stable v2", "totally rewritten",
               readers=["alice"])
    await _put(client, "d2", "stable newcomer", "stable", readers=["alice"])

    page = await _page(client, cursor)
    items = page.json()["items"]
    assert [i["doc_id"] for i in items] == ["d1"]
    # 翻页仍读会话启动时固化的旧修订文本
    assert items[0]["title"] == "stable"
    assert items[0]["body"] == "stable text"
    next_page = await _page(client, page.json()["next_cursor"])
    assert next_page.json()["items"] == []  # 新文档不进入旧会话


async def test_revoke_then_backfill(client):
    for i in range(6):
        await _put(client, f"d{i}", f"kw {i}", "kw", readers=["alice"])
    r = await _start(client, query="kw", page_size=3)
    p1 = (await _page(client, r.json()["next_cursor"])).json()
    assert [i["doc_id"] for i in p1["items"]] == ["d0", "d1", "d2"]

    # 撤掉下一页开头两个文档的读权
    await client.post(
        "/documents/d3/readers/revoke", json={"users": ["alice"]},
        headers=ALICE,
    )
    await client.post(
        "/documents/d4/readers/revoke", json={"users": ["alice"]},
        headers=ALICE,
    )
    p2 = (await _page(client, p1["next_cursor"])).json()
    # 静默跳过 d3/d4，由后面的候选补足页长
    assert [i["doc_id"] for i in p2["items"]] == ["d5"]
    # 跳过文档没有通过条目或正文片段泄露
    returned_ids = {i["doc_id"] for i in p2["items"]}
    assert "d3" not in returned_ids and "d4" not in returned_ids
    assert all("kw 3" not in i["title"] and "kw 4" not in i["title"]
               for i in p2["items"])

    # 到尾后空页，游标仍可继续重送
    p3 = (await _page(client, p2["next_cursor"])).json()
    assert p3["items"] == []
    assert p3["next_cursor"] == p2["next_cursor"]


async def test_regrant_only_affects_unpassed_positions(client):
    # 会话启动时 bob 不可读 d0/d1；启动后授权，也不得进入候选
    await _put(client, "d0", "kw", "kw", readers=[])
    await _put(client, "d1", "kw", "kw", readers=[])
    await _put(client, "d2", "kw", "kw", readers=["alice"])
    r = await _start(client, query="kw", page_size=10)
    p1 = (await _page(client, r.json()["next_cursor"])).json()
    assert [i["doc_id"] for i in p1["items"]] == ["d2"]

    await client.post(
        "/documents/d0/readers/grant", json={"users": ["alice"]},
        headers=ALICE,
    )
    # 启动后才有权的文档，任何翻页都不出现
    p2 = (await _page(client, r.json()["next_cursor"])).json()
    assert [i["doc_id"] for i in p2["items"]] == ["d2"]
    p3 = (await _page(client, p1["next_cursor"])).json()
    assert p3["items"] == []


async def test_regrant_within_session_via_cursor_resend(client):
    # 候选在会话启动时已固化（当时可读）；中途撤权再授权，
    # 旧游标重送时未越过的位置可以再次出现，已越过的位置不回头。
    for i in range(4):
        await _put(client, f"d{i}", "kw", "kw", readers=["alice"])
    r = await _start(client, query="kw", page_size=2)
    p1 = (await _page(client, r.json()["next_cursor"])).json()
    assert [i["doc_id"] for i in p1["items"]] == ["d0", "d1"]

    await client.post(
        "/documents/d2/readers/revoke", json={"users": ["alice"]},
        headers=ALICE,
    )
    p2 = (await _page(client, p1["next_cursor"])).json()
    assert [i["doc_id"] for i in p2["items"]] == ["d3"]

    # 重新授权 d2，重送 p1 的旧游标：d2 尚未被越过，应再次出现
    await client.post(
        "/documents/d2/readers/grant", json={"users": ["alice"]},
        headers=ALICE,
    )
    p2b = (await _page(client, p1["next_cursor"])).json()
    assert [i["doc_id"] for i in p2b["items"]] == ["d2", "d3"]

    # 正常前进后，d0/d1 所在位置已经越过，不会回头
    p3 = (await _page(client, p2b["next_cursor"])).json()
    assert p3["items"] == []


async def test_cursor_cannot_cross_users(client):
    await _put(client, "d1", "kw", "kw", readers=["alice", "bob"])
    r = await _start(client, query="kw")
    cursor = r.json()["next_cursor"]

    # bob 拿 alice 的游标：一律 403，不返回任何文档信息
    resp = await _page(client, cursor, headers=BOB)
    assert resp.status_code == 403
    assert "d1" not in resp.text


async def test_tampered_cursor_rejected(client):
    await _put(client, "d1", "kw", "kw", readers=["alice"])
    r = await _start(client, query="kw")
    cursor = r.json()["next_cursor"]
    payload, mac = cursor.split(".")
    bad = payload + "." + mac.replace(mac[0], "A" if mac[0] != "A" else "B")
    resp = await _page(client, bad)
    assert resp.status_code == 403


async def test_missing_user_header(client):
    resp = await client.post(
        "/search/sessions", json={"query": "x", "tags": [], "page_size": 5}
    )
    assert resp.status_code == 401


async def test_overlapping_count_and_short_query(client):
    # 长度不足 3 的查询走全表扫描路径，且计数按重叠出现
    await _put(client, "d1", "aa", "aaaaa", readers=["alice"])
    r = await _start(client, query="aa", page_size=10)
    page = (await _page(client, r.json()["next_cursor"])).json()
    # 标题 1 次 + 正文 4 次
    assert page["items"][0]["score"] == 5


async def test_purged_doc_skipped_silently(client):
    for i in range(3):
        await _put(client, f"d{i}", "kw", f"secret-{i}", readers=["alice"])
    r = await _start(client, query="kw", page_size=10)
    p1 = (await _page(client, r.json()["next_cursor"])).json()
    assert len(p1["items"]) == 3

    resp = await client.post("/documents/d1/purge", headers=ALICE)
    assert resp.status_code == 200
    p2 = (await _page(client, r.json()["next_cursor"])).json()
    ids = [i["doc_id"] for i in p2["items"]]
    assert "d1" not in ids
    assert "secret-1" not in str(p2)


async def test_expired_session_410_and_recovery_after_clock(client, app):
    await _put(client, "d1", "kw", "kw", readers=["alice"])
    r = await _start(client, query="kw")
    cursor = r.json()["next_cursor"]
    advance = await client.post(
        "/admin/clock/advance", json={"seconds": 3601}, headers=ALICE
    )
    assert advance.status_code == 200
    resp = await _page(client, cursor)
    assert resp.status_code == 410
    # 关闭后游标不能复活
    resp2 = await _page(client, cursor)
    assert resp2.status_code == 410


async def test_explicit_close_then_cursor_dead(client):
    await _put(client, "d1", "kw", "kw", readers=["alice"])
    r = await _start(client, query="kw")
    sid = r.json()["session_id"]
    cursor = r.json()["next_cursor"]
    closed = await client.delete(f"/search/sessions/{sid}", headers=ALICE)
    assert closed.status_code == 200
    resp = await _page(client, cursor)
    assert resp.status_code == 410


async def test_close_other_users_session_forbidden(client):
    await _put(client, "d1", "kw", "kw", readers=["alice", "bob"])
    r = await _start(client, query="kw")
    sid = r.json()["session_id"]
    resp = await client.delete(f"/search/sessions/{sid}", headers=BOB)
    assert resp.status_code == 403


async def test_streaming_response_is_chunked_asgi(app):
    """直接走 ASGI：响应必须是流式（多个 body 帧），且 JSON 完整可解析。"""
    async with app.router.lifespan_context(app):
        await asgi_request(
            app, "POST", "/documents",
            headers={"x-user": "alice"},
            body=b'{"doc_id":"d1","title":"kw","body":"kw","readers":["alice"]}',
        )
        start = await asgi_request(
            app, "POST", "/search/sessions",
            headers={"x-user": "alice"},
            body=b'{"query":"kw","tags":[],"page_size":5}',
        )
        cursor = start["json"]["next_cursor"]
        # 底层调用确认分帧
        messages = []

        async def receive():
            return {"type": "http.disconnect"}

        async def send(m):
            messages.append(m)

        scope = {
            "type": "http", "asgi": {"version": "3.0"},
            "http_version": "1.1", "method": "GET", "scheme": "http",
            "path": "/search/pages", "raw_path": b"/search/pages",
            "query_string": f"cursor={cursor}".encode(),
            "headers": [(b"x-user", b"alice")],
            "client": ("t", 1), "server": ("t", 80),
        }
        await app(scope, receive, send)
        body_frames = [
            m for m in messages if m["type"] == "http.response.body" and m["body"]
        ]
        assert len(body_frames) > 1
        full = b"".join(m["body"] for m in body_frames)
        import json as _json
        parsed = _json.loads(full)
        assert parsed["items"][0]["doc_id"] == "d1"
