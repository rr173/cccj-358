"""发布包：提交、待审可见性、按篇批准、整包上线、按字段撤回、清除与重启。"""
from __future__ import annotations

import asyncio
import json

import pytest
from httpx import ASGITransport, AsyncClient

from search_service.app import create_app

pytestmark = pytest.mark.asyncio

ALICE = {"X-User": "alice"}
BOB = {"X-User": "bob"}
CAROL = {"X-User": "carol"}
DAVE = {"X-User": "dave"}
REVIEWERS = ["bob", "carol"]


def hdr(user: str) -> dict[str, str]:
    return {"X-User": user}


async def put(client, doc_id, title, body, tags=None, readers=None):
    resp = await client.post(
        "/documents",
        json={
            "doc_id": doc_id, "title": title, "body": body,
            "tags": tags or [], "readers": readers or ["alice", "bob", "carol"],
        },
        headers=ALICE,
    )
    assert resp.status_code == 200
    return resp.json()


async def current(client, doc_id="d1"):
    return (await client.get(f"/documents/{doc_id}", headers=ALICE)).json()


async def submit(client, docs, user="alice"):
    return await client.post(
        "/packages", json={"documents": docs}, headers=hdr(user)
    )


def doc_spec(doc_id, base_rev_id, reviewers=None, **fields):
    spec = {
        "doc_id": doc_id,
        "base_rev_id": base_rev_id,
        "reviewers": reviewers if reviewers is not None else REVIEWERS,
    }
    spec.update(fields)
    return spec


async def approve(client, pid, doc_id, user):
    return await client.post(
        f"/packages/{pid}/approve", json={"doc_id": doc_id}, headers=hdr(user)
    )


async def publish(client, pid, user="alice"):
    return await client.post(f"/packages/{pid}/publish", headers=hdr(user))


async def withdraw(client, pid, user="alice"):
    return await client.post(f"/packages/{pid}/withdraw", headers=hdr(user))


async def approved_pkg(client, specs, approvers=REVIEWERS):
    r = await submit(client, specs)
    assert r.status_code == 200, r.text
    pid = r.json()["package_id"]
    for doc_id in {s["doc_id"] for s in specs}:
        for user in approvers:
            resp = await approve(client, pid, doc_id, user)
            assert resp.status_code == 200, resp.text
    return pid


async def search_titles(client, query, user="alice"):
    start = await client.post(
        "/search/sessions",
        json={"query": query, "tags": [], "page_size": 50},
        headers=hdr(user),
    )
    cursor = start.json()["next_cursor"]
    out = []
    while True:
        page = await client.get(f"/search/pages?cursor={cursor}", headers=hdr(user))
        data = page.json()
        out.extend(data["items"])
        if not data["items"]:
            return out
        cursor = data["next_cursor"]


# ---------------------------------------------------------------- 提交 ----
async def test_submit_requires_read_and_current_revision(client):
    await put(client, "d1", "secret", "body", readers=["alice"])
    cur = await current(client)

    # 无读权
    r = await submit(client, [doc_spec("d1", cur["rev_id"], title="x")], user="eve")
    assert r.status_code == 403

    # 修订不是现行
    r = await submit(client, [doc_spec("d1", "not-current", title="x")])
    assert r.status_code == 409

    # 少于两位审阅人 / 审阅人含提交者
    r = await submit(client, [doc_spec("d1", cur["rev_id"], reviewers=["bob"],
                                       title="x")])
    assert r.status_code == 422
    r = await submit(client, [doc_spec("d1", cur["rev_id"],
                                       reviewers=["bob", "alice"], title="x")])
    assert r.status_code == 422

    # 未指定任何字段
    r = await submit(client, [doc_spec("d1", cur["rev_id"])])
    assert r.status_code == 422

    ok = await submit(client, [doc_spec("d1", cur["rev_id"], title="x")])
    assert ok.status_code == 200
    assert ok.json()["state"] == "submitted"
    assert ok.json()["documents"][0]["replace_fields"] == ["title"]


async def test_pending_visible_only_to_submitter_and_reviewers(client):
    await put(client, "d1", "old", "body", readers=["alice", "bob"],
              tags=["t"])
    cur = await current(client)
    # bob 是审阅人但已无读权；carol 可读且是审阅人；dave 均可读但未被指定
    await client.post("/documents/d1/readers/grant",
                      json={"users": ["carol", "dave"]}, headers=ALICE)
    await client.post("/documents/d1/readers/revoke",
                      json={"users": ["bob"]}, headers=ALICE)
    r = await submit(client, [doc_spec("d1", cur["rev_id"],
                                       reviewers=["bob", "carol"],
                                       title="PENDING-TITLE")])
    pid = r.json()["package_id"]

    # 提交者可见待审内容
    view = (await client.get(f"/packages/{pid}", headers=ALICE)).json()
    assert view["documents"][0]["pending"]["fields"]["title"] == "PENDING-TITLE"

    # 可读的指定审阅人可见
    view = (await client.get(f"/packages/{pid}", headers=CAROL)).json()
    assert view["documents"][0]["pending"]["fields"]["title"] == "PENDING-TITLE"

    # 失去读权的审阅人不可见待审内容
    assert (await client.get(f"/packages/{pid}", headers=BOB)).status_code == 403
    # 未被指定的读者不可见
    assert (await client.get(f"/packages/{pid}", headers=DAVE)).status_code == 403

    # 待审内容不进入普通读取与搜索
    assert (await current(client))["title"] == "old"
    hits = await search_titles(client, "PENDING-TITLE")
    assert hits == []


async def test_pending_is_fixed_after_submission(client):
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = (await submit(client, [doc_spec("d1", cur["rev_id"], title="fixed")])
           ).json()["package_id"]
    # 提交后普通写入改动文档，待审内容保持提交时的值
    await put(client, "d1", "old", "body")
    view = (await client.get(f"/packages/{pid}", headers=ALICE)).json()
    assert view["documents"][0]["pending"]["fields"]["title"] == "fixed"
    assert view["documents"][0]["base_rev_id"] == cur["rev_id"]


# ---------------------------------------------------------------- 批准 ----
async def test_approval_requires_read_and_designated(client):
    await put(client, "d1", "old", "body", readers=["alice", "bob", "carol",
                                                    "dave"])
    cur = await current(client)
    pid = (await submit(client, [doc_spec("d1", cur["rev_id"],
                                          reviewers=["bob", "carol"],
                                          title="x")])).json()["package_id"]

    # 未被指定者不能批准
    assert (await approve(client, pid, "d1", "dave")).status_code == 403
    # 不在该篇审阅人名单内的提交者也不能批准
    assert (await approve(client, pid, "d1", "alice")).status_code == 403
    # 未被指定为审阅人者，即使逐篇批准也不计入有效批准数
    # 审阅人失去读权后不能批准
    await client.post("/documents/d1/readers/revoke",
                      json={"users": ["bob"]}, headers=ALICE)
    assert (await approve(client, pid, "d1", "bob")).status_code == 403
    # carol 仍可批准
    assert (await approve(client, pid, "d1", "carol")).status_code == 200
    # 重复批准幂等，不增加批准人数
    again = await approve(client, pid, "d1", "carol")
    assert again.status_code == 200
    assert again.json()["distinct_approvals"] == 1


# ---------------------------------------------------------------- 上线 ----
async def test_only_submitter_publishes_and_needs_two_current_approvals(client):
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = (await submit(client, [doc_spec("d1", cur["rev_id"], title="new")])
           ).json()["package_id"]

    assert (await approve(client, pid, "d1", "bob")).status_code == 200
    # 只有一位批准：拒绝
    assert (await publish(client, pid)).status_code == 409
    # 非提交者不能上线
    assert (await approve(client, pid, "d1", "carol")).status_code == 200
    assert (await publish(client, pid, user="bob")).status_code == 403
    # 提交者在批准后又失去读权：拒绝
    await client.post("/documents/d1/readers/revoke",
                      json={"users": ["alice"]}, headers=ALICE)
    assert (await publish(client, pid)).status_code == 403
    await client.post("/documents/d1/readers/grant",
                      json={"users": ["alice"]}, headers=ALICE)
    # 批准人之一失去读权：有效批准不足两位
    await client.post("/documents/d1/readers/revoke",
                      json={"users": ["bob"]}, headers=ALICE)
    assert (await publish(client, pid)).status_code == 409
    await client.post("/documents/d1/readers/grant",
                      json={"users": ["bob"]}, headers=ALICE)
    assert (await publish(client, pid)).status_code == 200


async def test_publish_atomic_rejects_on_snapshot_mismatch(client):
    await put(client, "d1", "t1", "b1", tags=["a"])
    await put(client, "d2", "t2", "b2", tags=["b"])
    c1, c2 = await current(client, "d1"), await current(client, "d2")
    pid = await approved_pkg(client, [
        doc_spec("d1", c1["rev_id"], title="N1"),
        doc_spec("d2", c2["rev_id"], title="N2"),
    ])
    # d2 的被替换字段在提交后被普通写入改动
    await put(client, "d2", "CHANGED", "b2", tags=["b"])

    resp = await publish(client, pid)
    assert resp.status_code == 409
    # 整包拒绝：d1 也未被改动，包仍待审
    assert (await current(client, "d1"))["title"] == "t1"
    assert (await current(client, "d2"))["title"] == "CHANGED"
    state = (await client.get(f"/packages/{pid}", headers=ALICE)).json()["state"]
    assert state == "submitted"


async def test_publish_compares_tags_as_set_and_keeps_unreplaced_current(client):
    await put(client, "d1", "t1", "b1", tags=["a", "b"])
    cur = await current(client)
    pid = await approved_pkg(client, [
        doc_spec("d1", cur["rev_id"], tags=["c"], body="NEW-BODY"),
    ])
    # 普通写入改动标题（未被替换）；正文写回提交时的同值；标签以同集合
    # 的不同顺序写入（按集合比较应通过）。
    await put(client, "d1", "LATER-TITLE", "b1", tags=["b", "a"])

    resp = await publish(client, pid)
    assert resp.status_code == 200, resp.text
    after = await current(client)
    # 被替换字段：标签按集合比较通过后替换为新集合；正文替换
    assert set(after["tags"]) == {"c"}
    assert after["body"] == "NEW-BODY"
    # 未被替换的标题沿用上线当时的值
    assert after["title"] == "LATER-TITLE"


async def test_publish_visible_to_reads_and_new_search_not_old_snapshot(client):
    await put(client, "d1", "old-word", "old body")
    await put(client, "d2", "other", "other body")
    old_start = await client.post(
        "/search/sessions",
        json={"query": "old-word", "tags": [], "page_size": 10},
        headers=ALICE,
    )
    old_cursor = old_start.json()["next_cursor"]

    cur = await current(client)
    pid = await approved_pkg(client, [
        doc_spec("d1", cur["rev_id"], title="new-word"),
    ])
    assert (await publish(client, pid)).status_code == 200

    # 普通读取立即看到整包效果
    assert (await current(client))["title"] == "new-word"
    # 已经开始的搜索沿用原快照
    old_page = (await client.get(f"/search/pages?cursor={old_cursor}",
                                 headers=ALICE)).json()
    assert [i["title"] for i in old_page["items"]] == ["old-word"]
    # 新搜索看到上线后的效果
    assert [i["title"] for i in await search_titles(client, "new-word")] == [
        "new-word"
    ]
    assert await search_titles(client, "old-word") == []


# ---------------------------------------------------------------- 撤回 ----
async def test_only_submitter_withdraws_and_read_required(client):
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = await approved_pkg(client, [doc_spec("d1", cur["rev_id"],
                                                title="new")])
    assert (await publish(client, pid)).status_code == 200
    # 未上线不能撤回
    r = await submit(client, [doc_spec("d1", (await current(client))["rev_id"],
                                       title="z")])
    pid2 = r.json()["package_id"]
    assert (await withdraw(client, pid2)).status_code == 409
    # 非提交者不能撤回
    assert (await withdraw(client, pid, user="bob")).status_code == 403
    # 提交者失去读权：拒绝
    await client.post("/documents/d1/readers/revoke",
                      json={"users": ["alice"]}, headers=ALICE)
    assert (await withdraw(client, pid)).status_code == 403
    await client.post("/documents/d1/readers/grant",
                      json={"users": ["alice"]}, headers=ALICE)
    assert (await withdraw(client, pid)).status_code == 200
    assert (await current(client))["title"] == "old"


async def test_withdraw_keeps_later_write_even_if_equal(client):
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = await approved_pkg(client, [doc_spec("d1", cur["rev_id"],
                                                title="same")])
    assert (await publish(client, pid)).status_code == 200
    # 后来普通写入同一字段，值恰好相同
    await put(client, "d1", "same", "body")
    assert (await withdraw(client, pid)).status_code == 200
    # 保留后来写入的值，不回到 old
    assert (await current(client))["title"] == "same"


async def test_withdraw_per_field_and_restores_prior_valid_write(client):
    await put(client, "d1", "t-old", "b-old", tags=["x"])
    await put(client, "d1", "t-old", "b-old", tags=["x"])
    cur = await current(client)
    pid = await approved_pkg(client, [
        doc_spec("d1", cur["rev_id"], title="t-pkg"),
    ])
    assert (await publish(client, pid)).status_code == 200

    # 另一个包只替换正文（基修订为上一包上线后的现行修订）
    cur2 = await current(client)
    pid2 = await approved_pkg(client, [
        doc_spec("d1", cur2["rev_id"], body="b-pkg"),
    ])
    assert (await publish(client, pid2)).status_code == 200

    # 撤回首包：只回退标题，正文仍保留第二个包的值
    assert (await withdraw(client, pid)).status_code == 200
    after = await current(client)
    assert after["title"] == "t-old"
    assert after["body"] == "b-pkg"
    assert set(after["tags"]) == {"x"}

    # 撤回第二个包：正文回到它写入前的有效值
    assert (await withdraw(client, pid2)).status_code == 200
    after = await current(client)
    assert after["body"] == "b-old"
    assert after["title"] == "t-old"

    # 包不会重新生效：再次上线被拒绝
    assert (await publish(client, pid)).status_code == 409
    # 再次撤回幂等，不产生新修订
    rev_before = (await current(client))["rev_id"]
    assert (await withdraw(client, pid2)).status_code == 200
    assert (await current(client))["rev_id"] == rev_before


async def test_later_normal_write_covers_field_even_if_same_value(client):
    # 普通写入每次提供三个字段的现值，因此上线后的一次普通写入（即使
    # 值恰好相同）也是该字段的"后来写入"，撤回时保留它。
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = await approved_pkg(client, [doc_spec("d1", cur["rev_id"],
                                                title="new")])
    assert (await publish(client, pid)).status_code == 200
    await put(client, "d1", "new", "body")
    assert (await withdraw(client, pid)).status_code == 200
    assert (await current(client))["title"] == "new"


async def test_withdraw_reflected_in_new_search(client):
    await put(client, "d1", "before-word", "body")
    cur = await current(client)
    pid = await approved_pkg(client, [doc_spec("d1", cur["rev_id"],
                                                title="after-word")])
    assert (await publish(client, pid)).status_code == 200
    assert [i["title"] for i in await search_titles(client, "after-word")] == [
        "after-word"
    ]
    assert (await withdraw(client, pid)).status_code == 200
    assert await search_titles(client, "after-word") == []
    assert [i["title"] for i in await search_titles(client, "before-word")] == [
        "before-word"
    ]


async def test_publish_and_withdraw_are_idempotent_no_extra_revisions(client, app):
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = await approved_pkg(client, [doc_spec("d1", cur["rev_id"],
                                                title="new")])

    results = await asyncio.gather(*[publish(client, pid) for _ in range(5)])
    assert all(r.status_code == 200 for r in results)
    rev_after_publish = (await current(client))["rev_id"]

    results = await asyncio.gather(*[withdraw(client, pid) for _ in range(5)])
    assert all(r.status_code == 200 for r in results)
    rev_after_withdraw = (await current(client))["rev_id"]

    cur = await app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM revisions WHERE doc_id='d1'"
    )
    # 初始 + 上线 1 + 撤回 1，重送不新增
    assert (await cur.fetchone())["n"] == 3
    assert (await current(client))["title"] == "old"
    assert (await current(client))["rev_id"] == rev_after_withdraw
    assert rev_after_publish != rev_after_withdraw


# ---------------------------------------------------------------- 清除 ----
async def test_purged_doc_blocks_first_publish_and_withdraw(client, app):
    # 待审包：清除后不能首次上线，且接口与存储不再可读待审值
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = await approved_pkg(client, [doc_spec("d1", cur["rev_id"],
                                                title="PENDING-SECRET")])
    assert (await client.post("/documents/d1/purge", headers=ALICE)).status_code == 200

    assert (await publish(client, pid)).status_code == 409
    view = await client.get(f"/packages/{pid}", headers=ALICE)
    assert "PENDING-SECRET" not in view.text
    # 存储中不再保留待审值
    row = (await app.state.db.get_package_docs(pid))[0]
    assert row["new_title"] is None and row["snap_title"] is None

    # 已上线包：清除后不能撤回
    await put(client, "d2", "old2", "body2")
    cur2 = await current(client, "d2")
    pid2 = await approved_pkg(client, [doc_spec("d2", cur2["rev_id"],
                                                 title="PUBLISHED-SECRET")])
    assert (await publish(client, pid2)).status_code == 200
    assert (await client.post("/documents/d2/purge", headers=ALICE)).status_code == 200
    assert (await withdraw(client, pid2)).status_code == 409
    # 用于撤回的旧内容也已抹除
    events = await app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM field_events WHERE doc_id='d2' "
        "AND value IS NOT NULL"
    )
    assert (await events.fetchone())["n"] == 0


# ---------------------------------------------------------------- 重启 ----
async def _new_client(db_path):
    app = create_app(db_path=db_path)
    client = AsyncClient(transport=ASGITransport(app=app), base_url="http://t")
    await client.__aenter__()
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    return client, app, lifespan


async def _close(client, lifespan):
    await lifespan.__aexit__(None, None, None)
    await client.__aexit__(None, None, None)


async def test_review_and_withdraw_survive_restart(tmp_path):
    db_path = str(tmp_path / "packages.db")
    client, app, lifespan = await _new_client(db_path)
    try:
        await put(client, "d1", "old", "body")
        cur = await current(client)
        pid = (await submit(client, [doc_spec("d1", cur["rev_id"],
                                              title="new")])).json()[
            "package_id"]
        assert (await approve(client, pid, "d1", "bob")).status_code == 200
    finally:
        await _close(client, lifespan)

    client, app, lifespan = await _new_client(db_path)
    try:
        # 重启后待审内容仍可审阅
        view = (await client.get(f"/packages/{pid}", headers=CAROL)).json()
        assert view["state"] == "submitted"
        assert view["documents"][0]["pending"]["fields"]["title"] == "new"
        assert (await approve(client, pid, "d1", "carol")).status_code == 200
        assert (await publish(client, pid)).status_code == 200
        assert (await current(client))["title"] == "new"
    finally:
        await _close(client, lifespan)

    client, app, lifespan = await _new_client(db_path)
    try:
        # 重启后仍可撤回已上线的包
        assert (await withdraw(client, pid)).status_code == 200
        assert (await current(client))["title"] == "old"
    finally:
        await _close(client, lifespan)


async def test_normal_document_writes_still_work(client):
    await put(client, "d1", "t", "b", tags=["x"])
    await put(client, "d1", "t2", "b2", tags=["y"])
    after = await current(client)
    assert (after["title"], after["body"], after["tags"]) == ("t2", "b2", ["y"])


# ------------------------------------------------------- 并发 / 交错 ----
async def test_concurrent_publish_requests_are_serialized(client, app):
    """并发重送上线：只有一个真正落库，所有请求返回一致结果。"""
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = await approved_pkg(client, [doc_spec("d1", cur["rev_id"],
                                                title="new")])

    results = await asyncio.gather(*[publish(client, pid) for _ in range(8)])
    assert all(r.status_code == 200 for r in results)
    assert (await current(client))["title"] == "new"
    cur = await app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM revisions WHERE doc_id='d1'"
    )
    assert (await cur.fetchone())["n"] == 2  # 初始 + 一次上线


async def test_concurrent_publish_and_withdraw_consistent(client, app):
    """上线与撤回并发：结果必须能按某个串行顺序解释。"""
    await put(client, "d1", "old", "body")
    cur = await current(client)
    pid = await approved_pkg(client, [doc_spec("d1", cur["rev_id"],
                                                title="new")])
    await publish(client, pid)

    results = await asyncio.gather(
        *[publish(client, pid) for _ in range(4)],
        *[withdraw(client, pid) for _ in range(4)],
    )
    # 已上线后 publish 幂等返回 200；withdraw 只真正生效一次，其余幂等。
    assert all(r.status_code == 200 for r in results)
    # 终态是 withdrawn，文档为 old
    assert (await current(client))["title"] == "old"
    summary = (await client.get(f"/packages/{pid}", headers=ALICE)).json()
    assert summary["state"] == "withdrawn"
    # 修订数：初始 + 上线 + 撤回 = 3
    cur = await app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM revisions WHERE doc_id='d1'"
    )
    assert (await cur.fetchone())["n"] == 3


async def test_withdraw_without_later_write_restores_original(client):
    await put(client, "d1", "orig-title", "orig-body", tags=["t1"])
    cur = await current(client)
    pid = await approved_pkg(client, [
        doc_spec("d1", cur["rev_id"], title="pkg-title", tags=["t2"]),
    ])
    assert (await publish(client, pid)).status_code == 200
    assert (await withdraw(client, pid)).status_code == 200
    after = await current(client)
    assert after["title"] == "orig-title"
    assert set(after["tags"]) == {"t1"}
    assert after["body"] == "orig-body"


async def test_approvals_by_undesignated_users_do_not_count(client):
    await put(client, "d1", "old", "body", readers=["alice", "bob", "carol",
                                                    "dave"])
    cur = await current(client)
    pid = (await submit(client, [doc_spec("d1", cur["rev_id"],
                                          reviewers=["bob", "carol"],
                                          title="x")])).json()["package_id"]
    assert (await approve(client, pid, "d1", "dave")).status_code == 403
    assert (await approve(client, pid, "d1", "alice")).status_code == 403
    assert (await approve(client, pid, "d1", "bob")).status_code == 200
    # 仅一位有效批准 + 两位无效批准：仍需第二位有效审阅人
    assert (await publish(client, pid)).status_code == 409
    assert (await approve(client, pid, "d1", "carol")).status_code == 200
    assert (await publish(client, pid)).status_code == 200


async def test_one_high_level_package_can_span_multiple_docs(client, app):
    """一个包同时改动多篇互相引用的手册；上线与撤回都是整包原子。"""
    for i in range(3):
        await put(client, f"d{i}", f"title-{i}", f"body-{i}", tags=["manual"])
    specs = []
    for i in range(3):
        cur = await current(client, f"d{i}")
        specs.append(doc_spec(f"d{i}", cur["rev_id"], title=f"new-{i}"))
    pid = await approved_pkg(client, specs)

    assert (await publish(client, pid)).status_code == 200
    for i in range(3):
        after = await current(client, f"d{i}")
        assert after["title"] == f"new-{i}"
        assert after["body"] == f"body-{i}"
        assert after["tags"] == ["manual"]

    # 撤回：三篇一起恢复
    assert (await withdraw(client, pid)).status_code == 200
    for i in range(3):
        after = await current(client, f"d{i}")
        assert after["title"] == f"title-{i}"


async def test_publish_rejected_atomically_when_one_doc_revoked_read(client):
    await put(client, "d1", "t1", "b1")
    await put(client, "d2", "t2", "b2")
    c1, c2 = await current(client, "d1"), await current(client, "d2")
    pid = await approved_pkg(client, [
        doc_spec("d1", c1["rev_id"], title="N1"),
        doc_spec("d2", c2["rev_id"], title="N2"),
    ])
    # d2 的提交者读权被撤回：整包拒绝，d1 也不上线
    await client.post("/documents/d2/readers/revoke",
                      json={"users": ["alice"]}, headers=ALICE)
    assert (await publish(client, pid)).status_code == 403
    assert (await current(client, "d1"))["title"] == "t1"
    # d2 对 alice 不可读，重新授权后确认仍是原值（未被上线）
    await client.post("/documents/d2/readers/grant",
                      json={"users": ["alice"]}, headers=ALICE)
    assert (await current(client, "d2"))["title"] == "t2"
