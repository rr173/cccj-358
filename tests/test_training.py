"""培训签收与资格核发：课程、签收失效、领证、受限资料访问、并发与重启。"""
from __future__ import annotations

import asyncio
from types import SimpleNamespace

import pytest
from httpx import ASGITransport, AsyncClient

from search_service.app import create_app

pytestmark = pytest.mark.asyncio

ADMIN = "admin"


def hdr(user: str) -> dict[str, str]:
    return {"X-User": user}


@pytest.fixture
async def env(tmp_path):
    app = create_app(db_path=str(tmp_path / "training.db"),
                     training_admin=ADMIN)
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        yield SimpleNamespace(client=client, app=app)
    await lifespan.__aexit__(None, None, None)


# ---------------------------------------------------------------- 助手 ----
async def put(env, doc_id, title="", body="", tags=None, readers=("alice",
                                                                  "bob")):
    r = await env.client.post(
        "/documents",
        json={"doc_id": doc_id, "title": title, "body": body,
              "tags": tags or [], "readers": list(readers)},
        headers=hdr(ADMIN),
    )
    assert r.status_code == 200, r.text
    return r.json()


async def get_doc(env, doc_id, user="alice"):
    return await env.client.get(f"/documents/{doc_id}", headers=hdr(user))


async def open_course(env, students, manuals, restricted, user=ADMIN):
    return await env.client.post(
        "/admin/training/courses",
        json={"students": students, "manuals": manuals,
              "restricted_doc_id": restricted},
        headers=hdr(user),
    )


async def ack(env, course_id, doc_id, rev_id, user="alice"):
    return await env.client.post(
        f"/training/courses/{course_id}/acknowledgements",
        json={"doc_id": doc_id, "rev_id": rev_id},
        headers=hdr(user),
    )


async def claim(env, course_id, user="alice"):
    return await env.client.post(
        f"/training/courses/{course_id}/qualification", headers=hdr(user)
    )


async def progress(env, course_id, user="alice"):
    return await env.client.get(
        f"/training/courses/{course_id}/progress", headers=hdr(user)
    )


async def rev_of(env, doc_id, user="alice"):
    r = await get_doc(env, doc_id, user)
    assert r.status_code == 200, r.text
    return r.json()["rev_id"]


async def search(env, query, user="alice"):
    start = await env.client.post(
        "/search/sessions",
        json={"query": query, "tags": [], "page_size": 50},
        headers=hdr(user),
    )
    cur = start.json()["next_cursor"]
    out = []
    while True:
        page = await env.client.get(
            f"/search/pages?cursor={cur}", headers=hdr(user)
        )
        data = page.json()
        out.extend(data["items"])
        if not data["items"]:
            return out
        cur = data["next_cursor"]


async def basic_course(env, manuals=("m1",), restricted="restricted",
                       students=("alice", "bob")):
    """建好手册/受限资料并开课；返回 (course_id, {doc: rev_id})。"""
    readers = set(students) | {ADMIN}
    revs = {}
    for doc_id in manuals:
        await put(env, doc_id, f"manual-{doc_id}", f"body-{doc_id}",
                  readers=readers)
        revs[doc_id] = await rev_of(env, doc_id)
    await put(env, restricted, "restricted title", "restricted body",
              readers=readers)
    r = await open_course(env, list(students), list(manuals), restricted)
    assert r.status_code == 200, r.text
    return r.json()["course_id"], revs


# ---------------------------------------------------------------- 管理员 ----
async def test_only_configured_admin_opens_courses(env):
    await put(env, "m1", "m", "b", readers=["alice"])
    await put(env, "r1", "r", "b", readers=["alice"])
    r = await open_course(env, ["alice"], ["m1"], "r1", user="alice")
    assert r.status_code == 403
    r = await open_course(env, ["alice"], ["m1"], "r1", user="admin2")
    assert r.status_code == 403
    r = await open_course(env, ["alice"], ["m1"], "r1")
    assert r.status_code == 200


async def test_unconfigured_admin_rejects_everyone(tmp_path):
    app = create_app(db_path=str(tmp_path / "noadmin.db"))
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    try:
        async with AsyncClient(
            transport=ASGITransport(app=app), base_url="http://t"
        ) as client:
            e = SimpleNamespace(client=client, app=app)
            await put(e, "m1", "m", "b", readers=["admin"])
            await put(e, "r1", "r", "b", readers=["admin"])
            r = await open_course(e, ["admin"], ["m1"], "r1", user="admin")
            assert r.status_code == 403
    finally:
        await lifespan.__aexit__(None, None, None)


async def test_course_validation(env):
    await put(env, "m1", "m", "b", readers=["alice"])
    await put(env, "m2", "m", "b", readers=["alice"])
    await put(env, "r1", "r", "b", readers=["alice"])

    # 不存在的文档
    assert (await open_course(env, ["alice"], ["nope"], "r1")).status_code == 404
    assert (await open_course(env, ["alice"], ["m1"], "nope")).status_code == 404
    # 空名单 / 空手册 / 重复手册 / 同篇兼任两角色
    assert (await open_course(env, [], ["m1"], "r1")).status_code == 422
    assert (await open_course(env, ["alice"], [], "r1")).status_code == 422
    assert (await open_course(env, ["alice"], ["m1", "m1"], "r1")
            ).status_code == 422
    assert (await open_course(env, ["alice"], ["m1"], "m1")).status_code == 422

    # 跨课程：一门课的手册不能是另一门课的受限资料，反之亦然
    assert (await open_course(env, ["alice"], ["m1"], "r1")).status_code == 200
    assert (await open_course(env, ["alice"], ["r1"], "m2")).status_code == 422
    assert (await open_course(env, ["alice"], ["m2"], "m1")).status_code == 422

    # 已清除文档不能成为课程手册或受限资料
    await put(env, "dead", "d", "b", readers=["alice"])
    assert (await env.client.post("/documents/dead/purge",
                                  headers=hdr(ADMIN))).status_code == 200
    assert (await open_course(env, ["alice"], ["dead"], "r1")
            ).status_code == 409
    assert (await open_course(env, ["alice"], ["m2"], "dead")
            ).status_code == 409


# ---------------------------------------------------------------- 签收 ----
async def test_only_enrolled_students_can_sign_and_claim(env):
    cid, revs = await basic_course(env)
    assert (await ack(env, cid, "m1", revs["m1"], user="eve")).status_code == 403
    assert (await claim(env, cid, user="eve")).status_code == 403
    assert (await progress(env, cid, user="eve")).status_code == 403
    assert (await env.client.get(f"/training/courses/{cid}",
                                 headers=hdr("eve"))).status_code == 403
    assert (await ack(env, cid, "m1", revs["m1"])).status_code == 200
    assert (await claim(env, cid)).status_code == 200


async def test_acknowledge_requires_current_readable_manual_revision(env):
    cid, revs = await basic_course(env)
    # 不在手册列表
    await put(env, "other", "o", "b", readers=["alice"])
    assert (await ack(env, cid, "other", await rev_of(env, "other"))
            ).status_code == 422
    # 非现行修订
    await put(env, "m1", "manual-m1", "changed", readers=["alice", "bob"])
    old = revs["m1"]
    assert (await ack(env, cid, "m1", old)).status_code == 409
    # 无读权
    cur = await rev_of(env, "m1")
    await env.client.post("/documents/m1/readers/revoke",
                          json={"users": ["alice"]}, headers=hdr(ADMIN))
    assert (await ack(env, cid, "m1", cur)).status_code == 403
    # 未知课程 / 文档（非本课程手册的文档不暴露存在性）
    assert (await ack(env, "nope", "m1", cur)).status_code == 404
    assert (await ack(env, cid, "nope", cur)).status_code == 422


async def test_repeat_acknowledgement_is_idempotent(env):
    cid, revs = await basic_course(env)
    first = await ack(env, cid, "m1", revs["m1"])
    assert first.status_code == 200
    again = await ack(env, cid, "m1", revs["m1"])
    assert again.status_code == 200
    assert again.json()["ack_id"] == first.json()["ack_id"]
    assert again.json()["repeated"] is True
    assert first.json()["repeated"] is False
    # 重复签收不改变有效签收与资格
    q1 = await claim(env, cid)
    assert q1.status_code == 200
    await ack(env, cid, "m1", revs["m1"])
    q2 = await claim(env, cid)
    assert q2.json()["qual_id"] == q1.json()["qual_id"]
    rows = await env.app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM training_acknowledgements "
        "WHERE course_id=? AND invalidated=0", (cid,)
    )
    assert (await rows.fetchone())["n"] == 1


async def test_progress_tracks_signatures_per_manual(env):
    cid, revs = await basic_course(env, manuals=("m1", "m2"))
    p = (await progress(env, cid)).json()
    assert p["restricted_doc_id"] == "restricted"
    assert [m["doc_id"] for m in p["manuals"]] == ["m1", "m2"]
    assert not p["all_acknowledged"] and p["qualification"] is None
    await ack(env, cid, "m1", revs["m1"])
    p = (await progress(env, cid)).json()
    assert p["manuals"][0]["acknowledged"] is True
    assert p["manuals"][1]["acknowledged"] is False
    assert not p["all_acknowledged"]
    # 只有部分签收不能领证
    assert (await claim(env, cid)).status_code == 409
    await ack(env, cid, "m2", revs["m2"])
    p = (await progress(env, cid)).json()
    assert p["all_acknowledged"] is True
    # 进度接口只返回标识，不返回任何正文
    assert "manual-m1" not in p.__repr__() and "body-m1" not in p.__repr__()


async def test_ack_response_contains_no_document_content(env):
    cid, revs = await basic_course(env, restricted="restricted")
    r = await ack(env, cid, "m1", revs["m1"])
    text = r.text
    assert "manual-m1" not in text and "body-m1" not in text
    assert r.json().keys() == {
        "ack_id", "course_id", "doc_id", "rev_id", "signed_at", "repeated",
    }


# ---------------------------------------------------------------- 领证 ----
async def test_claim_requires_all_manuals_and_reuses_valid_id(env):
    cid, revs = await basic_course(env, manuals=("m1", "m2"))
    await ack(env, cid, "m1", revs["m1"])
    assert (await claim(env, cid)).status_code == 409
    await ack(env, cid, "m2", revs["m2"])
    first = await claim(env, cid)
    assert first.status_code == 200
    assert first.json()["reissued"] is False
    again = await claim(env, cid)
    assert again.status_code == 200
    assert again.json()["qual_id"] == first.json()["qual_id"]
    assert again.json()["reissued"] is True
    rows = await env.app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM training_qualifications WHERE course_id=?",
        (cid,),
    )
    assert (await rows.fetchone())["n"] == 1


async def test_qualification_invalidated_by_manual_revision_change(env):
    cid, revs = await basic_course(env)
    await ack(env, cid, "m1", revs["m1"])
    old = (await claim(env, cid)).json()["qual_id"]

    # 普通写入换版：签收永久失效，资格随之永久失效
    await put(env, "m1", "manual-m1", "v2", readers=["alice", "bob"])
    p = (await progress(env, cid)).json()
    assert p["all_acknowledged"] is False and p["qualification"] is None
    assert (await claim(env, cid)).status_code == 409
    assert not await env.app.state.db.qualification_is_valid(old)

    # 补签：必须是新现行修订；领取到的是新编号
    new_rev = await rev_of(env, "m1")
    assert new_rev != revs["m1"]
    await ack(env, cid, "m1", new_rev)
    fresh = await claim(env, cid)
    assert fresh.status_code == 200
    assert fresh.json()["qual_id"] != old
    assert await env.app.state.db.qualification_is_valid(fresh.json()["qual_id"])


async def test_same_content_new_revision_still_requires_resigning(env):
    cid, revs = await basic_course(env)
    await ack(env, cid, "m1", revs["m1"])
    q = (await claim(env, cid)).json()["qual_id"]
    # 内容完全相同，但产生了新修订
    await put(env, "m1", "manual-m1", "body-m1", readers=["alice", "bob"])
    assert (await claim(env, cid)).status_code == 409
    assert not await env.app.state.db.qualification_is_valid(q)
    await ack(env, cid, "m1", await rev_of(env, "m1"))
    assert (await claim(env, cid)).json()["qual_id"] != q


async def test_losing_read_permanently_invalidates_signature_and_qualification(env):
    cid, revs = await basic_course(env)
    await ack(env, cid, "m1", revs["m1"])
    q = (await claim(env, cid)).json()["qual_id"]

    await env.client.post("/documents/m1/readers/revoke",
                          json={"users": ["alice"]}, headers=hdr(ADMIN))
    p = (await progress(env, cid)).json()
    assert p["all_acknowledged"] is False
    assert (await claim(env, cid)).status_code == 409
    assert not await env.app.state.db.qualification_is_valid(q)

    # 恢复读权不会复活旧签收：必须重新签收，且资格必须重新领取
    await env.client.post("/documents/m1/readers/grant",
                          json={"users": ["alice"]}, headers=hdr(ADMIN))
    assert (await claim(env, cid)).status_code == 409
    await ack(env, cid, "m1", revs["m1"])
    q2 = await claim(env, cid)
    assert q2.status_code == 200
    assert q2.json()["qual_id"] != q
    # 旧编号永久无效
    assert not await env.app.state.db.qualification_is_valid(q)


async def test_whole_reader_set_replacement_invalidates_signature(env):
    cid, revs = await basic_course(env, students=("alice", "bob", "carol"))
    await ack(env, cid, "m1", revs["m1"])
    # 普通写入整组替换读权，把 alice 移出集合
    await put(env, "m1", "manual-m1", "body-m1",
              readers=["bob", "carol"])
    p = (await progress(env, cid)).json()
    assert p["all_acknowledged"] is False
    await env.client.post("/documents/m1/readers/grant",
                          json={"users": ["alice"]}, headers=hdr(ADMIN))
    assert (await claim(env, cid)).status_code == 409


async def test_unaffected_signatures_remain_valid(env):
    cid, revs = await basic_course(env, manuals=("m1", "m2"))
    await ack(env, cid, "m1", revs["m1"])
    await ack(env, cid, "m2", revs["m2"])
    # 只换 m1 的版本
    await put(env, "m1", "manual-m1", "v2", readers=["alice", "bob"])
    p = (await progress(env, cid)).json()
    state = {m["doc_id"]: m["acknowledged"] for m in p["manuals"]}
    assert state == {"m1": False, "m2": True}
    # 补签 m1 即可；m2 的签收没有被重复签收改变
    await ack(env, cid, "m1", await rev_of(env, "m1"))
    assert (await claim(env, cid)).status_code == 200


async def test_purge_invalidates_signatures_and_qualification(env):
    cid, revs = await basic_course(env)
    await ack(env, cid, "m1", revs["m1"])
    q = (await claim(env, cid)).json()["qual_id"]
    assert (await env.client.post("/documents/m1/purge",
                                  headers=hdr(ADMIN))).status_code == 200

    p = (await progress(env, cid)).json()
    assert p["all_acknowledged"] is False
    assert (await claim(env, cid)).status_code == 409
    assert not await env.app.state.db.qualification_is_valid(q)
    # 已清除的手册无法补签
    assert (await ack(env, cid, "m1", revs["m1"])).status_code == 409
    # 受限资料失去资格后也不可读（普通读权仍在）
    assert (await get_doc(env, "restricted")).status_code == 404


# ------------------------------------------------------------ 受限资料 ----
async def test_restricted_material_needs_both_read_and_qualification(env):
    cid, revs = await basic_course(env)
    # 普通读权但无资格：不可读
    assert (await get_doc(env, "restricted")).status_code == 404
    # 有资格但无普通读权：仍不可读（资格不代替普通授权）
    await ack(env, cid, "m1", revs["m1"])
    assert (await claim(env, cid)).status_code == 200
    await env.client.post("/documents/restricted/readers/revoke",
                          json={"users": ["alice"]}, headers=hdr(ADMIN))
    assert (await get_doc(env, "restricted")).status_code == 404
    await env.client.post("/documents/restricted/readers/grant",
                          json={"users": ["alice"]}, headers=hdr(ADMIN))
    r = await get_doc(env, "restricted")
    assert r.status_code == 200
    assert r.json()["body"] == "restricted body"


async def test_any_matching_course_qualification_unlocks_shared_material(env):
    # 两门课程共用同一份受限资料
    await put(env, "m1", "m1", "b", readers=["alice"])
    await put(env, "m2", "m2", "b", readers=["alice"])
    await put(env, "shared", "s", "b", readers=["alice"])
    c1 = (await open_course(env, ["alice"], ["m1"], "shared")).json()["course_id"]
    c2 = (await open_course(env, ["alice"], ["m2"], "shared")).json()["course_id"]
    await ack(env, c1, "m1", await rev_of(env, "m1"))
    assert (await claim(env, c1)).status_code == 200
    assert (await get_doc(env, "shared")).status_code == 200
    # 仅课程 1 的资格即可解锁；课程 2 尚未签收也不影响
    assert (await progress(env, c2)).json()["all_acknowledged"] is False
    # 两份课程资格失效后，资料重新不可读
    await put(env, "m1", "m1", "v2", readers=["alice"])
    assert (await get_doc(env, "shared")).status_code == 404


async def test_restricted_material_excluded_from_search_without_qualification(env):
    cid, revs = await basic_course(env)
    # 普通读权在，但没资格
    assert await search(env, "restricted") == []
    await ack(env, cid, "m1", revs["m1"])
    assert (await claim(env, cid)).status_code == 200
    hits = await search(env, "restricted")
    assert [h["doc_id"] for h in hits] == ["restricted"]
    # 资格失效后，新搜索不再收录
    await put(env, "m1", "manual-m1", "v2", readers=["alice", "bob"])
    assert await search(env, "restricted") == []


async def test_started_search_rechecks_qualification_when_paging(env):
    cid, revs = await basic_course(env)
    await ack(env, cid, "m1", revs["m1"])
    await claim(env, cid)
    start = await env.client.post(
        "/search/sessions",
        json={"query": "restricted", "tags": [], "page_size": 10},
        headers=hdr("alice"),
    )
    cursor = start.json()["next_cursor"]
    # 会话开始后资格失效（换版一本手册），翻页时必须静默跳过
    await put(env, "m1", "manual-m1", "v2", readers=["alice", "bob"])
    page = await env.client.get(f"/search/pages?cursor={cursor}",
                                headers=hdr("alice"))
    assert page.status_code == 200
    assert page.json()["items"] == []
    assert "restricted body" not in page.text


async def test_package_operations_on_restricted_require_qualification(env):
    cid, revs = await basic_course(env)
    await put(env, "m2", "m2", "b", readers=["alice", "bob", "carol"])
    spec = [{
        "doc_id": "restricted", "base_rev_id": "any",
        "reviewers": ["bob", "carol"], "title": "new restricted",
    }]
    # 提交者只有普通读权：无资格不能提交（不会走到修订比较）
    r = await env.client.post("/packages", json={"documents": spec},
                              headers=hdr("alice"))
    assert r.status_code == 403
    await ack(env, cid, "m1", revs["m1"])
    await claim(env, cid)
    spec[0]["base_rev_id"] = await rev_of(env, "restricted")
    r = await env.client.post("/packages", json={"documents": spec},
                              headers=hdr("alice"))
    assert r.status_code == 200
    pid = r.json()["package_id"]
    # 审阅人无资格也看不到待审内容/不能批准
    assert (await env.client.get(f"/packages/{pid}",
                                 headers=hdr("bob"))).status_code == 403
    assert (await env.client.post(
        f"/packages/{pid}/approve", json={"doc_id": "restricted"},
        headers=hdr("bob"))).status_code == 403
    # 审阅人完成同一课程的培训后可以审阅
    for uid in ("bob",):
        await ack(env, cid, "m1", revs["m1"], user=uid)
        assert (await claim(env, cid, user=uid)).status_code == 200
    assert (await env.client.get(f"/packages/{pid}",
                                 headers=hdr("bob"))).status_code == 200


# ------------------------------------------------------------ 换版来源 ----
async def test_package_publish_and_withdraw_revision_changes_invalidate(env):
    cid, revs = await basic_course(env)
    await ack(env, cid, "m1", revs["m1"])
    q = (await claim(env, cid)).json()["qual_id"]

    base = await rev_of(env, "m1")
    spec = [{
        "doc_id": "m1", "base_rev_id": base,
        "reviewers": ["bob", "carol"], "title": "published title",
    }]
    await put(env, "m1", "manual-m1", "body-m1",
              readers=["alice", "bob", "carol"])
    base = await rev_of(env, "m1")
    spec[0]["base_rev_id"] = base
    pid = (await env.client.post(
        "/packages", json={"documents": spec}, headers=hdr("alice")
    )).json()["package_id"]
    for uid in ("bob", "carol"):
        assert (await env.client.post(
            f"/packages/{pid}/approve", json={"doc_id": "m1"},
            headers=hdr(uid))).status_code == 200
    # 上线前 alice 重新签收（当前修订）
    await ack(env, cid, "m1", base)
    q2 = (await claim(env, cid)).json()["qual_id"]
    assert q2 != q
    assert (await env.client.post(f"/packages/{pid}/publish",
                                  headers=hdr("alice"))).status_code == 200
    # 上线换版：签收与资格永久失效
    assert (await progress(env, cid)).json()["all_acknowledged"] is False
    assert not await env.app.state.db.qualification_is_valid(q2)

    # 补签后领新证；撤回又一次换版，再次永久失效
    await ack(env, cid, "m1", await rev_of(env, "m1"))
    q3 = (await claim(env, cid)).json()["qual_id"]
    assert (await env.client.post(f"/packages/{pid}/withdraw",
                                  headers=hdr("alice"))).status_code == 200
    assert (await progress(env, cid)).json()["all_acknowledged"] is False
    assert not await env.app.state.db.qualification_is_valid(q3)


# ------------------------------------------------------------ 并发 / 重启 ----
async def test_concurrent_acknowledgements_and_claims(env):
    cid, revs = await basic_course(env)
    results = await asyncio.gather(*[
        ack(env, cid, "m1", revs["m1"]) for _ in range(8)
    ])
    assert all(r.status_code == 200 for r in results)
    assert {r.json()["ack_id"] for r in results}.__len__() == 1
    rows = await env.app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM training_acknowledgements "
        "WHERE course_id=? AND invalidated=0", (cid,)
    )
    assert (await rows.fetchone())["n"] == 1

    claims = await asyncio.gather(*[claim(env, cid) for _ in range(8)])
    assert all(r.status_code == 200 for r in claims)
    assert {r.json()["qual_id"] for r in claims}.__len__() == 1
    rows = await env.app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM training_qualifications WHERE course_id=?",
        (cid,),
    )
    assert (await rows.fetchone())["n"] == 1


async def test_concurrent_resign_and_revision_change_is_linearizable(env):
    cid, revs = await basic_course(env)
    old_rev = revs["m1"]
    new_title = "manual-m1-v2"
    results = await asyncio.gather(
        ack(env, cid, "m1", old_rev),
        put(env, "m1", new_title, "v2", readers=["alice", "bob"]),
    )
    ack_resp = results[0]
    # 若签收先完成：随后换版使其失效；若换版先完成：签收旧修订被拒。
    assert ack_resp.status_code in (200, 409)
    p = (await progress(env, cid)).json()
    assert p["all_acknowledged"] is False
    assert (await claim(env, cid)).status_code == 409


async def test_training_state_survives_restart(tmp_path):
    db_path = str(tmp_path / "restart-training.db")

    async def boot():
        app = create_app(db_path=db_path, training_admin=ADMIN)
        lifespan = app.router.lifespan_context(app)
        await lifespan.__aenter__()
        client = AsyncClient(
            transport=ASGITransport(app=app), base_url="http://t"
        )
        await client.__aenter__()
        return SimpleNamespace(client=client, app=app, lifespan=lifespan)

    async def shutdown(e):
        await e.lifespan.__aexit__(None, None, None)
        await e.client.__aexit__(None, None, None)

    e = await boot()
    try:
        cid, revs = await basic_course(e)
        await ack(e, cid, "m1", revs["m1"])
        q = (await claim(e, cid)).json()["qual_id"]
    finally:
        await shutdown(e)

    e = await boot()
    try:
        # 课程配置、签收与资格全部可恢复
        course = (await e.client.get(f"/training/courses/{cid}",
                                     headers=hdr(ADMIN))).json()
        assert course["manuals"] == ["m1"]
        assert course["restricted_doc_id"] == "restricted"
        p = (await progress(e, cid)).json()
        assert p["all_acknowledged"] is True
        assert p["qualification"]["qual_id"] == q
        again = await claim(e, cid)
        assert again.json()["qual_id"] == q
        assert (await get_doc(e, "restricted")).status_code == 200

        # 重启后换版：签收与资格仍然会永久失效（规则不依赖进程内存）
        await put(e, "m1", "manual-m1", "v2", readers=["alice", "bob"])
        assert (await progress(e, cid)).json()["all_acknowledged"] is False
        assert not await e.app.state.db.qualification_is_valid(q)
        assert (await get_doc(e, "restricted")).status_code == 404
        await ack(e, cid, "m1", await rev_of(e, "m1"))
        assert (await claim(e, cid)).json()["qual_id"] != q
        assert (await get_doc(e, "restricted")).status_code == 200
    finally:
        await shutdown(e)


async def test_student_course_listing_and_admin_view(env):
    cid, _ = await basic_course(env)
    student = (await env.client.get("/training/courses",
                                    headers=hdr("alice"))).json()
    assert [c["course_id"] for c in student["courses"]] == [cid]
    assert "students" not in student["courses"][0]
    # 管理员看到名单
    admin = (await env.client.get("/training/courses",
                                  headers=hdr(ADMIN))).json()
    assert admin["courses"][0]["students"] == ["alice", "bob"]
    # 与该课程无关的用户看不到任何课程
    assert (await env.client.get("/training/courses",
                                 headers=hdr("eve"))).json()["courses"] == []
