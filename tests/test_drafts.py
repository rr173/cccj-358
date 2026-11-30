"""协作草稿：局部合入、旧修订定位、批注锚定、幂等、清除、重启与并发。"""
from __future__ import annotations

import asyncio

import pytest
from httpx import ASGITransport, AsyncClient

from search_service.app import create_app

pytestmark = pytest.mark.asyncio

ALICE = "alice"      # 发起人（兼编辑与审阅）
BOB = "bob"          # 编辑
CAROL = "carol"      # 审阅者
DAVE = "dave"        # 名单外


def hdr(user: str) -> dict[str, str]:
    return {"X-User": user}


async def put(client, doc_id, title, body, readers=None, user="admin"):
    r = await client.post(
        "/documents",
        json={"doc_id": doc_id, "title": title, "body": body, "tags": [],
              "readers": readers or [ALICE, BOB, CAROL, "admin"]},
        headers=hdr(user),
    )
    assert r.status_code == 200, r.text
    return r.json()


async def current_doc(client, doc_id):
    r = await client.get(f"/documents/{doc_id}", headers=hdr(ALICE))
    return r.json()


async def make_draft(client, doc_id="d1", body="abcdef",
                     editors=(BOB,), reviewers=(CAROL,), user=ALICE,
                     readers=None):
    await put(client, doc_id, "title", body, readers=readers)
    r = await client.post(
        "/drafts",
        json={"doc_id": doc_id, "editors": list(editors),
              "reviewers": list(reviewers)},
        headers=hdr(user),
    )
    assert r.status_code == 200, r.text
    return r.json()


async def edit(client, draft_id, rev_no, request_id, start, end, text,
               user=BOB):
    await asyncio.sleep(0)
    return await client.post(
        f"/drafts/{draft_id}/edits",
        json={"rev_no": rev_no, "request_id": request_id,
              "start": start, "end": end, "text": text},
        headers=hdr(user),
    )


async def annotate(client, draft_id, rev_no, start, end, text, user=CAROL):
    await asyncio.sleep(0)
    return await client.post(
        f"/drafts/{draft_id}/annotations",
        json={"rev_no": rev_no, "start": start, "end": end, "text": text},
        headers=hdr(user),
    )


def view_of(draft):
    return draft


# ---------------------------------------------------------------- 开稿 ----
async def test_create_draft_fixes_roster_and_snapshots_current_body(client):
    draft = await make_draft(client)
    assert draft["rev_no"] == 0
    assert draft["body"] == "abcdef"
    assert draft["participants"]["editors"][0] == ALICE
    assert draft["participants"]["reviewers"][0] == ALICE
    assert BOB in draft["participants"]["editors"]
    assert CAROL in draft["participants"]["reviewers"]
    # 名单外用户不可读
    r = await client.get(f"/drafts/{draft['draft_id']}", headers=hdr(DAVE))
    assert r.status_code == 403
    # 发起人也能读
    r = await client.get(f"/drafts/{draft['draft_id']}", headers=hdr(ALICE))
    assert r.status_code == 200


async def test_create_requires_document_read_and_live_doc(client):
    await put(client, "d1", "t", "b", readers=[BOB])
    r = await client.post(
        "/drafts", json={"doc_id": "d1", "editors": [], "reviewers": []},
        headers=hdr(ALICE),
    )
    assert r.status_code == 403
    r = await client.post(
        "/drafts", json={"doc_id": "nope", "editors": [], "reviewers": []},
        headers=hdr(ALICE),
    )
    assert r.status_code == 404
    await client.post("/documents/d1/purge", headers=hdr(ALICE))
    r = await client.post(
        "/drafts", json={"doc_id": "d1", "editors": [], "reviewers": []},
        headers=hdr(ALICE),
    )
    assert r.status_code == 409


# ---------------------------------------------------------------- 编辑 ----
async def test_edit_insert_delete_and_revision_numbers(client):
    draft = await make_draft(client, body="abcdef")
    did = draft["draft_id"]
    # 在 c 后插入 X：插入点 3
    r = await edit(client, did, 0, "r1", 3, 3, "X")
    assert r.status_code == 200, r.text
    assert r.json()["rev_no"] == 1
    view = (await client.get(f"/drafts/{did}", headers=hdr(BOB))).json()
    assert view["body"] == "abcXdef"
    assert view["rev_no"] == 1
    # 删除 [2,4) 当前的 "cX"
    r = await edit(client, did, 1, "r2", 2, 4, "")
    assert r.status_code == 200
    view = (await client.get(f"/drafts/{did}", headers=hdr(BOB))).json()
    assert view["body"] == "abdef"
    assert view["rev_no"] == 2


async def test_empty_range_and_empty_text_cannot_both_be_empty(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    r = await edit(client, did, 0, "r0", 1, 1, "")
    assert r.status_code == 422
    # 用空范围插入、用空替换删除均可
    ok = await edit(client, did, 0, "r1", 1, 1, "Z")
    assert ok.status_code == 200
    ok = await edit(client, did, 1, "r2", 1, 2, "")
    assert ok.status_code == 200
    assert ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())[
        "body"] == "abc"


async def test_edit_out_of_bounds_rejected(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    r = await edit(client, did, 0, "r", 0, 4, "x")
    assert r.status_code == 422
    r = await edit(client, did, 0, "r", 3, 2, "x")
    assert r.status_code == 422
    r = await edit(client, did, 99, "r", 0, 1, "x")
    assert r.status_code == 422


async def test_unicode_codepoint_offsets(client):
    draft = await make_draft(client, body="手册正文全文")
    did = draft["draft_id"]
    # 「正」是第 2 个码点（0 起）：[2,3)
    r = await edit(client, did, 0, "r", 2, 3, "修")
    assert r.status_code == 200
    body = ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())["body"]
    assert body == "手册修文全文"


async def test_stale_revision_edit_uses_characters_current_position(client):
    draft = await make_draft(client, body="abcdef")
    did = draft["draft_id"]
    # 编辑 1 在开头插入 "X" -> Xabcdef (rev 1)
    await edit(client, did, 0, "r1", 0, 0, "X")
    # 用旧修订 0 的选区 [1,3)="bc"，字符仍在当前稿中连续 -> 按当前位置替换
    r = await edit(client, did, 0, "r2", 1, 3, "BC")
    assert r.status_code == 200, r.text
    body = ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())["body"]
    assert body == "XaBCdef"
    assert r.json()["applied_range"] == {"start": 2, "end": 4}


async def test_stale_insertion_requires_adjacent_neighbours(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    # 在 b 与 c 之间插入 X（old range point 2）  -> abXc
    assert (await edit(client, did, 0, "r1", 2, 2, "X")).status_code == 200
    # 同一旧插入点（b 与 c 之间）现在不再相邻（中间多了 X）：冲突
    r = await edit(client, did, 0, "r2", 2, 2, "Y")
    assert r.status_code == 409
    # 正文不变
    assert ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())[
        "body"] == "abXc"


async def test_insertion_at_boundaries(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    assert (await edit(client, did, 0, "r1", 0, 0, "<")).status_code == 200
    assert (await edit(client, did, 1, "r2", 4, 4, ">")).status_code == 200
    body = ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())["body"]
    assert body == "<abc>"
    # 旧修订 0 的开头插入点：左邻居为边界，右邻居 'a' 已不是首字符 -> 冲突
    r = await edit(client, did, 0, "r3", 0, 0, "!")
    assert r.status_code == 409


async def test_deleted_then_stale_selection_conflicts_without_change(client):
    draft = await make_draft(client, body="abcdef")
    did = draft["draft_id"]
    assert (await edit(client, did, 0, "r1", 2, 4, "")).status_code == 200
    # 用旧修订 0 选中已消失的 "cd"：无法定位
    r = await edit(client, did, 0, "r2", 2, 4, "ZZ")
    assert r.status_code == 409
    assert ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())[
        "body"] == "abef"


async def test_rewriting_same_text_creates_new_characters(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    # 重写 "b" 为 "b"：产生新字符
    assert (await edit(client, did, 0, "r1", 1, 2, "b")).status_code == 200
    # 旧修订 0 的 "b" 已不存在 -> 冲突
    r = await edit(client, did, 0, "r2", 1, 2, "B")
    assert r.status_code == 409
    assert ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())[
        "body"] == "abc"


async def test_edit_is_idempotent_per_participant_request(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    first = await edit(client, did, 0, "req-1", 1, 1, "X")
    assert first.status_code == 200
    again = await edit(client, did, 0, "req-1", 1, 1, "X")
    assert again.status_code == 200
    assert again.json()["rev_no"] == first.json()["rev_no"]
    assert again.json()["idempotent"] is True
    assert ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())[
        "rev_no"] == 1
    # 同号不同参数拒绝
    r = await edit(client, did, 1, "req-1", 1, 1, "Y")
    assert r.status_code == 409


async def test_request_ids_are_scoped_per_participant(client):
    draft = await make_draft(client, body="abc", editors=(BOB,))
    did = draft["draft_id"]
    # alice 也是编辑；不同参与者可以用同一请求编号
    assert (await edit(client, did, 0, "same", 1, 1, "X", user=BOB)).status_code == 200
    assert (await edit(client, did, 1, "same", 2, 2, "Y",
                       user=ALICE)).status_code == 200


async def test_only_editors_edit(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    r = await edit(client, did, 0, "r", 0, 1, "Z", user=CAROL)
    assert r.status_code == 403
    r = await edit(client, did, 0, "r", 0, 1, "Z", user=DAVE)
    assert r.status_code == 403


# ---------------------------------------------------------------- 读权 ----
async def test_every_participant_operation_requires_current_read(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    await client.post("/documents/d1/readers/revoke",
                      json={"users": [BOB]}, headers=hdr("admin"))
    assert (await edit(client, did, 0, "r", 0, 1, "Z")).status_code == 403
    assert ((await client.get(f"/drafts/{did}",
                              headers=hdr(BOB))).status_code == 403)
    # 重新授权后恢复
    await client.post("/documents/d1/readers/grant",
                      json={"users": [BOB]}, headers=hdr("admin"))
    assert ((await client.get(f"/drafts/{did}",
                              headers=hdr(BOB))).status_code == 200)


async def test_restricted_document_requires_qualification_for_drafts(
    tmp_path,
):
    app = create_app(db_path=str(tmp_path / "qual.db"),
                     training_admin="trainadmin")
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    async with AsyncClient(
        transport=ASGITransport(app=app), base_url="http://t"
    ) as client:
        readers = [ALICE, BOB, CAROL, "trainadmin"]
        await put(client, "manual", "m", "mbody", readers=readers,
                  user="trainadmin")
        await put(client, "ops", "ops", "opsbody", readers=readers,
                  user="trainadmin")
        r = await client.post(
            "/admin/training/courses",
            json={"students": [ALICE, BOB, CAROL], "manuals": ["manual"],
                  "restricted_doc_id": "ops"},
            headers=hdr("trainadmin"),
        )
        assert r.status_code == 200, r.text
        cid = r.json()["course_id"]
        # 无资格时连开稿都拒绝（受限资料读权 = 普通读权 ∧ 资格）
        r = await client.post(
            "/drafts", json={"doc_id": "ops", "editors": [], "reviewers": []},
            headers=hdr(ALICE),
        )
        assert r.status_code == 403
        # alice 完成签收并领证
        for user in (ALICE, BOB, CAROL):
            rev = (await client.get("/documents/manual",
                                    headers=hdr(user))).json()["rev_id"]
            await client.post(
                f"/training/courses/{cid}/acknowledgements",
                json={"doc_id": "manual", "rev_id": rev}, headers=hdr(user),
            )
            await client.post(f"/training/courses/{cid}/qualification",
                              headers=hdr(user))
        r = await client.post(
            "/drafts",
            json={"doc_id": "ops", "editors": [BOB], "reviewers": [CAROL]},
            headers=hdr(ALICE),
        )
        assert r.status_code == 200, r.text
        did = r.json()["draft_id"]
        # bob 有普通读权但若资格失效，则草稿操作也被拒绝
        # 用一次普通写入更换手册现行修订 -> 所有签收失效 -> 资格永久无效
        await put(client, "manual", "m", "mbody2", readers=readers,
                  user="trainadmin")
        assert (await edit(client, did, 0, "r", 0, 1, "Z", user=BOB)).status_code \
            == 403
    await lifespan.__aexit__(None, None, None)


# ---------------------------------------------------------------- 批注 ----
async def test_annotation_shows_current_range_and_quote(client):
    draft = await make_draft(client, body="abcdef")
    did = draft["draft_id"]
    r = await annotate(client, did, 0, 2, 4, "here", user=CAROL)
    assert r.status_code == 200, r.text
    ann = r.json()
    assert ann["range"] == {"start": 2, "end": 4, "quote": "cd"}
    assert ann["lost"] is False
    # 在前方插入文字后，批注显示新的准确范围
    assert (await edit(client, did, 0, "r1", 0, 0, "XY")).status_code == 200
    view = ((await client.get(f"/drafts/{did}", headers=hdr(CAROL))).json())
    ann = view["annotations"][0]
    assert ann["range"] == {"start": 4, "end": 6, "quote": "cd"}


async def test_annotation_lost_when_chars_deleted_or_split(client):
    draft = await make_draft(client, body="abcdefgh")
    did = draft["draft_id"]
    r = await annotate(client, did, 0, 2, 5, "cde", user=CAROL)
    assert r.status_code == 200
    ann_id = r.json()["ann_id"]
    # 删除 c -> 原字符消失
    await edit(client, did, 0, "r1", 2, 3, "", user=BOB)
    view = ((await client.get(f"/drafts/{did}", headers=hdr(CAROL))).json())
    ann = view["annotations"][0]
    assert ann["lost"] is True and ann["range"] is None
    assert ann["text"] == "cde"
    # 永久：后续编辑不会复活定位
    await edit(client, did, 1, "r2", 2, 2, "c", user=BOB)
    view = ((await client.get(f"/drafts/{did}", headers=hdr(CAROL))).json())
    assert view["annotations"][0]["lost"] is True
    assert view["annotations"][0]["range"] is None


async def test_annotation_lost_when_not_contiguous(client):
    draft = await make_draft(client, body="abcdefgh")
    did = draft["draft_id"]
    r = await annotate(client, did, 0, 2, 5, "cde", user=CAROL)
    ann_id = r.json()["ann_id"]
    # 在 c 与 d 之间插入 X -> 原字符不再连续
    await edit(client, did, 0, "r1", 3, 3, "X", user=BOB)
    view = ((await client.get(f"/drafts/{did}", headers=hdr(CAROL))).json())
    assert view["annotations"][0]["lost"] is True
    # 其他批注仍显示当前稿准确范围
    r = await annotate(client, did, 1, 0, 2, "ab", user=CAROL)
    assert r.status_code == 200
    view = ((await client.get(f"/drafts/{did}", headers=hdr(CAROL))).json())
    live = [a for a in view["annotations"] if not a["lost"]]
    assert live[0]["range"] == {"start": 0, "end": 2, "quote": "ab"}


async def test_annotation_from_stale_revision_locates_by_characters(client):
    draft = await make_draft(client, body="abcdef")
    did = draft["draft_id"]
    await edit(client, did, 0, "r1", 0, 0, "X")
    # 用旧修订 0 的范围 [1,3)="bc" 添加批注
    r = await annotate(client, did, 0, 1, 3, "bc note", user=CAROL)
    assert r.status_code == 200
    assert r.json()["range"] == {"start": 2, "end": 4, "quote": "bc"}


async def test_annotation_requires_reviewer_and_nonempty_locatable_range(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    # 编辑不是审阅者
    assert (await annotate(client, did, 0, 0, 1, "x", user=BOB)).status_code == 403
    # 空范围
    assert (await annotate(client, did, 0, 1, 1, "x")).status_code == 422
    # 空文字
    assert (await annotate(client, did, 0, 0, 1, "")).status_code == 422
    # 越界
    assert (await annotate(client, did, 0, 0, 5, "x")).status_code == 422
    # 目标已消失
    await edit(client, did, 0, "r1", 0, 1, "", user=BOB)
    assert (await annotate(client, did, 0, 0, 1, "x")).status_code == 409


async def test_only_author_resolves_and_resolve_keeps_body_and_rev(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    r = await annotate(client, did, 0, 1, 2, "b note", user=CAROL)
    ann_id = r.json()["ann_id"]
    # 非作者不能结清
    assert (await client.post(
        f"/drafts/{did}/annotations/{ann_id}/resolve", headers=hdr(ALICE)
    )).status_code == 403
    body_before = ((await client.get(f"/drafts/{did}", headers=hdr(CAROL))).json())
    rev_before = body_before["rev_no"]
    r = await client.post(
        f"/drafts/{did}/annotations/{ann_id}/resolve", headers=hdr(CAROL)
    )
    assert r.status_code == 200
    assert r.json()["resolved"] is True
    # 结清不产生新修订、不改正文
    after = ((await client.get(f"/drafts/{did}", headers=hdr(CAROL))).json())
    assert after["rev_no"] == rev_before
    assert after["body"] == body_before["body"]
    # 重复结清幂等
    r2 = await client.post(
        f"/drafts/{did}/annotations/{ann_id}/resolve", headers=hdr(CAROL)
    )
    assert r2.status_code == 200 and r2.json()["resolved"] is True


# ---------------------------------------------------------------- 关闭 ----
async def test_only_initiator_closes_and_closed_is_inaccessible(client):
    draft = await make_draft(client)
    did = draft["draft_id"]
    assert (await client.post(f"/drafts/{did}/close",
                              headers=hdr(BOB))).status_code == 403
    assert (await client.post(f"/drafts/{did}/close",
                              headers=hdr(ALICE))).status_code == 200
    for user in (ALICE, BOB, CAROL):
        r = await client.get(f"/drafts/{did}", headers=hdr(user))
        assert r.status_code == 404
    assert (await edit(client, did, 0, "r", 0, 1, "Z")).status_code == 404


# ------------------------------------------------- 与文档/搜索互不影响 ----
async def test_document_versioning_does_not_touch_draft_and_vice_versa(client):
    draft = await make_draft(client, body="abcdef")
    did = draft["draft_id"]
    await edit(client, did, 0, "r1", 0, 0, "DRAFT-ONLY")
    # 普通换版不影响草稿
    await put(client, "d1", "title", "DOC-V2")
    view = ((await client.get(f"/drafts/{did}", headers=hdr(ALICE))).json())
    assert view["body"] == "DRAFT-ONLYabcdef"
    # 改稿不更新现行文档
    doc = await current_doc(client, "d1")
    assert doc["body"] == "DOC-V2"
    # 也不进入搜索
    start = await client.post(
        "/search/sessions", json={"query": "DRAFT-ONLY", "tags": [],
                                  "page_size": 10},
        headers=hdr(ALICE),
    )
    cur = start.json()["next_cursor"]
    page = (await client.get(f"/search/pages?cursor={cur}",
                             headers=hdr(ALICE))).json()
    assert page["items"] == []


# ------------------------------------------------------------ 清除 ----
async def test_purge_removes_draft_storage_and_api(client, app):
    draft = await make_draft(client, body="SECRET-BASE")
    did = draft["draft_id"]
    await edit(client, did, 0, "r1", 0, 0, "INSECRET")
    await annotate(client, did, 1, 0, 7, "COMMENT-SECRET", user=CAROL)
    purge = await client.post("/documents/d1/purge", headers=hdr(ALICE))
    assert purge.status_code == 200

    for user in (ALICE, BOB, CAROL):
        assert (await client.get(f"/drafts/{did}", headers=hdr(user))).status_code \
            == 404
    # 存储中也不再有草稿正文、编辑文字或批注文字
    conn = app.state.db.conn
    cur = await conn.execute("SELECT COUNT(*) AS n FROM drafts")
    assert (await cur.fetchone())["n"] == 0
    for table, column in (
        ("draft_edits", "text"), ("draft_annotations", "text"),
        ("draft_annotations", "anchors_json"),
    ):
        cur = await conn.execute(
            f"SELECT COUNT(*) AS n FROM {table} WHERE {column} IS NOT NULL"
        )
        assert (await cur.fetchone())["n"] == 0
    # 清除后同 id 不能重新写入或开稿
    r = await client.post(
        "/documents",
        json={"doc_id": "d1", "title": "", "body": "reborn",
              "tags": [], "readers": [ALICE]},
        headers=hdr(ALICE),
    )
    assert r.status_code == 409
    r = await client.post(
        "/drafts", json={"doc_id": "d1", "editors": [], "reviewers": []},
        headers=hdr(ALICE),
    )
    assert r.status_code == 409


# ------------------------------------------------------------ 重启 ----
async def _client(db_path):
    app = create_app(db_path=db_path)
    client = AsyncClient(transport=ASGITransport(app=app), base_url="http://t")
    await client.__aenter__()
    lifespan = app.router.lifespan_context(app)
    await lifespan.__aenter__()
    return client, app, lifespan


async def _close(client, lifespan):
    await lifespan.__aexit__(None, None, None)
    await client.__aexit__(None, None, None)


async def test_drafts_revisions_annotations_survive_restart(tmp_path):
    db_path = str(tmp_path / "drafts.db")
    client, app, lifespan = await _client(db_path)
    try:
        draft = await make_draft(client, body="abcdef")
        did = draft["draft_id"]
        await edit(client, did, 0, "r1", 0, 0, "X")
        await edit(client, did, 1, "r2", 0, 2, "Y")  # 替换 X+a?
        r = await annotate(client, did, 2, 0, 2, "note", user=CAROL)
        ann_id = r.json()["ann_id"]
        await client.post(f"/drafts/{did}/annotations/{ann_id}/resolve",
                          headers=hdr(CAROL))
    finally:
        await _close(client, lifespan)

    client, app, lifespan = await _client(db_path)
    try:
        view = ((await client.get(f"/drafts/{did}", headers=hdr(ALICE))).json())
        assert view["rev_no"] == 2
        assert view["body"] == "Ybcdef"
        assert view["annotations"][0]["resolved"] is True
        # 成功请求编号在重启后仍幂等
        again = await edit(client, did, 0, "r1", 0, 0, "X")
        assert again.status_code == 200 and again.json()["rev_no"] == 1
        # 旧修订仍可读取与作为提交依据
        rev0 = (await client.get(f"/drafts/{did}/revisions/0",
                                 headers=hdr(ALICE))).json()
        assert rev0["body"] == "abcdef"
        r = await edit(client, did, 0, "r3", 2, 4, "CD")
        assert r.status_code == 200
    finally:
        await _close(client, lifespan)


async def test_purge_before_restart_keeps_drafts_gone(tmp_path):
    db_path = str(tmp_path / "purge_draft.db")
    client, app, lifespan = await _client(db_path)
    try:
        draft = await make_draft(client, body="SECRET")
        did = draft["draft_id"]
        await edit(client, did, 0, "r1", 0, 0, "MORE")
        assert (await client.post("/documents/d1/purge",
                                  headers=hdr(ALICE))).status_code == 200
    finally:
        await _close(client, lifespan)

    client, app, lifespan = await _client(db_path)
    try:
        assert (await client.get(f"/drafts/{did}",
                                 headers=hdr(ALICE))).status_code == 404
    finally:
        await _close(client, lifespan)


# ------------------------------------------------------------ 其他边界 ----
async def test_revision_body_bounds_and_closed_access(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    rev0 = ((await client.get(f"/drafts/{did}/revisions/0",
                              headers=hdr(ALICE))).json())
    assert rev0["body"] == "abc" and rev0["rev_no"] == 0
    assert (await client.get(f"/drafts/{did}/revisions/9",
                             headers=hdr(ALICE))).status_code == 422
    assert (await client.get(f"/drafts/{did}/revisions/0",
                             headers=hdr(DAVE))).status_code == 403
    await client.post(f"/drafts/{did}/close", headers=hdr(ALICE))
    assert (await client.get(f"/drafts/{did}/revisions/0",
                             headers=hdr(ALICE))).status_code == 404


async def test_request_id_missing_or_empty_rejected(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    r = await client.post(
        f"/drafts/{did}/edits",
        json={"rev_no": 0, "request_id": "", "start": 1, "end": 1, "text": "X"},
        headers=hdr(BOB),
    )
    assert r.status_code == 422
    r = await client.post(
        f"/drafts/{did}/edits",
        json={"rev_no": 0, "start": 1, "end": 1, "text": "X"},
        headers=hdr(BOB),
    )
    assert r.status_code == 422


async def test_annotation_at_create_time_uses_codepoint_range(client):
    draft = await make_draft(client, body="甲乙丙丁")
    did = draft["draft_id"]
    r = await annotate(client, did, 0, 1, 3, "乙丙", user=CAROL)
    assert r.status_code == 200, r.text
    assert r.json()["range"] == {"start": 1, "end": 3, "quote": "乙丙"}


async def test_edit_after_purge_is_rejected_and_hides_draft(client, app):
    """清除与草稿写操作线性化：清除成功后编辑一律 404，且不产生新行。"""
    draft = await make_draft(client, body="SECRET")
    did = draft["draft_id"]
    assert (await client.post("/documents/d1/purge",
                              headers=hdr(ALICE))).status_code == 200
    r = await edit(client, did, 0, "r", 0, 0, "X")
    assert r.status_code == 404
    cur = await app.state.db.conn.execute(
        "SELECT COUNT(*) AS n FROM draft_edits")
    assert (await cur.fetchone())["n"] == 0


async def test_delete_whole_body_then_insert_into_empty_draft(client):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    assert (await edit(client, did, 0, "r1", 0, 3, "")).status_code == 200
    assert (await edit(client, did, 1, "r2", 0, 0, "new")).status_code == 200
    view = ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())
    assert view["body"] == "new"
    # 旧修订 0 的开头插入点（左右邻居为边界与 'a'）：'a' 已消失
    assert (await edit(client, did, 0, "r3", 0, 0, "!")).status_code == 409


# ---------------------------------------------------------- 持久化开销 ----
async def test_persistent_payload_grows_with_inserted_text_not_revisions(
    client, app,
):
    """局部编辑的持久正文开销随变更文本量增长，不按修订复制全文。"""
    base = "x" * 200_000  # 20 万字符基线
    draft = await make_draft(client, body=base)
    did = draft["draft_id"]
    total_inserted = 0
    for i in range(20):
        pos = i * 10
        text = f"#{i}!"
        total_inserted += len(text)
        assert (await edit(client, did, i, f"r{i}", pos, pos, text)).status_code \
            == 200
    conn = app.state.db.conn
    cur = await conn.execute(
        "SELECT COALESCE(SUM(LENGTH(COALESCE(text, ''))), 0) AS n "
        "FROM draft_edits WHERE draft_id=?", (did,)
    )
    stored_new_text = (await cur.fetchone())["n"]
    assert stored_new_text == total_inserted
    cur = await conn.execute(
        "SELECT LENGTH(base_body) AS n FROM drafts WHERE draft_id=?", (did,)
    )
    assert (await cur.fetchone())["n"] == len(base)
    # 20 次编辑没有额外复制全文：不再有第二份 20 万字正文
    view = ((await client.get(f"/drafts/{did}", headers=hdr(ALICE))).json())
    assert view["rev_no"] == 20


# ------------------------------------------------------------ 并发 ----
async def test_concurrent_edits_are_serialized_and_explainable(client, app):
    draft = await make_draft(client, body="abc", editors=(BOB,))
    did = draft["draft_id"]
    # 两个并发编辑都基于修订 0、都在开头插入：只有一个先成功，另一个
    # 因原插入点左右的邻居不再相邻/边界变化而冲突——结果可按串行解释。
    results = await asyncio.gather(
        edit(client, did, 0, "left", 0, 0, "<", user=BOB),
        edit(client, did, 0, "left2", 0, 0, "<", user=ALICE),
    )
    oks = [r for r in results if r.status_code == 200]
    conflicts = [r for r in results if r.status_code == 409]
    assert len(oks) == 1 and len(conflicts) == 1
    view = ((await client.get(f"/drafts/{did}", headers=hdr(BOB))).json())
    assert view["rev_no"] == 1
    assert view["body"] in ("<abc",)


async def test_concurrent_identical_request_ids_commit_once(client, app):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    results = await asyncio.gather(*[
        edit(client, did, 0, "dup", 1, 1, "X", user=BOB) for _ in range(6)
    ])
    assert all(r.status_code == 200 for r in results)
    revs = {r.json()["rev_no"] for r in results}
    assert revs == {1}
    conn = app.state.db.conn
    cur = await conn.execute(
        "SELECT COUNT(*) AS n FROM draft_edits WHERE draft_id=?", (did,)
    )
    assert (await cur.fetchone())["n"] == 1


async def test_concurrent_annotations_and_edits_remain_consistent(client, app):
    draft = await make_draft(client, body="abcdefgh")
    did = draft["draft_id"]
    results = await asyncio.gather(
        annotate(client, did, 0, 0, 2, "n1", user=CAROL),
        annotate(client, did, 0, 4, 6, "n2", user=CAROL),
        edit(client, did, 0, "e1", 8, 8, "!", user=BOB),
    )
    assert all(r.status_code == 200 for r in results)
    view = ((await client.get(f"/drafts/{did}", headers=hdr(CAROL))).json())
    assert view["rev_no"] == 1
    assert view["body"] == "abcdefgh!"
    live = {a["text"]: a["range"] for a in view["annotations"]}
    assert live["n1"] == {"start": 0, "end": 2, "quote": "ab"}
    assert live["n2"] == {"start": 4, "end": 6, "quote": "ef"}


async def test_close_is_serialized_with_edits(client, app):
    draft = await make_draft(client, body="abc")
    did = draft["draft_id"]
    results = await asyncio.gather(
        client.post(f"/drafts/{did}/close", headers=hdr(ALICE)),
        edit(client, did, 0, "r", 0, 1, "Z", user=BOB),
    )
    statuses = sorted(r.status_code for r in results)
    # 要么编辑先成功、关闭后成功；要么关闭先成功、编辑 404。
    assert statuses in ([200, 200], [200, 404])
