"""协作草稿：基于旧稿的局部合入、批注锚定与草稿生命周期。

模型
----
* ``drafts``               一份草稿从开稿时文档的**现行正文**复制一次基线
  （``base_body``）；文档之后换版与草稿无关，草稿改稿也从不写回文档。
* ``draft_participants``   固定名单：发起人同时具有 editor 与 reviewer
  两种角色；只有发起人能关闭草稿。
* ``draft_edits``          每次**成功**编辑一行，``seq`` 就是该次编辑产生的
  草稿修订号（初稿为 0，成功一次 +1）。只保存本次**插入的文字**和该替换
  在编辑时当前稿中的落点（``applied_start``/``applied_end``），绝不保存
  整篇正文；任意历史修订都由“基线 + 逐次编辑重放”确定性重建。
* ``draft_annotations``    批注锚在“提交时所依据修订”里选中的原字符上；
  显示时把同一批字符身份映射到当前稿。原字符消失或不再连续则永久失去
  定位（``lost=1``），讨论文字与结清状态保留。

字符身份
--------
重放时给每个字符一个稳定整数身份：基线字符为 ``0..len(base)-1``，插入
字符按编辑顺序分配负数。任何一次编辑/批注提交的区间都先换算成一组字符
身份，再到当前稿里查找：非空选区要求这些身份仍全部存在且位置连续；
插入点要求左右邻居（首尾以稿件边界为邻居）仍然相邻。因此提交旧修订号
也安全：只要原字符仍在当前稿中连成一段，就按它们**现在的位置**替换。
重写相同文字会插入新的字符身份，旧字符身份永久消失。

并发与幂等
----------
所有读写（包括 GET）都在 ``DB.txn()`` 内完成：写事务串行化，清除也能与
草稿操作线性化。编辑以 ``(draft_id, author, request_id)`` 唯一：同一请求
编号重送已成功的编辑返回原结果修订号；同号不同参数拒绝（409）。
"""
from __future__ import annotations

import json
from typing import Any, Optional

from .clock import ManualClock
from .db import DB, new_id

EDITOR = "editor"
REVIEWER = "reviewer"


# ------------------------------------------------------------------ 错误 ----
class DraftError(Exception):
    """带 HTTP 语义的草稿错误。"""

    status = 400

    def __init__(self, message: str = "") -> None:
        super().__init__(message)
        self.message = message


class DraftNotFound(DraftError):
    status = 404


class DraftForbidden(DraftError):
    status = 403


class DraftInvalid(DraftError):
    status = 422


class DraftConflict(DraftError):
    status = 409


# -------------------------------------------------------------- 重建工具 ----
def reconstruct(
    base_body: str, edits: list[Any], upto_seq: int
) -> tuple[str, list[int]]:
    """从基线重放 ``seq <= upto_seq`` 的编辑，返回（正文, 每字符身份）。

    只使用每行的 ``applied_start/applied_end/text``，因此文档正文的持久
    开销 = 一次基线 + 每次编辑插入的文字，不随修订数复制全文。
    """
    body = base_body
    ids = list(range(len(base_body)))
    next_insert_id = -1
    for row in edits:
        seq = int(row["seq"])
        if seq > upto_seq:
            break
        start = int(row["applied_start"])
        end = int(row["applied_end"])
        text = row["text"] or ""
        new_ids = list(range(next_insert_id, next_insert_id - len(text), -1))
        next_insert_id -= len(text)
        body = body[:start] + text + body[end:]
        ids = ids[:start] + new_ids + ids[end:]
    return body, ids


def locate_nonempty(
    basis_ids: list[int], start: int, end: int,
    current_positions: dict[int, int],
) -> Optional[tuple[int, int]]:
    """在非空选区的原字符仍存在且连续时，返回其当前 [start,end)。"""
    selected = basis_ids[start:end]
    if not selected:
        return None
    first = current_positions.get(selected[0])
    if first is None:
        return None
    for offset, char_id in enumerate(selected):
        if current_positions.get(char_id) != first + offset:
            return None
    return first, first + len(selected)


def locate_insertion(
    basis_ids: list[int], point: int, current_len: int,
    current_positions: dict[int, int],
) -> Optional[int]:
    """定位空选区插入点：要求当时左右邻居仍然相邻。

    首尾以稿件边界作为邻居：插入点在开头时要求右邻居仍是当前稿首字符；
    在结尾时要求左邻居仍是当前稿末字符；原稿为空时要求当前稿也为空。
    """
    left = basis_ids[point - 1] if point > 0 else None
    right = basis_ids[point] if point < len(basis_ids) else None
    if left is None and right is None:
        return 0 if current_len == 0 else None
    if left is None:
        return 0 if current_positions.get(right) == 0 else None
    if right is None:
        return current_len if current_positions.get(left) == current_len - 1 else None
    left_pos = current_positions.get(left)
    right_pos = current_positions.get(right)
    if left_pos is None or right_pos is None:
        return None
    return right_pos if right_pos == left_pos + 1 else None


def _positions(ids: list[int]) -> dict[int, int]:
    return {char_id: index for index, char_id in enumerate(ids)}


class DraftService:
    def __init__(self, db: DB, clock: ManualClock) -> None:
        self.db = db
        self.clock = clock

    # ------------------------------------------------------------ 公共 ----
    @staticmethod
    async def _purged(c: Any, doc_id: str) -> bool:
        cur = await c.execute(
            "SELECT 1 FROM purge_events WHERE doc_id=?", (doc_id,)
        )
        return await cur.fetchone() is not None

    async def _current_doc_rev(self, c: Any, doc_id: str) -> Any:
        cur = await c.execute(
            "SELECT * FROM documents WHERE doc_id=?", (doc_id,)
        )
        doc = await cur.fetchone()
        if doc is None:
            raise DraftNotFound("unknown document")
        if await self._purged(c, doc_id):
            raise DraftConflict("document has been purged")
        cur = await c.execute(
            "SELECT * FROM revisions WHERE rev_id=?", (doc["current_rev_id"],)
        )
        rev = await cur.fetchone()
        if rev is None or rev["purged"]:
            raise DraftConflict("document has no readable revision")
        return doc, rev

    async def _load_open(
        self, c: Any, draft_id: str, user: str,
        *, role: Optional[str] = None, initiator_only: bool = False,
    ) -> Any:
        """载入草稿并完成关闭/清除/名单/当前读权校验。

        关闭或已清除的草稿对任何人（包括发起人）都按不存在处理。名单外
        用户、失去当前读权的参与者、角色不符者一律 403。
        """
        cur = await c.execute(
            "SELECT * FROM drafts WHERE draft_id=?", (draft_id,)
        )
        draft = await cur.fetchone()
        if draft is None or draft["closed"] or draft["purged"]:
            raise DraftNotFound("unknown draft")
        # 文档被彻底清除：草稿随清除事务删除；即便有残留行也按不存在处理。
        if await self._purged(c, draft["doc_id"]):
            raise DraftNotFound("unknown draft")

        cur = await c.execute(
            'SELECT role, "user" FROM draft_participants WHERE draft_id=?',
            (draft_id,),
        )
        roles: dict[str, set[str]] = {}
        members: set[str] = set()
        for row in await cur.fetchall():
            roles.setdefault(row["user"], set()).add(row["role"])
            members.add(row["user"])
        if user not in members:
            raise DraftForbidden("not a participant")
        # 每次操作都须满足该文档**当时**的有效读权（含受限资料资格）。
        if not await self.db.can_access(draft["doc_id"], user, c):
            raise DraftForbidden("cannot read the underlying document")
        if role is not None and role not in roles[user]:
            raise DraftForbidden(f"requires the {role} role")
        if initiator_only and draft["initiator"] != user:
            raise DraftForbidden("only the initiator may close the draft")
        return draft

    async def _edit_rows(self, c: Any, draft_id: str) -> list[Any]:
        cur = await c.execute(
            "SELECT * FROM draft_edits WHERE draft_id=? ORDER BY seq",
            (draft_id,),
        )
        return list(await cur.fetchall())

    async def _annotation_rows(self, c: Any, draft_id: str) -> list[Any]:
        cur = await c.execute(
            "SELECT * FROM draft_annotations WHERE draft_id=? "
            "ORDER BY created_at, ann_id",
            (draft_id,),
        )
        return list(await cur.fetchall())

    async def _revision(
        self, base_body: str, edits: list[Any], rev_no: int,
        cache: Optional[dict[int, tuple[str, list[int]]]] = None,
    ) -> tuple[str, list[int]]:
        if cache is not None and rev_no in cache:
            return cache[rev_no]
        body, ids = reconstruct(base_body, edits, rev_no)
        if cache is not None:
            cache[rev_no] = (body, ids)
        return body, ids

    async def _require_rev_no(self, draft: Any, rev_no: int) -> None:
        if rev_no < 0 or rev_no > int(draft["rev_no"]):
            raise DraftInvalid("unknown draft revision")

    @staticmethod
    def _range_error(
        start: int, end: int, length: int, *, allow_empty: bool,
    ) -> None:
        if start < 0 or end < start or end > length:
            raise DraftInvalid("range out of bounds")
        if not allow_empty and start == end:
            raise DraftInvalid("range must be non-empty")

    # ------------------------------------------------------------ 开稿 ----
    async def create(
        self, user: str, doc_id: str,
        editors: list[str], reviewers: list[str],
    ) -> dict:
        now = self.clock.time()
        editors = list(dict.fromkeys(editors))
        reviewers = list(dict.fromkeys(reviewers))
        # 发起人兼有编辑与审阅两种角色。
        if user not in editors:
            editors.insert(0, user)
        if user not in reviewers:
            reviewers.insert(0, user)

        async with self.db.txn() as c:
            doc, rev = await self._current_doc_rev(c, doc_id)
            if not await self.db.can_access(doc_id, user, c):
                raise DraftForbidden("cannot read the document")
            draft_id = new_id()
            await c.execute(
                "INSERT INTO drafts(draft_id, doc_id, initiator, base_rev_id,"
                " base_body, rev_no, created_at) VALUES(?,?,?,?,?,0,?)",
                (draft_id, doc_id, user, rev["rev_id"], rev["body"] or "", now),
            )
            rows = []
            for role, users in ((EDITOR, editors), (REVIEWER, reviewers)):
                rows += [
                    (draft_id, role, u, i)
                    for i, u in enumerate(users)
                ]
            await c.executemany(
                'INSERT INTO draft_participants(draft_id, role, "user", position)'
                " VALUES(?,?,?,?)",
                rows,
            )
            draft = await self._draft_row(c, draft_id)
            return await self._view_locked(c, draft, now)

    async def _draft_row(self, c: Any, draft_id: str) -> Any:
        cur = await c.execute(
            "SELECT * FROM drafts WHERE draft_id=?", (draft_id,)
        )
        return await cur.fetchone()

    # ------------------------------------------------------------ 读取 ----
    async def get(self, draft_id: str, user: str) -> dict:
        now = self.clock.time()
        # 读也走写事务：与编辑、清除可线性化（清除成功后不会再读到内容）。
        async with self.db.txn() as c:
            draft = await self._load_open(c, draft_id, user)
            return await self._view_locked(c, draft, now)

    async def revision_body(
        self, draft_id: str, user: str, rev_no: int
    ) -> dict:
        async with self.db.txn() as c:
            draft = await self._load_open(c, draft_id, user)
            await self._require_rev_no(draft, rev_no)
            edits = await self._edit_rows(c, draft_id)
            body, _ = await self._revision(draft["base_body"] or "", edits, rev_no)
            return {
                "draft_id": draft_id,
                "rev_no": rev_no,
                "body": body,
            }

    async def _view_locked(self, c: Any, draft: Any, now: float) -> dict:
        draft_id = draft["draft_id"]
        base_body = draft["base_body"] or ""
        edits = await self._edit_rows(c, draft_id)
        body, ids = await self._revision(
            base_body, edits, int(draft["rev_no"])
        )
        positions = _positions(ids)
        cache: dict[int, tuple[str, list[int]]] = {
            int(draft["rev_no"]): (body, ids)
        }
        annotations = []
        for ann in await self._annotation_rows(c, draft_id):
            annotations.append(
                await self._annotation_view(c, ann, body, positions, cache, now)
            )

        cur = await c.execute(
            'SELECT role, "user" FROM draft_participants WHERE draft_id=? '
            "ORDER BY role, position",
            (draft_id,),
        )
        people: dict[str, list[str]] = {EDITOR: [], REVIEWER: []}
        for row in await cur.fetchall():
            people.setdefault(row["role"], []).append(row["user"])

        return {
            "draft_id": draft_id,
            "doc_id": draft["doc_id"],
            "initiator": draft["initiator"],
            "base_rev_id": draft["base_rev_id"],
            "rev_no": int(draft["rev_no"]),
            "created_at": draft["created_at"],
            "closed": False,
            "participants": {
                "editors": people.get(EDITOR, []),
                "reviewers": people.get(REVIEWER, []),
            },
            "body": body,
            "annotations": annotations,
        }

    async def _annotation_view(
        self, c: Any, ann: Any, current_body: str,
        current_positions: dict[int, int],
        cache: dict[int, tuple[str, list[int]]], now: float,
    ) -> dict:
        base_rev_no = int(ann["basis_rev_no"])
        basis_body, basis_ids = await self._revision_cached(
            c, ann["draft_id"], base_rev_no, cache
        )
        del basis_body  # 只用字符身份，不向调用方暴露历史定位过程
        try:
            anchor = json.loads(ann["anchors_json"] or "null")
        except (ValueError, TypeError):
            anchor = None
        located: Optional[tuple[int, int]] = None
        if not ann["lost"] and anchor and 0 <= int(anchor["start"]) <= int(
            anchor["end"]
        ) <= len(basis_ids):
            located = locate_nonempty(
                basis_ids, int(anchor["start"]), int(anchor["end"]),
                current_positions,
            )
        lost = bool(ann["lost"]) or located is None
        if lost and not ann["lost"]:
            # 首次发现失去定位即持久化：原字符不会复活，所以这是永久的。
            await c.execute(
                "UPDATE draft_annotations SET lost=1, lost_at=? "
                "WHERE ann_id=? AND lost=0",
                (now, ann["ann_id"]),
            )
            lost_at = now
        else:
            lost_at = ann["lost_at"]
        return {
            "ann_id": ann["ann_id"],
            "author": ann["author"],
            "text": ann["text"],
            "basis_rev_no": base_rev_no,
            "created_at": ann["created_at"],
            "resolved": bool(ann["resolved"]),
            "resolved_at": ann["resolved_at"],
            "lost": lost,
            "lost_at": lost_at,
            "range": (
                {
                    "start": located[0],
                    "end": located[1],
                    "quote": current_body[located[0]:located[1]],
                }
                if located is not None else None
            ),
        }

    async def _revision_cached(
        self, c: Any, draft_id: str, rev_no: int,
        cache: dict[int, tuple[str, list[int]]],
    ) -> tuple[str, list[int]]:
        if rev_no in cache:
            return cache[rev_no]
        draft = await self._draft_row(c, draft_id)
        edits = await self._edit_rows(c, draft_id)
        return await self._revision(
            draft["base_body"] or "", edits, rev_no, cache
        )

    # ------------------------------------------------------------ 编辑 ----
    async def edit(
        self, draft_id: str, user: str, rev_no: int, request_id: str,
        start: int, end: int, text: str,
    ) -> dict:
        if not request_id:
            raise DraftInvalid("request_id is required")
        if start == end and text == "":
            raise DraftInvalid("insert and delete cannot both be empty")
        now = self.clock.time()
        async with self.db.txn() as c:
            draft = await self._load_open(c, draft_id, user, role=EDITOR)

            # 幂等：同一参与者、同一请求编号的成功请求返回原结果修订号。
            cur = await c.execute(
                "SELECT * FROM draft_edits WHERE draft_id=? AND author=? "
                "AND request_id=?",
                (draft_id, user, request_id),
            )
            previous = await cur.fetchone()
            if previous is not None:
                same = (
                    int(previous["basis_rev_no"]) == rev_no
                    and int(previous["start"]) == start
                    and int(previous["end"]) == end
                    and (previous["text"] or "") == text
                )
                if not same:
                    raise DraftConflict(
                        "request_id was already used with different parameters"
                    )
                return self._edit_result(previous, idempotent=True)

            await self._require_rev_no(draft, rev_no)
            edits = await self._edit_rows(c, draft_id)
            current_body, current_ids = await self._revision(
                draft["base_body"] or "", edits, int(draft["rev_no"])
            )
            basis_body, basis_ids = await self._revision(
                draft["base_body"] or "", edits, rev_no
            )
            current_positions = _positions(current_ids)
            self._range_error(start, end, len(basis_body), allow_empty=True)

            if start == end:
                applied_start = locate_insertion(
                    basis_ids, start, len(current_body), current_positions
                )
                applied_end = applied_start
            else:
                located = locate_nonempty(
                    basis_ids, start, end, current_positions
                )
                applied_start = None if located is None else located[0]
                applied_end = None if located is None else located[1]
            if applied_start is None:
                # 无法定位：不改正文、不产生修订、不记录成功请求。
                raise DraftConflict("selected text can no longer be located")

            seq = int(draft["rev_no"]) + 1
            await c.execute(
                "INSERT INTO draft_edits(draft_id, seq, author, request_id,"
                " basis_rev_no, start, end, text, applied_start, applied_end,"
                " created_at) VALUES(?,?,?,?,?,?,?,?,?,?,?)",
                (draft_id, seq, user, request_id, rev_no, start, end, text,
                 applied_start, applied_end, now),
            )
            await c.execute(
                "UPDATE drafts SET rev_no=? WHERE draft_id=?", (seq, draft_id)
            )
            row = await c.execute(
                "SELECT * FROM draft_edits WHERE draft_id=? AND seq=?",
                (draft_id, seq),
            )
            return self._edit_result(await row.fetchone(), idempotent=False)

    @staticmethod
    def _edit_result(row: Any, *, idempotent: bool) -> dict:
        return {
            "draft_id": row["draft_id"],
            "request_id": row["request_id"],
            "rev_no": int(row["seq"]),
            "basis_rev_no": int(row["basis_rev_no"]),
            "submitted_range": {
                "start": int(row["start"]), "end": int(row["end"]),
            },
            "applied_range": {
                "start": int(row["applied_start"]),
                "end": int(row["applied_end"]),
            },
            "idempotent": idempotent,
        }

    # ------------------------------------------------------------ 批注 ----
    async def annotate(
        self, draft_id: str, user: str, rev_no: int,
        start: int, end: int, text: str,
    ) -> dict:
        if text == "":
            raise DraftInvalid("annotation text is required")
        now = self.clock.time()
        async with self.db.txn() as c:
            draft = await self._load_open(c, draft_id, user, role=REVIEWER)
            await self._require_rev_no(draft, rev_no)
            edits = await self._edit_rows(c, draft_id)
            current_body, current_ids = await self._revision(
                draft["base_body"] or "", edits, int(draft["rev_no"])
            )
            basis_body, basis_ids = await self._revision(
                draft["base_body"] or "", edits, rev_no
            )
            current_positions = _positions(current_ids)
            self._range_error(start, end, len(basis_body), allow_empty=False)
            located = locate_nonempty(
                basis_ids, start, end, current_positions
            )
            if located is None:
                raise DraftConflict("annotation target can no longer be located")

            ann_id = new_id()
            anchors = json.dumps({"start": start, "end": end})
            await c.execute(
                "INSERT INTO draft_annotations(ann_id, draft_id, author, text,"
                " basis_rev_no, anchors_json, created_at)"
                " VALUES(?,?,?,?,?,?,?)",
                (ann_id, draft_id, user, text, rev_no, anchors, now),
            )
            cur = await c.execute(
                "SELECT * FROM draft_annotations WHERE ann_id=?", (ann_id,)
            )
            ann = await cur.fetchone()
            cache: dict[int, tuple[str, list[int]]] = {
                int(draft["rev_no"]): (current_body, current_ids)
            }
            return await self._annotation_view(
                c, ann, current_body, current_positions, cache, now
            )

    async def resolve_annotation(
        self, draft_id: str, ann_id: str, user: str
    ) -> dict:
        now = self.clock.time()
        async with self.db.txn() as c:
            draft = await self._load_open(c, draft_id, user, role=REVIEWER)
            cur = await c.execute(
                "SELECT * FROM draft_annotations WHERE draft_id=? AND ann_id=?",
                (draft_id, ann_id),
            )
            ann = await cur.fetchone()
            if ann is None:
                raise DraftNotFound("unknown annotation")
            if ann["author"] != user:
                raise DraftForbidden("only the author may resolve this annotation")
            if not ann["resolved"]:
                # 结清不改变正文、不产生新修订。
                await c.execute(
                    "UPDATE draft_annotations SET resolved=1, resolved_at=? "
                    "WHERE ann_id=? AND resolved=0",
                    (now, ann_id),
                )
                cur = await c.execute(
                    "SELECT * FROM draft_annotations WHERE ann_id=?", (ann_id,)
                )
                ann = await cur.fetchone()

            edits = await self._edit_rows(c, draft_id)
            body, ids = await self._revision(
                draft["base_body"] or "", edits, int(draft["rev_no"])
            )
            cache: dict[int, tuple[str, list[int]]] = {
                int(draft["rev_no"]): (body, ids)
            }
            return await self._annotation_view(
                c, ann, body, _positions(ids), cache, now
            )

    # ------------------------------------------------------------ 关闭 ----
    async def close(self, draft_id: str, user: str) -> dict:
        now = self.clock.time()
        async with self.db.txn() as c:
            draft = await self._load_open(
                c, draft_id, user, initiator_only=True
            )
            await c.execute(
                "UPDATE drafts SET closed=1, closed_at=? WHERE draft_id=?",
                (now, draft_id),
            )
            return {
                "draft_id": draft_id,
                "closed": True,
                "closed_at": now,
            }
