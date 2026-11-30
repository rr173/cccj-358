"""发布包：逐篇提交改动、按篇审阅与批准、整包上线、按字段撤回。

核心模型
--------
* ``packages``          包状态：submitted -> published -> withdrawn（单向）；
* ``package_docs``      每篇固定的改动（替换哪些字段、新值、提交时快照）；
* ``package_reviewers`` 每篇指定的审阅人；
* ``package_approvals`` 每篇的批准记录；
* ``field_events``      逐字段写入事件日志（普通写入每个字段一条，发布包
  上线只为被替换字段记事件）。字段现值的最后一笔有效事件决定撤回时是否
  回退、以及回退到哪一笔写入。

上线与撤回都只在**一个写事务**内完成：改动要么整包同时可见（普通读取
立即看到；之后启动的搜索看到新修订），要么完全不变；撤回同理。

不复制正文
----------
本模块不保存任何"普通文档正文"的副本，只保存发布包自己的待审新值与提交
时快照；文档被清除时这些值也一并抹除（见 purge.py），因此清除之后本模块
读不到任何可用于撤回的旧内容。

并发与幂等
----------
所有状态变更都经过 ``DB.txn()`` 串行化。结果等价于按事务取得顺序执行：
上线只允许 submitted -> published、撤回只允许 published -> withdrawn，
重送已成功的请求命中终态后直接返回（不产生新修订、不改文档）。因此并发
提交可按同一串行顺序解释。
"""
from __future__ import annotations

import json
from typing import Any, Optional

from .clock import ManualClock
from .db import DB, new_id
from .docs import FIELDS, DocumentService

SNAPSHOT_COLUMN = {
    "title": "snap_title",
    "body": "snap_body",
    "tags": "snap_tags_json",
}
NEW_COLUMN = {
    "title": "new_title",
    "body": "new_body",
    "tags": "new_tags_json",
}
REPLACE_COLUMN = {
    "title": "replace_title",
    "body": "replace_body",
    "tags": "replace_tags",
}


# ------------------------------------------------------------------ 错误 ----
class PackageError(Exception):
    """带 HTTP 语义的发布包错误。"""

    status = 400

    def __init__(self, message: str = "") -> None:
        super().__init__(message)
        self.message = message


class PackageNotFound(PackageError):
    status = 404


class PackageForbidden(PackageError):
    status = 403


class PackageInvalid(PackageError):
    status = 422


class PackageConflict(PackageError):
    status = 409


async def _get_document(c: Any, doc_id: str) -> Any:
    cur = await c.execute("SELECT * FROM documents WHERE doc_id=?", (doc_id,))
    return await cur.fetchone()


async def _get_revision(c: Any, rev_id: str) -> Any:
    cur = await c.execute("SELECT * FROM revisions WHERE rev_id=?", (rev_id,))
    return await cur.fetchone()


async def _can_read(c: Any, doc_id: str, user: str) -> bool:
    cur = await c.execute(
        "SELECT 1 FROM readers WHERE doc_id=? AND user=? LIMIT 1",
        (doc_id, user),
    )
    return await cur.fetchone() is not None


# ------------------------------------------------------------------ 编解码 ----
def _snapshot_value(field: str, rev: Any) -> str:
    """提交时快照的规范表示：tags 为 JSON 数组，其余为原文。"""
    if field == "tags":
        return rev["tags_json"] or "[]"
    return rev[field]


def _tags_set(text: Optional[str]) -> set[str]:
    return set(json.loads(text or "[]"))


def _typed(field: str, raw: Optional[str]) -> Any:
    if field == "tags":
        return json.loads(raw or "[]")
    return raw


class PackageService:
    def __init__(self, db: DB, clock: ManualClock, docs: DocumentService) -> None:
        self.db = db
        self.clock = clock
        self.docs = docs

    # ------------------------------------------------------------ 提交 ----
    async def submit(
        self, submitter: str, documents: list[dict[str, Any]],
        created_at: Optional[float] = None,
    ) -> dict:
        """创建发布包。``documents`` 每项：

        {"doc_id", "base_rev_id", "reviewers": [...],
         "title"/"body"/"tags": 仅出现在要替换的字段}
        """
        if not documents:
            raise PackageInvalid("at least one document is required")
        seen: set[str] = set()
        for item in documents:
            doc_id = item["doc_id"]
            if doc_id in seen:
                raise PackageInvalid(f"duplicate document {doc_id}")
            seen.add(doc_id)
            replace = self._replaced_fields(item)
            if not any(replace.values()):
                raise PackageInvalid(
                    f"document {doc_id} replaces no field"
                )
            # reviewers 至少两位且不同于提交者（去重后判断）
            reviewers = list(dict.fromkeys(item.get("reviewers") or []))
            if len(reviewers) < 2:
                raise PackageInvalid(
                    f"document {doc_id} needs at least two reviewers"
                )
            if submitter in reviewers:
                raise PackageInvalid(
                    f"document {doc_id} reviewer must differ from submitter"
                )
            self._validate_values(doc_id, item, replace)
        package_id = new_id()
        now = self.clock.time() if created_at is None else created_at

        # 校验与写入放在同一事务：提交时捕获现行修订与快照，并固定改动。
        async with self.db.txn() as c:
            for item in documents:
                doc_id = item["doc_id"]
                doc = await _get_document(c, doc_id)
                # 文档被清除后不能再被新的发布包引用（也不暴露待审值）。
                if doc is None:
                    raise PackageNotFound(f"unknown document {doc_id}")
                if await self._is_purged(c, doc_id):
                    raise PackageConflict(
                        f"document {doc_id} has been purged"
                    )
                if not await _can_read(c, doc_id, submitter):
                    raise PackageForbidden(
                        f"submitter cannot read document {doc_id}"
                    )
                if item["base_rev_id"] != doc["current_rev_id"]:
                    raise PackageConflict(
                        f"base revision for {doc_id} is not current"
                    )
                rev = await _get_revision(c, item["base_rev_id"])
                if rev is None or rev["purged"]:
                    raise PackageConflict(
                        f"base revision for {doc_id} is not available"
                    )
                replace = self._replaced_fields(item)
                snapshot = {
                    SNAPSHOT_COLUMN[field]: _snapshot_value(field, rev)
                    for field in FIELDS
                }
                new = {
                    "new_title": None, "new_body": None, "new_tags_json": None,
                }
                for field in FIELDS:
                    if not replace[field]:
                        continue
                    raw = item[field]
                    new[NEW_COLUMN[field]] = (
                        json.dumps(raw) if field == "tags" else raw
                    )
                await self.db.insert_package_doc(
                    c, package_id, doc_id, item["base_rev_id"],
                    replace, new, snapshot,
                )
                await self.db.insert_package_reviewers(
                    c, package_id, doc_id, item["reviewers"]
                )

            await self.db.insert_package(
                c, package_id, submitter, now
            )
        return await self.package_summary(package_id, submitter)

    @staticmethod
    def _replaced_fields(item: dict[str, Any]) -> dict[str, bool]:
        return {
            field: field in item["provided"] for field in FIELDS
        }

    @staticmethod
    def _validate_values(
        doc_id: str, item: dict[str, Any], replace: dict[str, bool]
    ) -> None:
        for field in FIELDS:
            if not replace[field]:
                continue
            value = item.get(field)
            if field == "tags":
                if not isinstance(value, list) or not all(
                    isinstance(t, str) for t in value
                ):
                    raise PackageInvalid(
                        f"document {doc_id} tags must be a list of strings"
                    )
            elif not isinstance(value, str):
                raise PackageInvalid(
                    f"document {doc_id} {field} must be a string"
                )

    # ------------------------------------------------------------ 审批 ----
    async def approve(self, package_id: str, doc_id: str, user: str) -> dict:
        now = self.clock.time()
        async with self.db.txn() as c:
            pkg = await self.db.get_package(package_id)
            if pkg is None:
                raise PackageNotFound("unknown package")
            if pkg["state"] != "submitted":
                raise PackageConflict("package is no longer under review")
            part = await self.db.get_package_doc(package_id, doc_id)
            if part is None:
                raise PackageNotFound("document not in package")
            if await self._is_purged(c, doc_id):
                raise PackageConflict("document has been purged")
            reviewers = await self.db.package_reviewers(package_id, doc_id)
            if user not in reviewers:
                raise PackageForbidden("not a designated reviewer")
            # 审阅人必须当前仍可读该篇。
            if not await _can_read(c, doc_id, user):
                raise PackageForbidden("reviewer cannot read document")
            await self.db.add_package_approval(
                c, package_id, doc_id, user, now
            )
            approvers = await self.db.package_approvers(package_id, doc_id)
        return {
            "package_id": package_id,
            "doc_id": doc_id,
            "approved_by": sorted(approvers),
            "distinct_approvals": len(approvers),
        }

    # ------------------------------------------------------------ 上线 ----
    async def publish(self, package_id: str, user: str) -> dict:
        now = self.clock.time()
        async with self.db.txn() as c:
            pkg = await self.db.get_package(package_id)
            if pkg is None:
                raise PackageNotFound("unknown package")
            if pkg["submitter"] != user:
                raise PackageForbidden("only the submitter may publish")
            if pkg["state"] == "published":
                # 幂等：重送已成功的上线，不再改动任何文档。
                return await self._summary_locked(package_id)
            if pkg["state"] == "withdrawn":
                raise PackageConflict("package has been withdrawn")

            parts = await self.db.get_package_docs(package_id)
            # 先完成整包校验，任何一篇不满足都整体拒绝（事务内不写入）。
            for part in parts:
                doc_id = part["doc_id"]
                if await self._is_purged(c, doc_id):
                    raise PackageConflict(
                        f"document {doc_id} has been purged"
                    )
                if not await _can_read(c, doc_id, user):
                    raise PackageForbidden(
                        f"submitter can no longer read document {doc_id}"
                    )
                if part["publish_rev_id"] is not None:
                    raise PackageConflict(
                        f"document {doc_id} was already affected by this package"
                    )
                await self._check_approvals(c, package_id, doc_id)
                await self._check_snapshot(c, part)

            # 校验全部通过后逐篇写入；同一事务保证整包可见性。
            for part in parts:
                values: dict[str, Any] = {}
                for field in FIELDS:
                    if part[REPLACE_COLUMN[field]]:
                        values[field] = _typed(field, part[NEW_COLUMN[field]])
                rev_id = await self.docs.set_doc_fields_in_txn(
                    c, part["doc_id"], values, now, package_id=package_id,
                )
                await c.execute(
                    "UPDATE package_docs SET publish_rev_id=? "
                    "WHERE package_id=? AND doc_id=?",
                    (rev_id, package_id, part["doc_id"]),
                )
            await self.db.set_package_state(
                c, package_id, "published", published_at=now
            )
            return await self._summary_locked(package_id)

    async def _check_approvals(
        self, c: Any, package_id: str, doc_id: str
    ) -> None:
        reviewers = await self.db.package_reviewers(package_id, doc_id)
        approvers = await self.db.package_approvers(package_id, doc_id)
        valid = [
            u for u in approvers
            if u in reviewers and await _can_read(c, doc_id, u)
        ]
        if len(set(valid)) < 2:
            raise PackageConflict(
                f"document {doc_id} needs two current reviewer approvals"
            )

    async def _check_snapshot(self, c: Any, part: Any) -> None:
        doc_id = part["doc_id"]
        doc = await _get_document(c, doc_id)
        if doc is None:
            raise PackageNotFound(f"unknown document {doc_id}")
        rev = await _get_revision(c, doc["current_rev_id"])
        if rev is None or rev["purged"]:
            raise PackageConflict(f"document {doc_id} has no readable revision")
        for field in FIELDS:
            if not part[REPLACE_COLUMN[field]]:
                continue
            current = _snapshot_value(field, rev)
            expected = part[SNAPSHOT_COLUMN[field]]
            if field == "tags":
                same = _tags_set(current) == _tags_set(expected)
            else:
                same = current == expected
            if not same:
                raise PackageConflict(
                    f"document {doc_id} field {field} changed since submission"
                )

    # ------------------------------------------------------------ 撤回 ----
    async def withdraw(self, package_id: str, user: str) -> dict:
        now = self.clock.time()
        async with self.db.txn() as c:
            pkg = await self.db.get_package(package_id)
            if pkg is None:
                raise PackageNotFound("unknown package")
            if pkg["submitter"] != user:
                raise PackageForbidden("only the submitter may withdraw")
            if pkg["state"] == "withdrawn":
                # 幂等：重送已成功的撤回，不再改动任何文档。
                return await self._summary_locked(package_id)
            if pkg["state"] != "published":
                raise PackageConflict("package has not been published")

            parts = await self.db.get_package_docs(package_id)
            for part in parts:
                doc_id = part["doc_id"]
                if await self._is_purged(c, doc_id):
                    raise PackageConflict(
                        f"document {doc_id} has been purged"
                    )
                if not await _can_read(c, doc_id, user):
                    raise PackageForbidden(
                        f"submitter can no longer read document {doc_id}"
                    )

            for part in parts:
                await self._withdraw_doc(c, part, now)
            await self.db.set_package_state(
                c, package_id, "withdrawn", withdrawn_at=now
            )
            return await self._summary_locked(package_id)

    async def _withdraw_doc(self, c: Any, part: Any, now: float) -> None:
        """按字段取消该包自己的改动。

        只有"现值的最后一笔**由显式写入**产生的有效事件来自该包"时才回退；
        若后来有人在普通写入里写入了同字段（即使值恰好相同），或该字段当前
        可见值本就由普通写入提供，则保留现值。回退时把该包事件置为无效，
        取最近一笔仍有效的显式写入值；更早没有显式写入则用上线前修订值。
        恢复值只在本事务内用于构造新修订，不额外保存正文副本。
        """
        package_id = part["package_id"]
        doc_id = part["doc_id"]
        restored: dict[str, Any] = {}
        provenance: dict[str, tuple[str, Optional[str]]] = {}
        for field in FIELDS:
            if not part[REPLACE_COLUMN[field]]:
                continue
            latest = await self.db.latest_effective_event(doc_id, field)
            # 现值最后一笔有效写入必须就是该包；若之后有普通写入覆盖了
            # 同字段（即使值相同），则保留后来写入的值。
            from_this_package = (
                latest is not None
                and latest["source_kind"] == "package"
                and latest["package_id"] == package_id
            )
            # 无论现值是否来自本包，都取消本包的这条写入：被撤回的包
            # 以后不能因其它包撤回而重新成为有效写入。
            await self.db.invalidate_package_events_for_field(
                c, package_id, doc_id, field
            )
            if not from_this_package:
                continue
            prior = await self.db.latest_effective_event(doc_id, field)
            if prior is not None:
                value: Any = _typed(field, prior["value"])
                # 恢复的是谁的写入，就把新写入记在谁名下，保持来源链条。
                provenance[field] = (prior["source_kind"], prior["package_id"])
            else:
                value = await self._pre_publish_value(c, part, field)
                if value is _MISSING:
                    continue
                provenance[field] = ("document", None)
            # 即便回退值与现值相同，也要落一笔显式写入，确保该字段
            # 现值的最后一笔有效写入不再是本包。
            restored[field] = value
        if not restored:
            return
        rev_id = await self.docs.set_doc_fields_in_txn(
            c, doc_id, restored, now, package_id=None,
            source_kind="document", provenance=provenance,
        )
        await c.execute(
            "UPDATE package_docs SET withdraw_rev_id=? "
            "WHERE package_id=? AND doc_id=?",
            (rev_id, package_id, doc_id),
        )

    async def _pre_publish_value(
        self, c: Any, part: Any, field: str
    ) -> Any:
        """没有更早的日志事件时，用上线前一个修订的字段值作为回退值。"""
        if part["publish_rev_id"] is None:
            return _MISSING
        cur = await c.execute(
            "SELECT rev_no FROM revisions WHERE rev_id=?",
            (part["publish_rev_id"],),
        )
        row = await cur.fetchone()
        if row is None:
            return _MISSING
        cur = await c.execute(
            "SELECT * FROM revisions WHERE doc_id=? AND rev_no<? "
            "ORDER BY rev_no DESC LIMIT 1",
            (part["doc_id"], row["rev_no"]),
        )
        prev = await cur.fetchone()
        if prev is None:
            return _MISSING
        raw = _snapshot_value(field, prev)
        return _typed(field, raw)

    # ------------------------------------------------------------ 读取 ----
    async def _is_purged(self, c: Any, doc_id: str) -> bool:
        cur = await c.execute(
            "SELECT 1 FROM purge_events WHERE doc_id=?", (doc_id,)
        )
        return await cur.fetchone() is not None

    async def pending_view(self, package_id: str, user: str) -> dict:
        """待审内容视图：仅提交者与该篇指定审阅人，且须仍有该篇读权。"""
        pkg = await self.db.get_package(package_id)
        if pkg is None:
            raise PackageNotFound("unknown package")
        parts = await self.db.get_package_docs(package_id)
        submitted = pkg["state"] == "submitted"

        involved = pkg["submitter"] == user
        if not involved:
            for part in parts:
                reviewers = await self.db.package_reviewers(
                    package_id, part["doc_id"]
                )
                if user in reviewers:
                    involved = True
                    break
        if not involved:
            raise PackageForbidden("not allowed to view this package")

        docs = []
        for part in parts:
            doc_id = part["doc_id"]
            reviewers = await self.db.package_reviewers(package_id, doc_id)
            if pkg["submitter"] != user and user not in reviewers:
                continue
            # 任何一方都必须当前仍可读该篇才可见待审内容。
            if not await self.db.can_read(doc_id, user):
                continue
            if await self.db.get_document(doc_id) is None:
                continue
            if await self.db.get_purge(doc_id) is not None:
                continue
            approvers = await self.db.package_approvers(package_id, doc_id)
            replace = [f for f in FIELDS if part[REPLACE_COLUMN[f]]]
            entry: dict[str, Any] = {
                "doc_id": doc_id,
                "base_rev_id": part["base_rev_id"],
                "replace_fields": replace,
                "reviewers": sorted(reviewers),
                "approved_by": sorted(approvers),
                "my_approval": user in approvers,
                "publish_rev_id": part["publish_rev_id"],
                "withdraw_rev_id": part["withdraw_rev_id"],
                "pending": None,
            }
            # 待审内容只在包仍处于待审状态、且读权仍在时返回；
            # 上线/撤回后不再暴露任何待审新值。
            if submitted:
                present = {
                    field: _typed(field, part[NEW_COLUMN[field]])
                    for field in replace
                    if part[NEW_COLUMN[field]] is not None
                }
                # 合并预览只取提交时的值；文档若已被清除，上面已跳过整篇。
                merged = {"title": present.get("title", part["snap_title"]),
                          "body": present.get("body", part["snap_body"])}
                if "tags" in present:
                    merged["tags"] = present["tags"]
                else:
                    merged["tags"] = _typed("tags", part["snap_tags_json"])
                entry["pending"] = {"fields": present, "merged": merged}
            docs.append(entry)
        if not docs:
            raise PackageForbidden("no documents visible to this user")

        return {
            "package_id": package_id,
            "state": pkg["state"],
            "submitter": pkg["submitter"],
            "created_at": pkg["created_at"],
            "published_at": pkg["published_at"],
            "withdrawn_at": pkg["withdrawn_at"],
            "documents": docs,
        }

    async def package_summary(self, package_id: str, user: str) -> dict:
        async with self.db.txn() as c:
            return await self._summary_locked(package_id)

    async def _summary_locked(self, package_id: str) -> dict:
        pkg = await self.db.get_package(package_id)
        if pkg is None:
            raise PackageNotFound("unknown package")
        parts = await self.db.get_package_docs(package_id)
        docs = []
        for part in parts:
            doc_id = part["doc_id"]
            reviewers = await self.db.package_reviewers(package_id, doc_id)
            approvers = await self.db.package_approvers(package_id, doc_id)
            docs.append({
                "doc_id": doc_id,
                "base_rev_id": part["base_rev_id"],
                "replace_fields": [
                    f for f in FIELDS if part[REPLACE_COLUMN[f]]
                ],
                "reviewers": sorted(reviewers),
                "approved_by": sorted(approvers),
                "publish_rev_id": part["publish_rev_id"],
                "withdraw_rev_id": part["withdraw_rev_id"],
            })
        return {
            "package_id": package_id,
            "state": pkg["state"],
            "submitter": pkg["submitter"],
            "created_at": pkg["created_at"],
            "published_at": pkg["published_at"],
            "withdrawn_at": pkg["withdrawn_at"],
            "documents": docs,
        }

    async def list_for_user(self, user: str) -> list[dict]:
        """列出与用户相关的包（提交者看自己的，审阅人看分配给自己的）。"""
        rows = await self.db.list_packages_for_reviewer(user)
        cur = await self.db.conn.execute(
            "SELECT * FROM packages WHERE submitter=? "
            "ORDER BY created_at, package_id",
            (user,),
        )
        rows += list(await cur.fetchall())
        seen: set[str] = set()
        out = []
        for row in rows:
            pid = row["package_id"]
            if pid in seen:
                continue
            seen.add(pid)
            try:
                summary = await self._summary_locked(pid)
            except PackageNotFound:
                continue
            out.append(summary)
        return out


_MISSING = object()
