"""文档写入服务：修订版本、标签、读权集合与 trigram 索引维护。

每次 upsert 都产生一行新 revision，旧 revision 保留给已经开始的搜索会话；
文档的 current_rev_id 指向最新修订。已经被清除的文档拒绝再改，防止清除
标记被新正文悄悄覆盖。
"""
from __future__ import annotations

import json
from typing import Any, Iterable, Optional

from .clock import ManualClock
from .db import DB, new_id
from .indexing import trigrams
from .training import invalidate_on_revision_change

FIELDS = ("title", "body", "tags")
_FIELD_COLUMN = {"title": "title", "body": "body", "tags": "tags_json"}


def journal_value(field: str, value: Any) -> str:
    return json.dumps(value) if field == "tags" else value


class DocumentService:
    def __init__(self, db: DB, clock: ManualClock) -> None:
        self.db = db
        self.clock = clock

    async def upsert_doc(
        self,
        doc_id: str,
        title: str,
        body: str,
        tags: list[str],
        readers: Optional[list[str]] = None,
    ) -> dict:
        now = self.clock.time()
        existing = await self.db.get_document(doc_id)
        if existing is not None and await self.db.get_purge(doc_id) is not None:
            raise ValueError("document has been purged; create a new document id")

        rev_id = new_id()
        rev_no = 1 if existing is None else await self.db.next_rev_no(doc_id)
        grams = trigrams(f"{title}\n{body}")

        async with self.db.txn() as c:
            await c.execute(
                "INSERT INTO revisions(rev_id, doc_id, rev_no, title, tags_json,"
                " body, purged, created_at) VALUES(?,?,?,?,?,?,0,?)",
                (rev_id, doc_id, rev_no, title, json.dumps(tags), body, now),
            )
            await self.db.add_trigrams(c, rev_id, grams)
            if existing is None:
                await c.execute(
                    "INSERT INTO documents(doc_id, current_rev_id, created_at, updated_at)"
                    " VALUES(?,?,?,?)",
                    (doc_id, rev_id, now, now),
                )
            else:
                await c.execute(
                    "UPDATE documents SET current_rev_id=?, updated_at=? WHERE doc_id=?",
                    (rev_id, now, doc_id),
                )
                # 现行修订更换：签到旧修订上的签收全部永久失效（同一事务）。
                await invalidate_on_revision_change(
                    self.db, c, doc_id, rev_id, now
                )
            if readers is not None:
                async def _on_removed(
                    conn: Any, removed_doc_id: str, user: str, when: float
                ) -> None:
                    # 整组替换中失去读权的用户：其在该文档上的签收永久失效。
                    await self.db.invalidate_acks_for_reader(
                        conn, removed_doc_id, user, when,
                        "reader lost access on replace",
                    )

                await self.db.replace_readers(
                    c, doc_id, readers, now, on_removed=_on_removed
                )
            # 普通写入每次都为三个字段提供现值：逐字段记一条日志事件，
            # 使发布包撤回能"保留后来写入的值"并正确回退到有效历史。
            for field, value in (
                ("title", title), ("body", body), ("tags", tags)
            ):
                await self.db.append_field_event(
                    c, doc_id, field, journal_value(field, value),
                    "document", now,
                )

        return {"doc_id": doc_id, "rev_id": rev_id, "rev_no": rev_no}

    async def set_doc_fields_in_txn(
        self, c: Any, doc_id: str, values: dict[str, Any], now: float,
        *, package_id: Optional[str],
        source_kind: str = "package",
        provenance: Optional[dict[str, tuple[str, Optional[str]]]] = None,
    ) -> str:
        """在调用方的写事务内，把指定字段替换成新值并生成新修订。

        ``values`` 只包含要替换的字段（title/body/tags）。未给出的字段沿用
        上线当时当前修订的值。同一事务内完成快照比较、修订插入、现行指针
        更新与 trigram 替换，因此上线要么整包可见，要么完全不可见。

        ``provenance`` 可按字段覆盖写入事件的来源（``(source_kind,
        package_id)``）：撤回回退时用被恢复事件的来源标记新写入，使"最后
        一笔有效写入来自哪个写者"的链条保持可追踪。
        """
        doc = await c.execute(
            "SELECT * FROM documents WHERE doc_id=?", (doc_id,)
        )
        doc = await doc.fetchone()
        if doc is None:
            raise KeyError(doc_id)
        cur = await c.execute(
            "SELECT * FROM revisions WHERE rev_id=?", (doc["current_rev_id"],)
        )
        cur_rev = await cur.fetchone()
        if cur_rev is None:
            raise ValueError("document has no current revision")

        def take(field: str) -> Any:
            if field in values:
                return values[field]
            if field == "tags":
                return json.loads(cur_rev["tags_json"] or "[]")
            return cur_rev[_FIELD_COLUMN[field]]

        new_vals = {"title": take("title"), "body": take("body"),
                    "tags": take("tags")}
        rev_id = new_id()
        rev_no = await self.db.next_rev_no(doc_id)
        grams = trigrams(f"{new_vals['title'] or ''}\n{new_vals['body'] or ''}")
        await c.execute(
            "INSERT INTO revisions(rev_id, doc_id, rev_no, title, tags_json,"
            " body, purged, created_at) VALUES(?,?,?,?,?,?,0,?)",
            (rev_id, doc_id, rev_no, new_vals["title"],
             json.dumps(new_vals["tags"]), new_vals["body"], now),
        )
        await self.db.add_trigrams(c, rev_id, grams)
        await c.execute(
            "UPDATE documents SET current_rev_id=?, updated_at=? WHERE doc_id=?",
            (rev_id, now, doc_id),
        )
        # 发布包上线同样更换现行修订：旧修订上的签收永久失效。
        await invalidate_on_revision_change(self.db, c, doc_id, rev_id, now)
        # 被替换的字段各记一条显式写入事件；未替换字段没有写入，沿用的
        # 值不作为写入参与撤回判断（普通写入三个字段都记事件）。
        for field in FIELDS:
            if field not in values:
                continue
            kind, pid = (
                provenance[field] if provenance and field in provenance
                else (source_kind, package_id)
            )
            await self.db.append_field_event(
                c, doc_id, field, journal_value(field, new_vals[field]),
                kind, now, package_id=pid,
            )
        return rev_id

    async def get_doc(self, doc_id: str, user: str) -> Optional[dict]:
        doc = await self.db.get_document(doc_id)
        if doc is None:
            return None
        # 普通读权 ∧（受限资料还须持有对应课程的当前有效资格）。
        if not await self.db.can_access(doc_id, user):
            return None
        rev = await self.db.get_revision(doc["current_rev_id"])
        if rev is None or rev["purged"]:
            return {
                "doc_id": doc_id,
                "rev_id": doc["current_rev_id"],
                "purged": True,
            }
        return {
            "doc_id": doc_id,
            "rev_id": rev["rev_id"],
            "rev_no": rev["rev_no"],
            "title": rev["title"],
            "tags": json.loads(rev["tags_json"] or "[]"),
            "body": rev["body"],
            "purged": False,
        }

    async def grant(self, doc_id: str, users: Iterable[str]) -> int:
        if await self.db.get_document(doc_id) is None:
            raise KeyError(doc_id)
        return await self.db.grant(doc_id, users, self.clock.time())

    async def revoke(self, doc_id: str, users: Iterable[str]) -> int:
        if await self.db.get_document(doc_id) is None:
            raise KeyError(doc_id)
        now = self.clock.time()

        async def _on_revoked(
            c: Any, doc_id_: str, user: str
        ) -> None:
            # 失去读权：该学员在该文档上的签收永久失效（同一事务）。
            await self.db.invalidate_acks_for_reader(
                c, doc_id_, user, now, "reader lost access"
            )

        return await self.db.revoke(doc_id, users, on_revoked=_on_revoked)
