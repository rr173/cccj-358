"""文档写入服务：修订版本、标签、读权集合与 trigram 索引维护。

每次 upsert 都产生一行新 revision，旧 revision 保留给已经开始的搜索会话；
文档的 current_rev_id 指向最新修订。已经被清除的文档拒绝再改，防止清除
标记被新正文悄悄覆盖。
"""
from __future__ import annotations

import json
from typing import Iterable, Optional

from .clock import ManualClock
from .db import DB, new_id
from .indexing import trigrams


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
            if readers is not None:
                await self.db.replace_readers(c, doc_id, readers, now)

        return {"doc_id": doc_id, "rev_id": rev_id, "rev_no": rev_no}

    async def get_doc(self, doc_id: str, user: str) -> Optional[dict]:
        doc = await self.db.get_document(doc_id)
        if doc is None:
            return None
        if not await self.db.can_read(doc_id, user):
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
        return await self.db.revoke(doc_id, users)
