"""SQLite 持久化层。

所有必须跨重启存活的状态都在这里：文档与修订、读权集合、trigram 索引、
搜索会话与快照候选、清除标记。在读租约（HTTP 响应持有）只存在于内存，
进程死亡即消失——重启后没有未完成响应，因此清除在重启后只受持久化的
purge_events 约束。

写事务统一走 ``DB.txn()``（``BEGIN IMMEDIATE`` + asyncio 锁），
避免单个 aiosqlite 连接上多个协程的事务语句交错。
"""
from __future__ import annotations

import asyncio
import json
import sqlite3
import uuid
from contextlib import asynccontextmanager
from typing import Any, AsyncIterator, Iterable, Optional

import aiosqlite

SCHEMA = """
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS documents (
    doc_id         TEXT PRIMARY KEY,
    current_rev_id TEXT,
    created_at     REAL NOT NULL,
    updated_at     REAL NOT NULL
);

-- 修订保存搜索会话需要继续读取的旧正文。清除后 title/body/tags_json 置 NULL，
-- 行本身与 purged=1 标记保留（"元数据可保留清除标记"）。
CREATE TABLE IF NOT EXISTS revisions (
    rev_id    TEXT PRIMARY KEY,
    doc_id    TEXT NOT NULL,
    rev_no    INTEGER NOT NULL,
    title     TEXT,
    tags_json TEXT,
    body      TEXT,
    purged    INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    UNIQUE(doc_id, rev_no)
);
CREATE INDEX IF NOT EXISTS idx_revisions_doc ON revisions(doc_id);

-- 当前读权集合：行存在 = 该用户可读。撤权即 DELETE，重新授权即 UPSERT。
CREATE TABLE IF NOT EXISTS readers (
    doc_id     TEXT NOT NULL,
    user       TEXT NOT NULL,
    granted_at REAL NOT NULL,
    PRIMARY KEY(doc_id, user)
);
CREATE INDEX IF NOT EXISTS idx_readers_user ON readers(user);

-- 每个修订一份 trigram（小写），用于子串候选。清除时随正文一起删除。
CREATE TABLE IF NOT EXISTS rev_trigram (
    rev_id  TEXT NOT NULL,
    trigram TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_trigram ON rev_trigram(trigram);
CREATE INDEX IF NOT EXISTS idx_trigram_rev ON rev_trigram(rev_id);

CREATE TABLE IF NOT EXISTS sessions (
    session_id    TEXT PRIMARY KEY,
    "user"        TEXT NOT NULL,
    query         TEXT NOT NULL,
    tags_json     TEXT NOT NULL,
    page_size     INTEGER NOT NULL,
    created_clock REAL NOT NULL,
    expires_clock REAL NOT NULL,
    closed        INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS idx_sessions_user ON sessions("user");

-- 会话启动时固化的候选与排序，position 从 0 开始，游标只暴露 position。
CREATE TABLE IF NOT EXISTS session_candidates (
    session_id TEXT NOT NULL,
    position   INTEGER NOT NULL,
    doc_id     TEXT NOT NULL,
    rev_id     TEXT NOT NULL,
    score      INTEGER NOT NULL,
    PRIMARY KEY(session_id, position)
);

CREATE TABLE IF NOT EXISTS purge_events (
    doc_id     TEXT PRIMARY KEY,
    purge_id   TEXT NOT NULL,
    purged_at  REAL NOT NULL
);

-- ---------------------------------------------------------------- 发布包 ----
-- 一个发布包要么处于 submitted（待审）、published（已上线）或 withdrawn
-- （已撤回）。状态只前进，重送已成功上线/撤回请求是幂等的。
CREATE TABLE IF NOT EXISTS packages (
    package_id   TEXT PRIMARY KEY,
    submitter    TEXT NOT NULL,
    state        TEXT NOT NULL,
    created_at   REAL NOT NULL,
    published_at REAL,
    withdrawn_at REAL
);
CREATE INDEX IF NOT EXISTS idx_packages_submitter ON packages(submitter);

-- 每个包逐篇的固定改动。replace_* 区分"省略"与"替换为空值"：
-- replace_title=0 表示标题不纳入本包改动。
-- snap_* 保存提交时刻被替换字段的现值，供上线时逐篇比较。
CREATE TABLE IF NOT EXISTS package_docs (
    package_id      TEXT NOT NULL,
    doc_id          TEXT NOT NULL,
    base_rev_id     TEXT NOT NULL,
    replace_title   INTEGER NOT NULL DEFAULT 0,
    replace_body    INTEGER NOT NULL DEFAULT 0,
    replace_tags    INTEGER NOT NULL DEFAULT 0,
    new_title       TEXT,
    new_body        TEXT,
    new_tags_json   TEXT,
    snap_title      TEXT,
    snap_body       TEXT,
    snap_tags_json  TEXT,
    publish_rev_id  TEXT,
    withdraw_rev_id TEXT,
    PRIMARY KEY(package_id, doc_id)
);
CREATE INDEX IF NOT EXISTS idx_package_docs_doc ON package_docs(doc_id);

CREATE TABLE IF NOT EXISTS package_reviewers (
    package_id TEXT NOT NULL,
    doc_id     TEXT NOT NULL,
    user       TEXT NOT NULL,
    PRIMARY KEY(package_id, doc_id, user)
);
CREATE INDEX IF NOT EXISTS idx_package_reviewers_user ON package_reviewers(user);

CREATE TABLE IF NOT EXISTS package_approvals (
    package_id  TEXT NOT NULL,
    doc_id      TEXT NOT NULL,
    user        TEXT NOT NULL,
    approved_at REAL NOT NULL,
    PRIMARY KEY(package_id, doc_id, user)
);

-- 逐字段的写入事件日志。每次普通文档写入为三个字段各记一条；发布包上线
-- 只为被替换的字段记事件。source_kind 取 document（普通写入）或 package
-- （包上线）；撤回回退的那笔写入会沿用被恢复事件的来源标记，使"最后一笔
-- 写入来自谁"的链条可追踪。序号最大的有效事件即该字段现值的最后一笔写入；
-- 撤回一个包即把该包的事件置为无效，再恢复到最近一笔仍有效的写入。
-- value 对 tags 存 JSON 数组，对 title/body 存原文。清除文档时把
-- value 置 NULL 并置 effective=0（不再保留任何可用于撤回的旧内容）。
CREATE TABLE IF NOT EXISTS field_events (
    seq         INTEGER PRIMARY KEY AUTOINCREMENT,
    doc_id      TEXT NOT NULL,
    field       TEXT NOT NULL,
    value       TEXT,
    source_kind TEXT NOT NULL,
    package_id  TEXT,
    effective   INTEGER NOT NULL DEFAULT 1,
    created_at  REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_field_events_doc ON field_events(doc_id, field, effective, seq);
CREATE INDEX IF NOT EXISTS idx_field_events_package ON field_events(package_id);
"""


def new_id() -> str:
    return uuid.uuid4().hex


class DB:
    """封装 aiosqlite 连接与写锁。"""

    def __init__(self, conn: aiosqlite.Connection) -> None:
        self.conn = conn
        self._write_lock: Optional[Any] = None

    @classmethod
    async def open(cls, path: str) -> "DB":
        conn = await aiosqlite.connect(path)
        conn.row_factory = aiosqlite.Row
        # WAL：读不阻塞写；同一连接上的写串行由 write_lock 保证。
        await conn.execute("PRAGMA journal_mode=WAL")
        await conn.execute("PRAGMA foreign_keys=ON")
        await conn.execute("PRAGMA synchronous=NORMAL")
        db = cls(conn)
        db._write_lock = asyncio.Lock()
        await db.init()
        return db

    async def close(self) -> None:
        await self.conn.close()

    async def init(self) -> None:
        await self.conn.executescript(SCHEMA)
        await self.conn.commit()

    @asynccontextmanager
    async def txn(self) -> AsyncIterator[aiosqlite.Connection]:
        """串行化的立即写事务。"""
        assert self._write_lock is not None
        async with self._write_lock:
            await self.conn.execute("BEGIN IMMEDIATE")
            try:
                yield self.conn
                await self.conn.commit()
            except BaseException:
                await self.conn.rollback()
                raise

    # ---- meta -----------------------------------------------------------
    async def get_meta(self, key: str) -> Optional[str]:
        cur = await self.conn.execute(
            "SELECT value FROM meta WHERE key=?", (key,)
        )
        row = await cur.fetchone()
        return None if row is None else row["value"]

    async def set_meta(self, key: str, value: str) -> None:
        async with self.txn() as c:
            await c.execute(
                "INSERT INTO meta(key, value) VALUES(?, ?) "
                "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                (key, value),
            )

    # ---- 文档与修订 ------------------------------------------------------
    async def get_document(self, doc_id: str) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM documents WHERE doc_id=?", (doc_id,)
        )
        return await cur.fetchone()

    async def next_rev_no(self, doc_id: str) -> int:
        cur = await self.conn.execute(
            "SELECT COALESCE(MAX(rev_no), 0) AS m FROM revisions WHERE doc_id=?",
            (doc_id,),
        )
        row = await cur.fetchone()
        return int(row["m"]) + 1

    async def get_revision(self, rev_id: str) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM revisions WHERE rev_id=?", (rev_id,)
        )
        return await cur.fetchone()

    async def list_current_revisions(self) -> list[aiosqlite.Row]:
        """重启恢复时重建内存 trigram 候选所需的全部现行修订。"""
        cur = await self.conn.execute(
            "SELECT r.* FROM revisions r JOIN documents d "
            "ON d.current_rev_id = r.rev_id WHERE r.purged=0"
        )
        return list(await cur.fetchall())

    async def replace_readers(
        self, c: aiosqlite.Connection, doc_id: str,
        users: Iterable[str], now: float,
    ) -> None:
        await c.execute("DELETE FROM readers WHERE doc_id=?", (doc_id,))
        await c.executemany(
            "INSERT INTO readers(doc_id, user, granted_at) VALUES(?, ?, ?)",
            [(doc_id, u, now) for u in dict.fromkeys(users)],
        )

    async def grant(self, doc_id: str, users: Iterable[str], now: float) -> int:
        async with self.txn() as c:
            n = 0
            for u in dict.fromkeys(users):
                await c.execute(
                    "INSERT INTO readers(doc_id, user, granted_at) VALUES(?, ?, ?) "
                    "ON CONFLICT(doc_id, user) DO UPDATE SET granted_at=excluded.granted_at",
                    (doc_id, u, now),
                )
                n += 1
            return n

    async def revoke(self, doc_id: str, users: Iterable[str]) -> int:
        async with self.txn() as c:
            n = 0
            for u in users:
                cur = await c.execute(
                    "DELETE FROM readers WHERE doc_id=? AND user=?", (doc_id, u)
                )
                n += cur.rowcount
            return n

    async def can_read(self, doc_id: str, user: str) -> bool:
        """当前读权（每次返回内容前都要重新检查）。"""
        cur = await self.conn.execute(
            "SELECT 1 FROM readers WHERE doc_id=? AND user=? LIMIT 1",
            (doc_id, user),
        )
        return await cur.fetchone() is not None

    async def readable_docs(self, user: str) -> set[str]:
        cur = await self.conn.execute(
            "SELECT doc_id FROM readers WHERE user=?", (user,)
        )
        return {row["doc_id"] for row in await cur.fetchall()}

    # ---- trigram ---------------------------------------------------------
    async def add_trigrams(
        self, c: aiosqlite.Connection, rev_id: str, grams: Iterable[str]
    ) -> None:
        await c.executemany(
            "INSERT INTO rev_trigram(rev_id, trigram) VALUES(?, ?)",
            [(rev_id, g) for g in grams],
        )

    async def delete_trigrams_for_doc(
        self, c: aiosqlite.Connection, doc_id: str
    ) -> None:
        await c.execute(
            "DELETE FROM rev_trigram WHERE rev_id IN "
            "(SELECT rev_id FROM revisions WHERE doc_id=?)",
            (doc_id,),
        )

    async def trigram_candidate_revs(self, grams: list[str]) -> set[str]:
        """拥有全部给定 gram 的修订集合；grams 为空时返回空集（调用方全表扫）。"""
        if not grams:
            return set()
        placeholders = ",".join("?" for _ in grams)
        cur = await self.conn.execute(
            f"SELECT rev_id FROM rev_trigram WHERE trigram IN ({placeholders}) "
            f"GROUP BY rev_id HAVING COUNT(DISTINCT trigram)=?",
            (*grams, len(grams)),
        )
        return {row["rev_id"] for row in await cur.fetchall()}

    # ---- 会话 ------------------------------------------------------------
    async def insert_session(
        self, c: aiosqlite.Connection, session_id: str, user: str,
        query: str, tags: list[str], page_size: int,
        created_clock: float, expires_clock: float,
    ) -> None:
        await c.execute(
            'INSERT INTO sessions(session_id, "user", query, tags_json, page_size,'
            " created_clock, expires_clock) VALUES(?,?,?,?,?,?,?)",
            (session_id, user, query, json.dumps(tags), page_size,
             created_clock, expires_clock),
        )

    async def get_session(self, session_id: str) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM sessions WHERE session_id=?", (session_id,)
        )
        return await cur.fetchone()

    async def insert_candidates(
        self, c: aiosqlite.Connection,
        session_id: str, candidates: list[tuple[int, str, str, int]],
    ) -> None:
        await c.executemany(
            "INSERT INTO session_candidates(session_id, position, doc_id, rev_id, score)"
            " VALUES(?,?,?,?,?)",
            [(session_id, pos, doc_id, rev_id, score)
             for pos, doc_id, rev_id, score in candidates],
        )

    async def get_candidates_from(
        self, session_id: str, start_pos: int, limit: int
    ) -> list[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM session_candidates WHERE session_id=? AND position>=? "
            "ORDER BY position LIMIT ?",
            (session_id, start_pos, limit),
        )
        return list(await cur.fetchall())

    async def expire_sessions(self, now_clock: float) -> list[str]:
        """把时钟意义上过期的会话连同候选行删除，返回受影响会话 id。

        仍有在读响应的修订由内存租约在 GC 阶段保护，候选行删除不影响
        已经构造好的在途响应。
        """
        async with self.txn() as c:
            cur = await c.execute(
                "SELECT session_id FROM sessions "
                "WHERE closed=0 AND expires_clock<=?",
                (now_clock,),
            )
            ids = [r["session_id"] for r in await cur.fetchall()]
            for sid in ids:
                await self.delete_session_rows(c, sid)
            return ids

    async def delete_session_rows(self, c: sqlite3.Connection, session_id: str) -> None:
        await c.execute(
            "DELETE FROM session_candidates WHERE session_id=?", (session_id,)
        )
        await c.execute("DELETE FROM sessions WHERE session_id=?", (session_id,))

    # ---- 发布包 -----------------------------------------------------------
    async def insert_package(
        self, c: aiosqlite.Connection, package_id: str, submitter: str,
        now: float,
    ) -> None:
        await c.execute(
            "INSERT INTO packages(package_id, submitter, state, created_at)"
            " VALUES(?,?, 'submitted', ?)",
            (package_id, submitter, now),
        )

    async def insert_package_doc(
        self, c: aiosqlite.Connection, package_id: str, doc_id: str,
        base_rev_id: str, replace: dict[str, bool],
        new: dict[str, Optional[str]],
        snapshot: dict[str, Optional[str]],
    ) -> None:
        await c.execute(
            "INSERT INTO package_docs(package_id, doc_id, base_rev_id,"
            " replace_title, replace_body, replace_tags,"
            " new_title, new_body, new_tags_json,"
            " snap_title, snap_body, snap_tags_json)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?)",
            (
                package_id, doc_id, base_rev_id,
                int(replace["title"]), int(replace["body"]), int(replace["tags"]),
                new["new_title"], new["new_body"], new["new_tags_json"],
                snapshot["snap_title"], snapshot["snap_body"],
                snapshot["snap_tags_json"],
            ),
        )

    async def insert_package_reviewers(
        self, c: aiosqlite.Connection, package_id: str, doc_id: str,
        users: Iterable[str],
    ) -> None:
        await c.executemany(
            "INSERT INTO package_reviewers(package_id, doc_id, user) VALUES(?,?,?)",
            [(package_id, doc_id, u) for u in dict.fromkeys(users)],
        )

    async def get_package(self, package_id: str) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM packages WHERE package_id=?", (package_id,)
        )
        return await cur.fetchone()

    async def get_package_docs(self, package_id: str) -> list[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM package_docs WHERE package_id=? ORDER BY doc_id",
            (package_id,),
        )
        return list(await cur.fetchall())

    async def get_package_doc(
        self, package_id: str, doc_id: str
    ) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM package_docs WHERE package_id=? AND doc_id=?",
            (package_id, doc_id),
        )
        return await cur.fetchone()

    async def list_packages_for_reviewer(
        self, user: str
    ) -> list[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT DISTINCT p.* FROM packages p JOIN package_reviewers r "
            "ON r.package_id=p.package_id WHERE r.user=? "
            "ORDER BY p.created_at, p.package_id",
            (user,),
        )
        return list(await cur.fetchall())

    async def package_reviewers(
        self, package_id: str, doc_id: str
    ) -> set[str]:
        cur = await self.conn.execute(
            "SELECT user FROM package_reviewers WHERE package_id=? AND doc_id=?",
            (package_id, doc_id),
        )
        return {r["user"] for r in await cur.fetchall()}

    async def package_approvers(
        self, package_id: str, doc_id: str
    ) -> set[str]:
        cur = await self.conn.execute(
            "SELECT user FROM package_approvals WHERE package_id=? AND doc_id=?",
            (package_id, doc_id),
        )
        return {r["user"] for r in await cur.fetchall()}

    async def add_package_approval(
        self, c: aiosqlite.Connection, package_id: str, doc_id: str,
        user: str, now: float,
    ) -> None:
        await c.execute(
            "INSERT INTO package_approvals(package_id, doc_id, user, approved_at)"
            " VALUES(?,?,?,?) ON CONFLICT(package_id, doc_id, user)"
            " DO UPDATE SET approved_at=excluded.approved_at",
            (package_id, doc_id, user, now),
        )

    async def set_package_state(
        self, c: aiosqlite.Connection, package_id: str, state: str,
        *, published_at: Optional[float] = None,
        withdrawn_at: Optional[float] = None,
    ) -> None:
        await c.execute(
            "UPDATE packages SET state=?,"
            " published_at=COALESCE(?, published_at),"
            " withdrawn_at=COALESCE(?, withdrawn_at) WHERE package_id=?",
            (state, published_at, withdrawn_at, package_id),
        )

    # ---- 字段事件 ---------------------------------------------------------
    async def append_field_event(
        self, c: aiosqlite.Connection, doc_id: str, field: str,
        value: Optional[str], source_kind: str, now: float,
        *, package_id: Optional[str] = None, effective: bool = True,
    ) -> None:
        await c.execute(
            "INSERT INTO field_events(doc_id, field, value, source_kind,"
            " package_id, effective, created_at) VALUES(?,?,?,?,?,?,?)",
            (doc_id, field, value, source_kind, package_id,
             int(effective), now),
        )

    async def invalidate_package_events_for_field(
        self, c: aiosqlite.Connection, package_id: str, doc_id: str,
        field: str,
    ) -> int:
        cur = await c.execute(
            "UPDATE field_events SET effective=0 "
            "WHERE package_id=? AND doc_id=? AND field=? AND effective=1",
            (package_id, doc_id, field),
        )
        return cur.rowcount

    async def latest_effective_event(
        self, doc_id: str, field: str
    ) -> Optional[aiosqlite.Row]:
        """字段现值对应的最后一笔有效写入事件。"""
        cur = await self.conn.execute(
            "SELECT * FROM field_events WHERE doc_id=? AND field=? AND effective=1 "
            "ORDER BY seq DESC LIMIT 1",
            (doc_id, field),
        )
        return await cur.fetchone()

    async def blank_field_events(
        self, c: aiosqlite.Connection, doc_id: str
    ) -> None:
        """清除文档：抹掉事件里的旧值并全部置为无效，不再可用于撤回。"""
        await c.execute(
            "UPDATE field_events SET value=NULL, effective=0 WHERE doc_id=?",
            (doc_id,),
        )

    # ---- 清除 -------------------------------------------------------------
    async def get_purge(self, doc_id: str) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM purge_events WHERE doc_id=?", (doc_id,)
        )
        return await cur.fetchone()

    async def list_purged_docs(self) -> set[str]:
        cur = await self.conn.execute("SELECT doc_id FROM purge_events")
        return {r["doc_id"] for r in await cur.fetchall()}
