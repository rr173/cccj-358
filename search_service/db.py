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

    # ---- 清除 -------------------------------------------------------------
    async def get_purge(self, doc_id: str) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM purge_events WHERE doc_id=?", (doc_id,)
        )
        return await cur.fetchone()

    async def list_purged_docs(self) -> set[str]:
        cur = await self.conn.execute("SELECT doc_id FROM purge_events")
        return {r["doc_id"] for r in await cur.fetchall()}
