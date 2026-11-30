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

-- ---------------------------------------------------------------- 培训 ----
-- 课程一经开设，学员名单、必修手册与受限资料即固定（没有修改接口）。
-- restricted_doc_id 指向该课程解锁的"受限资料"；同一份资料可被多门课程解锁。
CREATE TABLE IF NOT EXISTS training_courses (
    course_id         TEXT PRIMARY KEY,
    created_by        TEXT NOT NULL,
    restricted_doc_id TEXT NOT NULL,
    created_at        REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_training_courses_restricted
    ON training_courses(restricted_doc_id);

CREATE TABLE IF NOT EXISTS training_course_students (
    course_id TEXT NOT NULL,
    "user"    TEXT NOT NULL,
    PRIMARY KEY(course_id, "user")
);
CREATE INDEX IF NOT EXISTS idx_training_students_user
    ON training_course_students("user");

CREATE TABLE IF NOT EXISTS training_course_manuals (
    course_id TEXT NOT NULL,
    doc_id    TEXT NOT NULL,
    position  INTEGER NOT NULL,
    PRIMARY KEY(course_id, doc_id)
);
CREATE INDEX IF NOT EXISTS idx_training_manuals_doc
    ON training_course_manuals(doc_id);

-- 签收一旦失效就永久失效（invalidated=1），重新签收会插入新行；因此
-- "恢复读权"或"相同内容再次成为现行修订"都不会让旧签收复活。
CREATE TABLE IF NOT EXISTS training_acknowledgements (
    ack_id             TEXT PRIMARY KEY,
    course_id          TEXT NOT NULL,
    doc_id             TEXT NOT NULL,
    "user"             TEXT NOT NULL,
    rev_id             TEXT NOT NULL,
    signed_at          REAL NOT NULL,
    invalidated        INTEGER NOT NULL DEFAULT 0,
    invalidated_at     REAL,
    invalidated_reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_training_acks_lookup
    ON training_acknowledgements(course_id, doc_id, "user", invalidated);
CREATE INDEX IF NOT EXISTS idx_training_acks_doc
    ON training_acknowledgements(doc_id, invalidated);
CREATE INDEX IF NOT EXISTS idx_training_acks_user
    ON training_acknowledgements("user");
-- 同一（课程、手册、学员）至多一条有效签收；竞争签收由唯一索引兜底。
CREATE UNIQUE INDEX IF NOT EXISTS idx_training_acks_active
    ON training_acknowledgements(course_id, doc_id, "user")
    WHERE invalidated=0;

-- 资格编号不可复用：有效资格由"其引用的全部签收仍有效"动态判定。
-- 任何一份签收永久失效后，引用它的资格也永久无效（即使之后补签）。
CREATE TABLE IF NOT EXISTS training_qualifications (
    qual_id   TEXT PRIMARY KEY,
    course_id TEXT NOT NULL,
    "user"    TEXT NOT NULL,
    issued_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_training_quals_lookup
    ON training_qualifications(course_id, "user");
CREATE INDEX IF NOT EXISTS idx_training_quals_user
    ON training_qualifications("user");

CREATE TABLE IF NOT EXISTS training_qualification_acks (
    qual_id TEXT NOT NULL,
    ack_id  TEXT NOT NULL,
    PRIMARY KEY(qual_id, ack_id)
);
CREATE INDEX IF NOT EXISTS idx_training_qual_acks_ack
    ON training_qualification_acks(ack_id);

-- ---------------------------------------------------------------- 协作草稿 ----
-- 草稿从一篇文档"开稿时"的现行正文复制一份基线（base_body），之后与
-- 文档的普通换版完全隔离。草稿自己的修订号是成功编辑的次数（从 0 起）。
-- 修订不复制全文：每次成功编辑只持久化"插入的那段文字 + 在当时的当前稿
-- 中的落点"，完整稿件由基线 + 逐次编辑重放得到（见 drafts.py）。
CREATE TABLE IF NOT EXISTS drafts (
    draft_id    TEXT PRIMARY KEY,
    doc_id      TEXT NOT NULL,
    initiator   TEXT NOT NULL,
    base_rev_id TEXT NOT NULL,
    base_body   TEXT,
    rev_no      INTEGER NOT NULL,
    created_at  REAL NOT NULL,
    closed      INTEGER NOT NULL DEFAULT 0,
    closed_at   REAL,
    -- 文档被彻底清除后置 1 并把 base_body 抹空；此后任何接口都不可访问。
    purged      INTEGER NOT NULL DEFAULT 0,
    purged_at   REAL
);
CREATE INDEX IF NOT EXISTS idx_drafts_doc ON drafts(doc_id);

-- role 取 editor / reviewer。发起人在开稿时同时写入两种角色；名单固定。
CREATE TABLE IF NOT EXISTS draft_participants (
    draft_id TEXT NOT NULL,
    role     TEXT NOT NULL,
    "user"   TEXT NOT NULL,
    position INTEGER NOT NULL,
    PRIMARY KEY(draft_id, role, "user")
);
CREATE INDEX IF NOT EXISTS idx_draft_participants_user
    ON draft_participants("user");

-- 每一次成功编辑一行。seq 即该次编辑产生的草稿修订号（1,2,...）。
-- text 只保存本次插入的文字（删除时为空串），绝不保存整篇正文。
-- applied_start/applied_end 是本次替换在"编辑时当前稿"中的实际落点，
-- 由基线顺序重放即可重建任意历史修订，无需为每个修订复制全文。
CREATE TABLE IF NOT EXISTS draft_edits (
    draft_id      TEXT NOT NULL,
    seq           INTEGER NOT NULL,
    author        TEXT NOT NULL,
    request_id    TEXT NOT NULL,
    basis_rev_no  INTEGER NOT NULL,
    start         INTEGER NOT NULL,
    end           INTEGER NOT NULL,
    text          TEXT,
    applied_start INTEGER NOT NULL,
    applied_end   INTEGER NOT NULL,
    created_at    REAL NOT NULL,
    PRIMARY KEY(draft_id, seq),
    -- 同一参与者、同一草稿内的请求编号唯一，用于幂等重送与参数一致性检查。
    UNIQUE(draft_id, author, request_id)
);
CREATE INDEX IF NOT EXISTS idx_draft_edits_draft ON draft_edits(draft_id, seq);

-- 批注锚在"提交时所依据修订"里选中的原字符上（anchors_json 是一组
-- [来源种类, 来源编号, 起始偏移, 结束偏移] 的区间）。显示时把原字符
-- 映射到当前稿的位置；一旦原字符消失或不再连续，lost=1 永久失去定位，
-- 但讨论文字与结清状态保留。文档清除时 text/anchors_json 一并抹空。
CREATE TABLE IF NOT EXISTS draft_annotations (
    ann_id        TEXT PRIMARY KEY,
    draft_id      TEXT NOT NULL,
    author        TEXT NOT NULL,
    text          TEXT,
    basis_rev_no  INTEGER NOT NULL,
    anchors_json  TEXT,
    created_at    REAL NOT NULL,
    resolved      INTEGER NOT NULL DEFAULT 0,
    resolved_at   REAL,
    lost          INTEGER NOT NULL DEFAULT 0,
    lost_at       REAL
);
CREATE INDEX IF NOT EXISTS idx_draft_annotations_draft
    ON draft_annotations(draft_id);
"""


# 资格有效性：引用的签收集合非空，且其中没有任何一份被永久置为失效。
# 以 ``q`` 为 training_qualifications 的别名。
QUALIFICATION_VALID_SQL = """
    NOT EXISTS (
        SELECT 1 FROM training_qualification_acks qa
        JOIN training_acknowledgements a ON a.ack_id = qa.ack_id
        WHERE qa.qual_id = q.qual_id AND a.invalidated = 1
    )
    AND EXISTS (
        SELECT 1 FROM training_qualification_acks qa
        WHERE qa.qual_id = q.qual_id
    )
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
        users: Iterable[str], now: float, on_removed: Optional[Any] = None,
    ) -> None:
        """整组替换读权。被移出集合的用户在同一事务内通知 ``on_removed``。"""
        new_users = set(dict.fromkeys(users))
        cur = await c.execute(
            "SELECT user FROM readers WHERE doc_id=?", (doc_id,)
        )
        removed = {row["user"] for row in await cur.fetchall()} - new_users
        await c.execute("DELETE FROM readers WHERE doc_id=?", (doc_id,))
        if on_removed is not None:
            for u in sorted(removed):
                await on_removed(c, doc_id, u, now)
        await c.executemany(
            "INSERT INTO readers(doc_id, user, granted_at) VALUES(?, ?, ?)",
            [(doc_id, u, now) for u in new_users],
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

    async def revoke(
        self, doc_id: str, users: Iterable[str],
        on_revoked: Optional[Any] = None,
    ) -> int:
        async with self.txn() as c:
            n = 0
            for u in users:
                cur = await c.execute(
                    "DELETE FROM readers WHERE doc_id=? AND user=?", (doc_id, u)
                )
                n += cur.rowcount
                # 撤权与签收失效在同一写事务内：之后发起的读取/领证请求
                # 不可能观察到"已无权但签收仍有效"的中间状态。
                if cur.rowcount and on_revoked is not None:
                    await on_revoked(c, doc_id, u)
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

    # ---- 培训：查询 -------------------------------------------------------
    @staticmethod
    def _qual_valid_sql(alias: str = "q") -> str:
        return QUALIFICATION_VALID_SQL.replace("q.qual_id", f"{alias}.qual_id")

    async def has_valid_qualification_for_doc(
        self, doc_id: str, user: str, c: Any = None
    ) -> bool:
        conn = self.conn if c is None else c
        cur = await conn.execute(
            "SELECT 1 FROM training_qualifications q "
            "JOIN training_courses tc ON tc.course_id = q.course_id "
            f"WHERE tc.restricted_doc_id = ? AND q.\"user\" = ? AND ("
            + self._qual_valid_sql("q") + ") LIMIT 1",
            (doc_id, user),
        )
        return await cur.fetchone() is not None

    async def restricted_doc_ids(self) -> set[str]:
        cur = await self.conn.execute(
            "SELECT DISTINCT restricted_doc_id FROM training_courses"
        )
        return {row["restricted_doc_id"] for row in await cur.fetchall()}

    async def can_access(self, doc_id: str, user: str, c: Any = None) -> bool:
        """普通读权 ∧（非受限资料 ∨ 持有对应课程的当前有效资格）。

        受限资料不能只靠资格读取——普通读权始终必需；资格也不能替代
        普通授权。非受限文档的判定与原来完全一致。
        """
        conn = self.conn if c is None else c
        cur = await conn.execute(
            "SELECT 1 FROM readers WHERE doc_id=? AND user=? LIMIT 1",
            (doc_id, user),
        )
        if await cur.fetchone() is None:
            return False
        cur = await conn.execute(
            "SELECT 1 FROM training_courses WHERE restricted_doc_id=? LIMIT 1",
            (doc_id,),
        )
        if await cur.fetchone() is None:
            return True
        return await self.has_valid_qualification_for_doc(doc_id, user, c)

    async def accessible_docs(self, user: str) -> set[str]:
        """``readable_docs`` 之上叠加受限资料的资格要求。"""
        readable = await self.readable_docs(user)
        restricted = await self.restricted_doc_ids()
        if not restricted:
            return readable
        allowed = readable - restricted
        for doc_id in readable & restricted:
            if await self.has_valid_qualification_for_doc(doc_id, user):
                allowed.add(doc_id)
        return allowed

    # ---- 培训：课程与名单 -------------------------------------------------
    async def get_course(self, course_id: str) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM training_courses WHERE course_id=?", (course_id,)
        )
        return await cur.fetchone()

    async def list_course_students(self, course_id: str) -> set[str]:
        cur = await self.conn.execute(
            'SELECT "user" FROM training_course_students WHERE course_id=?',
            (course_id,),
        )
        return {row["user"] for row in await cur.fetchall()}

    async def list_course_manuals(self, course_id: str) -> list[str]:
        cur = await self.conn.execute(
            "SELECT doc_id FROM training_course_manuals WHERE course_id=? "
            "ORDER BY position",
            (course_id,),
        )
        return [row["doc_id"] for row in await cur.fetchall()]

    async def courses_for_user(self, user: str) -> list[int | str]:
        cur = await self.conn.execute(
            'SELECT course_id FROM training_course_students '
            'WHERE "user"=? ORDER BY course_id',
            (user,),
        )
        return [row["course_id"] for row in await cur.fetchall()]

    async def courses_for_restricted_doc(self, doc_id: str) -> list[str]:
        cur = await self.conn.execute(
            "SELECT course_id FROM training_courses WHERE restricted_doc_id=? "
            "ORDER BY course_id",
            (doc_id,),
        )
        return [row["course_id"] for row in await cur.fetchall()]

    # ---- 培训：签收与资格 -------------------------------------------------
    async def list_active_acks(
        self, course_id: str, user: str
    ) -> list[aiosqlite.Row]:
        cur = await self.conn.execute(
            'SELECT * FROM training_acknowledgements WHERE course_id=? '
            'AND "user"=? AND invalidated=0 ORDER BY doc_id',
            (course_id, user),
        )
        return list(await cur.fetchall())

    async def list_active_qualifications(
        self, course_id: str, user: str
    ) -> list[aiosqlite.Row]:
        cur = await self.conn.execute(
            'SELECT q.* FROM training_qualifications q '
            'WHERE q.course_id=? AND q."user"=? AND ('
            + self._qual_valid_sql("q") + ") ORDER BY q.issued_at, q.qual_id",
            (course_id, user),
        )
        return list(await cur.fetchall())

    async def get_active_ack_for_doc(
        self, c: aiosqlite.Connection, course_id: str, doc_id: str, user: str
    ) -> Optional[aiosqlite.Row]:
        cur = await c.execute(
            "SELECT * FROM training_acknowledgements WHERE course_id=? "
            'AND doc_id=? AND "user"=? AND invalidated=0',
            (course_id, doc_id, user),
        )
        return await cur.fetchone()

    async def get_active_qualification(
        self, c: aiosqlite.Connection, course_id: str, user: str
    ) -> Optional[aiosqlite.Row]:
        cur = await c.execute(
            'SELECT q.* FROM training_qualifications q '
            'WHERE q.course_id=? AND q."user"=? AND ('
            + self._qual_valid_sql("q") + ") ORDER BY q.issued_at LIMIT 1",
            (course_id, user),
        )
        return await cur.fetchone()

    async def get_qualification(
        self, qual_id: str
    ) -> Optional[aiosqlite.Row]:
        cur = await self.conn.execute(
            "SELECT * FROM training_qualifications WHERE qual_id=?",
            (qual_id,),
        )
        return await cur.fetchone()

    async def qualification_is_valid(self, qual_id: str) -> bool:
        cur = await self.conn.execute(
            "SELECT 1 FROM training_qualifications q WHERE q.qual_id=? AND ("
            + self._qual_valid_sql("q") + ") LIMIT 1",
            (qual_id,),
        )
        return await cur.fetchone() is not None

    async def qualification_ack_ids(self, qual_id: str) -> set[str]:
        cur = await self.conn.execute(
            "SELECT ack_id FROM training_qualification_acks WHERE qual_id=?",
            (qual_id,),
        )
        return {row["ack_id"] for row in await cur.fetchall()}

    # ---- 培训：签收失效 ---------------------------------------------------
    # 失效只写 invalidated=1，行保留在库中；失效的签收不再能支撑任何资格，
    # 重新签收插入新行，资格只能重新领取且编号不会复用。
    @staticmethod
    async def _invalidate_where(
        c: aiosqlite.Connection, where: str, args: tuple, now: float,
        reason: str,
    ) -> int:
        cur = await c.execute(
            "UPDATE training_acknowledgements SET invalidated=1,"
            " invalidated_at=?, invalidated_reason=? "
            f"WHERE invalidated=0 AND ({where})",
            (now, reason, *args),
        )
        return cur.rowcount

    async def invalidate_acks_not_for_rev(
        self, c: aiosqlite.Connection, doc_id: str, rev_id: str,
        now: float, reason: str,
    ) -> int:
        """现行修订更换：所有不是签在这份现行修订上的签收永久失效。"""
        return await self._invalidate_where(
            c, "doc_id=? AND rev_id!=?", (doc_id, rev_id), now, reason
        )

    async def invalidate_acks_for_reader(
        self, c: aiosqlite.Connection, doc_id: str, user: str,
        now: float, reason: str,
    ) -> int:
        """该学员失去该文档读权：其在该文档上的全部有效签收永久失效。"""
        return await self._invalidate_where(
            c, 'doc_id=? AND "user"=?', (doc_id, user), now, reason
        )

    async def invalidate_acks_for_doc(
        self, c: aiosqlite.Connection, doc_id: str, now: float, reason: str,
    ) -> int:
        """文档被彻底清除：所有涉及该文档的签收永久失效。"""
        return await self._invalidate_where(
            c, "doc_id=?", (doc_id,), now, reason
        )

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
