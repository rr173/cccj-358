"""搜索会话：快照候选、翻页补页、签名游标、会话生命周期。

游标安全：
* 内容为 ``base64url(session_id|user|position)`` 加 HMAC-SHA256 签名，
  密钥持久化在 SQLite meta 中，重启后旧游标仍可验证；
* 解码后与当前请求用户比对，跨用户重送一律拒绝（403）；
* 游标可重复重送——同一游标始终从同一 position 重新扫描，每次都重新
  检查"当前"读权与清除状态。
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
from dataclasses import dataclass
from typing import Optional

from .clock import ManualClock
from .db import DB, new_id
from .indexing import search_current
from .purge import HoldRegistry, PurgeStartedError

SESSION_TTL = 3600.0  # 可控时钟下的会话有效期（秒）


class InvalidCursor(Exception):
    pass


class SessionClosed(Exception):
    """会话已关闭或已过期。"""


# ---------------------------------------------------------------- 游标 ----
def _b64e(raw: bytes) -> str:
    return base64.urlsafe_b64encode(raw).decode("ascii").rstrip("=")


def _b64d(text: str) -> bytes:
    pad = "=" * (-len(text) % 4)
    return base64.urlsafe_b64decode(text + pad)


def encode_cursor(secret: str, session_id: str, user: str, position: int) -> str:
    payload = f"{session_id}|{user}|{position}".encode("utf-8")
    mac = hmac.new(secret.encode("utf-8"), payload, hashlib.sha256).digest()
    return f"{_b64e(payload)}.{_b64e(mac)}"


def decode_cursor(secret: str, token: str, expect_user: str) -> tuple[str, str, int]:
    try:
        payload_b64, mac_b64 = token.split(".", 1)
        payload = _b64d(payload_b64)
        mac = _b64d(mac_b64)
    except (ValueError, TypeError) as exc:
        raise InvalidCursor("malformed cursor") from exc
    expected = hmac.new(
        secret.encode("utf-8"), payload, hashlib.sha256
    ).digest()
    if not hmac.compare_digest(mac, expected):
        raise InvalidCursor("bad signature")
    try:
        session_id, user, pos_s = payload.decode("utf-8").split("|")
        position = int(pos_s)
    except (ValueError, UnicodeDecodeError) as exc:
        raise InvalidCursor("bad payload") from exc
    if position < 0:
        raise InvalidCursor("bad position")
    if not hmac.compare_digest(user, expect_user):
        # 不透露会话归属等任何信息
        raise InvalidCursor("cursor not bound to this user")
    return session_id, user, position


# ---------------------------------------------------------------- 页面 ----
@dataclass
class PlannedItem:
    doc_id: str
    rev_id: str
    position: int
    score: int
    hold_token: int
    title: str
    tags: list[str]
    body: str


@dataclass
class PagePlan:
    items: list[PlannedItem]
    next_cursor: Optional[str]
    next_position: Optional[int]
    scanned: int          # 本次扫描过的候选数（含跳过）
    skipped: int          # 因撤权/清除跳过的数量


@dataclass
class SessionInfo:
    session_id: str
    user: str
    query: str
    tags: list[str]
    page_size: int
    created_clock: float
    expires_clock: float
    closed: bool


class SessionService:
    def __init__(
        self,
        db: DB,
        clock: ManualClock,
        registry: HoldRegistry,
        ttl: float = SESSION_TTL,
    ) -> None:
        self.db = db
        self.clock = clock
        self.registry = registry
        self.ttl = ttl
        self._secret: Optional[str] = None

    async def _cursor_secret(self) -> str:
        if self._secret is None:
            secret = await self.db.get_meta("cursor_secret")
            if secret is None:
                secret = new_id() + new_id()
                await self.db.set_meta("cursor_secret", secret)
            self._secret = secret
        return self._secret

    async def create_session(
        self, user: str, query: str, tags: list[str], page_size: int
    ) -> SessionInfo:
        """启动搜索：固化此刻的匹配候选、排序与修订版本。"""
        now = self.clock.time()
        matches = await search_current(self.db, user, query, tags)
        session_id = new_id()
        async with self.db.txn() as c:
            await self.db.insert_session(
                c, session_id, user, query, tags, page_size,
                created_clock=now, expires_clock=now + self.ttl,
            )
            await self.db.insert_candidates(
                c,
                session_id,
                [
                    (i, m.doc_id, m.rev_id, m.score)
                    for i, m in enumerate(matches)
                ],
            )
        return SessionInfo(
            session_id=session_id,
            user=user,
            query=query,
            tags=tags,
            page_size=page_size,
            created_clock=now,
            expires_clock=now + self.ttl,
            closed=False,
        )

    async def _load_live_session(self, session_id: str) -> tuple:
        row = await self.db.get_session(session_id)
        if row is None:
            raise SessionClosed("unknown session")
        if row["closed"]:
            raise SessionClosed("session closed")
        if self.clock.time() >= row["expires_clock"]:
            # 惰性过期：删除会话行并回收不再需要的旧修订（活跃租约保护）
            async with self.db.txn() as c:
                await self.db.delete_session_rows(c, session_id)
            await self._gc_safe()
            raise SessionClosed("session expired")
        return row

    async def plan_page(self, user: str, cursor: Optional[str]) -> PagePlan:
        """根据游标构造下一页的读取计划（已完成当前读权与清除检查）。

        所有租约在返回前登记为 pending；调用方在写出首字节前统一
        ``start``，清除可在这之间安全地拦截本页。
        """
        secret = await self._cursor_secret()
        if cursor is None:
            raise InvalidCursor("cursor required")
        session_id, cursor_user, position = decode_cursor(secret, cursor, user)

        row = await self._load_live_session(session_id)
        if not hmac.compare_digest(row["user"], user):
            raise InvalidCursor("cursor not bound to this user")
        page_size = int(row["page_size"])

        items: list[PlannedItem] = []
        scanned = 0
        skipped = 0
        next_position: Optional[int] = None

        try:
            # 窗口逐段后移，直到凑满一页或候选耗尽；撤权/清除的位置静默跳过，
            # 由更后面的候选补足页长。
            window = max(page_size * 4, 32)
            offset = position
            while len(items) < page_size:
                rows = await self.db.get_candidates_from(session_id, offset, window)
                if not rows:
                    break
                for cand in rows:
                    scanned += 1
                    doc_id = cand["doc_id"]
                    rev_id = cand["rev_id"]
                    # 每次返回内容前检查当前读权（不看会话启动时的快照读权）。
                    # 受限资料还须此刻仍持有对应课程的有效资格。
                    if not await self.db.can_access(doc_id, user):
                        skipped += 1
                        continue
                    rev = await self.db.get_revision(rev_id)
                    # 已清除：不能通过标题/正文泄露任何字节，整条跳过。
                    if rev is None or rev["purged"]:
                        skipped += 1
                        continue
                    try:
                        token = await self.registry.register_pending(doc_id)
                    except PurgeStartedError:
                        skipped += 1
                        continue
                    items.append(
                        PlannedItem(
                            doc_id=doc_id,
                            rev_id=rev_id,
                            position=int(cand["position"]),
                            score=int(cand["score"]),
                            hold_token=token,
                            title=rev["title"] or "",
                            tags=json.loads(rev["tags_json"] or "[]"),
                            body=rev["body"] or "",
                        )
                    )
                    if len(items) == page_size:
                        break
                offset += len(rows)
                if len(rows) < window:
                    break
        except BaseException:
            # 计划构造中途失败（如客户端断连）：释放全部已登记的 pending，
            # 避免门闩集合里残留 token 影响后续清除判断。
            for item in items:
                await self.registry.release(item.hold_token)
            raise

        if items:
            last_pos = items[-1].position
            next_position = last_pos + 1
        else:
            # 空页：游标停在原位置（重送行为不变，且不会凭空越过候选）。
            next_position = position

        next_cursor = (
            encode_cursor(secret, session_id, user, next_position)
            if next_position is not None
            else None
        )
        return PagePlan(
            items=items,
            next_cursor=next_cursor,
            next_position=next_position,
            scanned=scanned,
            skipped=skipped,
        )

    async def first_cursor(self, session_id: str, user: str) -> str:
        secret = await self._cursor_secret()
        return encode_cursor(secret, session_id, user, 0)

    async def close(self, session_id: str, user: str) -> None:
        row = await self.db.get_session(session_id)
        if row is None:
            raise SessionClosed("unknown session")
        if not hmac.compare_digest(row["user"], user):
            raise PermissionError("not your session")
        async with self.db.txn() as c:
            await self.db.delete_session_rows(c, session_id)
        await self._gc_safe()

    async def sweep_expired(self) -> list[str]:
        """显式过期回收（也可由时钟推进后调用）。"""
        expired = await self.db.expire_sessions(self.clock.time())
        if expired:
            await self._gc_safe()
        return expired

    async def _gc_safe(self) -> None:
        """回收孤儿旧修订，但保护仍有在读响应持有的文档。"""
        guarded = self.registry.active_doc_ids()
        async with self.db.txn() as c:
            cur = await c.execute(
                "SELECT r.rev_id, r.doc_id FROM revisions r "
                "JOIN documents d ON d.doc_id=r.doc_id "
                "WHERE d.current_rev_id != r.rev_id AND r.purged=0 "
                "AND NOT EXISTS (SELECT 1 FROM session_candidates sc "
                "  JOIN sessions s ON s.session_id=sc.session_id "
                "  WHERE sc.rev_id=r.rev_id AND s.closed=0)"
            )
            rows = list(await cur.fetchall())
            for row in rows:
                # 内存中仍有响应在读的文档：本次不回收，等响应结束后的
                # 下一次 GC（关闭/过期/sweep）再清理。
                if row["doc_id"] in guarded:
                    continue
                await c.execute(
                    "DELETE FROM rev_trigram WHERE rev_id=?", (row["rev_id"],)
                )
                await c.execute(
                    "DELETE FROM revisions WHERE rev_id=?", (row["rev_id"],)
                )
