"""清除协调与在读租约。

首字节语义（需求原文：按正文第一个字节是否已发出决定）：

* 响应构造分两阶段——``register_pending`` 登记一个"尚未发出首字节"的
  读取意图；在真正写出首字节前调用 ``start`` 转为正式租约（hold）。
* ``begin_purge`` 置位后：所有尚未 ``start`` 的读取在 ``start`` 处失败
  （它们的正文一个字节都不会发出，因此清除无需等待它们）；已经持有的
  租约不受影响，响应可以完成，清除在租约全部释放后才落库清除字节。
* 租约在流式生成器的 ``finally`` 中释放，客户端断连（GeneratorExit）
  同样走到释放，清除不会被永久卡住；另设真实时间超时作为兜底。

进程内状态不持久化：进程死亡意味着所有 HTTP 响应都已终止，重启后不存在
在读响应，清除只受持久化的 ``purge_events`` / ``revisions.purged`` 约束。
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass

from .db import DB, new_id


class PurgeStartedError(Exception):
    """该文档的清除已经开始，新读取不得再发出正文。"""


class PurgeTimeoutError(Exception):
    """等待在读响应结束超时（兜底，字节尚未清除，可重试）。"""


@dataclass
class _Pending:
    token: int
    doc_id: str
    started: bool = False


class HoldRegistry:
    def __init__(self) -> None:
        self._cond = asyncio.Condition()
        self._holds: dict[str, set[int]] = {}          # doc_id -> 活跃租约 token
        self._hold_meta: dict[int, _Pending] = {}      # token -> 元数据
        self._purge_started: set[str] = set()
        # 已完成清除的文档（与持久化 purge_events 对应），重启后从 DB 重建
        self._purged: set[str] = set()
        self._next_token = 1
        # 同一文档的清除串行化，避免并发 purge 重复插入 purge_events
        self._purge_locks: dict[str, asyncio.Lock] = {}

    def purge_lock(self, doc_id: str) -> asyncio.Lock:
        lock = self._purge_locks.get(doc_id)
        if lock is None:
            lock = asyncio.Lock()
            self._purge_locks[doc_id] = lock
        return lock

    async def restore_purged(self, doc_ids: set[str]) -> None:
        """进程启动时从持久化的清除标记重建内存状态。"""
        self._purged |= set(doc_ids)

    def is_purged(self, doc_id: str) -> bool:
        return doc_id in self._purged

    # ---- 读取侧 ----------------------------------------------------------
    async def register_pending(self, doc_id: str) -> int:
        """登记一个未发出首字节的读取意图。

        若清除已开始或已完成，直接失败——连"意图"都不允许建立。
        """
        async with self._cond:
            if doc_id in self._purge_started or doc_id in self._purged:
                raise PurgeStartedError(doc_id)
            token = self._next_token
            self._next_token += 1
            self._hold_meta[token] = _Pending(token=token, doc_id=doc_id)
            return token

    async def start(self, token: int) -> None:
        """首字节发出前调用：转为正式租约；清除已开始/已完成则失败。"""
        async with self._cond:
            p = self._hold_meta.get(token)
            if p is None:
                raise PurgeStartedError("unknown token")
            if p.doc_id in self._purge_started or p.doc_id in self._purged:
                del self._hold_meta[token]
                raise PurgeStartedError(p.doc_id)
            p.started = True
            self._holds.setdefault(p.doc_id, set()).add(token)

    async def release(self, token: int) -> None:
        async with self._cond:
            p = self._hold_meta.pop(token, None)
            if p is None:
                return
            bucket = self._holds.get(p.doc_id)
            if bucket is not None:
                bucket.discard(token)
                if not bucket:
                    del self._holds[p.doc_id]
            self._cond.notify_all()

    # ---- 清除侧 ----------------------------------------------------------
    async def begin_purge(self, doc_id: str) -> None:
        async with self._cond:
            self._purge_started.add(doc_id)
            # 唤醒所有等待者（wait_drained / 并发 purge）；pending 读取
            # 在 start() 自行失败，不需要通知。
            self._cond.notify_all()

    async def cancel_purge(self, doc_id: str) -> None:
        async with self._cond:
            self._purge_started.discard(doc_id)
            self._cond.notify_all()

    async def finish_purge(self, doc_id: str) -> None:
        async with self._cond:
            self._purge_started.discard(doc_id)
            self._purged.add(doc_id)
            self._cond.notify_all()

    async def wait_drained(self, doc_id: str, timeout: float) -> None:
        """等待该文档所有"已开始"的响应结束；pending 不计入。"""
        loop = asyncio.get_running_loop()
        deadline = loop.time() + timeout
        async with self._cond:
            while self._holds.get(doc_id):
                remaining = deadline - loop.time()
                if remaining <= 0:
                    raise PurgeTimeoutError(doc_id)
                try:
                    await asyncio.wait_for(
                        self._cond.wait(), timeout=remaining
                    )
                except asyncio.TimeoutError:
                    raise PurgeTimeoutError(doc_id)

    def is_purge_started(self, doc_id: str) -> bool:
        return doc_id in self._purge_started

    def active_holds(self, doc_id: str) -> int:
        return len(self._holds.get(doc_id, set()))

    def active_doc_ids(self) -> set[str]:
        return set(self._holds.keys())


async def purge_document(
    db: DB,
    registry: HoldRegistry,
    doc_id: str,
    *,
    now: float,
    wait_timeout: float = 10.0,
) -> dict:
    """彻底清除一条文档的旧正文。

    成功保证：返回时所有该文档修订的 title/body/tags/trigram 已从 SQLite
    清除，仅保留修订行与 purge_events 标记；任何之后开始的旧搜索都读不到
    这些字节。幂等：重复清除返回同一个 purge_id。
    """
    async with registry.purge_lock(doc_id):
        existing = await db.get_purge(doc_id)
        if existing is not None:
            return {
                "doc_id": doc_id,
                "purge_id": existing["purge_id"],
                "already_purged": True,
            }

        doc = await db.get_document(doc_id)
        if doc is None:
            raise KeyError(doc_id)

        # 1) 先在内存门闩上宣告清除开始：此后没有新响应能发出该文档的首字节。
        await registry.begin_purge(doc_id)
        try:
            # 2) 等待所有已开始（首字节已发出）的响应结束。
            await registry.wait_drained(doc_id, wait_timeout)

            # 3) 门闩保护下落库清除字节。
            purge_id = new_id()
            async with db.txn() as c:
                await c.execute(
                    "INSERT INTO purge_events(doc_id, purge_id, purged_at) "
                    "VALUES(?, ?, ?)",
                    (doc_id, purge_id, now),
                )
                await c.execute(
                    "UPDATE revisions SET title=NULL, tags_json=NULL, body=NULL, "
                    "purged=1 WHERE doc_id=?",
                    (doc_id,),
                )
                await db.delete_trigrams_for_doc(c, doc_id)
                # 新功能的存储同样不能再读到该篇正文/旧值：抹掉字段事件里的
                # 值并全部置为无效（撤回时不再有可恢复的旧内容），同时丢弃
                # 该篇的待审值与审阅/批准记录。
                await db.blank_field_events(c, doc_id)
                await c.execute(
                    "UPDATE package_docs SET new_title=NULL, new_body=NULL,"
                    " new_tags_json=NULL, snap_title=NULL, snap_body=NULL,"
                    " snap_tags_json=NULL WHERE doc_id=?",
                    (doc_id,),
                )
                await c.execute(
                    "DELETE FROM package_reviewers WHERE doc_id=?", (doc_id,)
                )
                await c.execute(
                    "DELETE FROM package_approvals WHERE doc_id=?", (doc_id,)
                )
                # 培训：所有涉及该文档的签收永久失效（引用它们的资格随之
                # 永久无效）。课程、名单与手册列表保留（课程配置不随文档
                # 清除而消失），但此后不会再有任何有效签收。
                await db.invalidate_acks_for_doc(
                    c, doc_id, now, "document purged"
                )
                # 协作草稿：挂在该文档下的草稿（含已关闭的）连同基线正文、
                # 逐次编辑插入的文字与批注文字全部删除。清除成功后新接口
                # 与存储都不再能读出这些内容。
                await c.execute(
                    "DELETE FROM draft_edits WHERE draft_id IN "
                    "(SELECT draft_id FROM drafts WHERE doc_id=?)",
                    (doc_id,),
                )
                await c.execute(
                    "DELETE FROM draft_annotations WHERE draft_id IN "
                    "(SELECT draft_id FROM drafts WHERE doc_id=?)",
                    (doc_id,),
                )
                await c.execute(
                    "DELETE FROM draft_participants WHERE draft_id IN "
                    "(SELECT draft_id FROM drafts WHERE doc_id=?)",
                    (doc_id,),
                )
                await c.execute(
                    "DELETE FROM drafts WHERE doc_id=?", (doc_id,)
                )
        except BaseException:
            # 超时等失败路径：字节未动，撤销门闩，允许客户端重试。
            await registry.cancel_purge(doc_id)
            raise
        else:
            await registry.finish_purge(doc_id)

        return {
            "doc_id": doc_id,
            "purge_id": purge_id,
            "already_purged": False,
        }
