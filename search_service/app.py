"""FastAPI 应用工厂与 HTTP 接口。

流式响应是清除协议的落点：

* ``plan_page`` 完成后所有候选只登记为 pending（正文尚未发出）；
* 生成器真正迭代时才依次 ``start`` 租约并写出首字节——清除若在此之前
  开始，``start`` 失败的条目被静默剔除，任何一个字节都不会发出；
* 首字节之后被清除：已发出的响应允许完成（租约挡住落库清除，直到本
  生成器在正常结束或断连的 finally 中释放全部租约）。

测试钩子（app.state.hooks）全部异步、默认空操作，用于制造确定性的
并发交错，不改变任何协议语义。
"""
from __future__ import annotations

import json
from contextlib import asynccontextmanager
from typing import Any, Optional

from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import StreamingResponse
from pydantic import BaseModel, Field

from .clock import ManualClock
from .db import DB
from .docs import FIELDS, DocumentService
from .drafts import DraftError, DraftService
from .packages import (
    PackageConflict,
    PackageError,
    PackageForbidden,
    PackageInvalid,
    PackageNotFound,
    PackageService,
)
from .purge import HoldRegistry, PurgeTimeoutError, purge_document
from .sessions import (
    InvalidCursor,
    PlannedItem,
    SessionClosed,
    SessionService,
)
from .training import TrainingError, TrainingService


class NoopHooks:
    async def before_plan(self, user: str) -> None: ...
    async def before_holds_start(self, doc_ids: list[str]) -> None: ...
    async def after_first_byte(self, doc_ids: list[str]) -> None: ...
    async def between_items(self, index: int, doc_id: str) -> None: ...


# ---------------------------------------------------------------- 模型 ----
class UpsertDocIn(BaseModel):
    doc_id: str
    title: str = ""
    body: str = ""
    tags: list[str] = Field(default_factory=list)
    readers: Optional[list[str]] = None


class UsersIn(BaseModel):
    users: list[str]


class ClockIn(BaseModel):
    seconds: float = Field(gt=0)


class SearchIn(BaseModel):
    query: str = ""
    tags: list[str] = Field(default_factory=list)
    page_size: int = 10


class PackageDocIn(BaseModel):
    doc_id: str
    base_rev_id: str
    reviewers: list[str] = Field(default_factory=list)
    # 三个字段均可省略：只有显式给出的字段才纳入本包改动。
    title: Optional[str] = None
    body: Optional[str] = None
    tags: Optional[list[str]] = None


class PackageSubmitIn(BaseModel):
    documents: list[PackageDocIn] = Field(default_factory=list)


class ApproveIn(BaseModel):
    doc_id: str


class CourseIn(BaseModel):
    # 学员名单、必修手册与受限资料在开课时固定；课程没有修改接口。
    students: list[str] = Field(default_factory=list)
    manuals: list[str] = Field(default_factory=list)
    restricted_doc_id: str


class AcknowledgeIn(BaseModel):
    doc_id: str
    rev_id: str


class DraftCreateIn(BaseModel):
    doc_id: str
    editors: list[str] = Field(default_factory=list)
    reviewers: list[str] = Field(default_factory=list)


class DraftEditIn(BaseModel):
    rev_no: int
    request_id: str
    start: int
    end: int
    text: str = ""


class DraftAnnotateIn(BaseModel):
    rev_no: int
    start: int
    end: int
    text: str


def _require_user(x_user: Optional[str]) -> str:
    if not x_user:
        raise HTTPException(status_code=401, detail="X-User header required")
    return x_user


def create_app(
    db_path: str = ":memory:", ttl: float = 3600.0,
    training_admin: Optional[str] = None,
) -> FastAPI:
    """应用工厂。:memory: 仅供单进程测试；重启测试需传文件路径。

    ``training_admin`` 是部署配置指定的培训管理员；为 None 时任何管理
    接口都拒绝（失败关闭）。
    """

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.db = await DB.open(db_path)
        app.state.clock = ManualClock()
        app.state.registry = HoldRegistry()
        app.state.sessions = SessionService(
            app.state.db, app.state.clock, app.state.registry, ttl=ttl
        )
        app.state.docs = DocumentService(app.state.db, app.state.clock)
        app.state.packages = PackageService(
            app.state.db, app.state.clock, app.state.docs
        )
        app.state.training = TrainingService(
            app.state.db, app.state.clock, training_admin
        )
        app.state.drafts = DraftService(app.state.db, app.state.clock)
        app.state.hooks = NoopHooks()
        app.state.purge_wait_timeout = 10.0
        # 重启后从持久化标记恢复"已清除"内存门闩
        await app.state.registry.restore_purged(
            await app.state.db.list_purged_docs()
        )
        try:
            yield
        finally:
            await app.state.db.close()

    app = FastAPI(lifespan=lifespan)

    def svc(request: Request) -> Any:
        return request.app.state

    # ------------------------------------------------------------ 文档 ----
    @app.post("/documents")
    async def upsert_doc(req: Request, payload: UpsertDocIn,
                         x_user: Optional[str] = Header(default=None)):
        _require_user(x_user)
        s = svc(req)
        try:
            result = await s.docs.upsert_doc(
                payload.doc_id, payload.title, payload.body,
                payload.tags, payload.readers,
            )
        except ValueError as exc:
            raise HTTPException(status_code=409, detail=str(exc))
        return result

    @app.get("/documents/{doc_id}")
    async def get_doc(req: Request, doc_id: str,
                      x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        result = await s.docs.get_doc(doc_id, user)
        if result is None:
            # 不存在与无读权同一应答，避免通过状态码枚举文档存在性
            raise HTTPException(status_code=404, detail="not found")
        return result

    @app.post("/documents/{doc_id}/readers/grant")
    async def grant(req: Request, doc_id: str, payload: UsersIn,
                    x_user: Optional[str] = Header(default=None)):
        _require_user(x_user)
        s = svc(req)
        try:
            n = await s.docs.grant(doc_id, payload.users)
        except KeyError:
            raise HTTPException(status_code=404, detail="not found")
        return {"granted": n}

    @app.post("/documents/{doc_id}/readers/revoke")
    async def revoke(req: Request, doc_id: str, payload: UsersIn,
                     x_user: Optional[str] = Header(default=None)):
        _require_user(x_user)
        s = svc(req)
        try:
            n = await s.docs.revoke(doc_id, payload.users)
        except KeyError:
            raise HTTPException(status_code=404, detail="not found")
        return {"revoked": n}

    # ------------------------------------------------------------ 搜索 ----
    @app.post("/search/sessions")
    async def create_search(req: Request, payload: SearchIn,
                            x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        if payload.page_size < 1 or payload.page_size > 100:
            raise HTTPException(status_code=422, detail="page_size in [1,100]")
        await s.hooks.before_plan(user)
        info = await s.sessions.create_session(
            user, payload.query, payload.tags, payload.page_size
        )
        first_cursor = await s.sessions.first_cursor(info.session_id, user)
        return {
            "session_id": info.session_id,
            "query": info.query,
            "tags": info.tags,
            "page_size": info.page_size,
            "created_at": info.created_clock,
            "expires_at": info.expires_clock,
            "next_cursor": first_cursor,
            # 不返回总数：总数本身会泄露被跳过文档的存在
        }

    @app.get("/search/pages")
    async def get_page(req: Request, cursor: str,
                       x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            await s.hooks.before_plan(user)
            plan = await s.sessions.plan_page(user, cursor)
        except InvalidCursor:
            # 跨用户、伪造、格式错误统一 403，不区分原因
            raise HTTPException(status_code=403, detail="invalid cursor")
        except SessionClosed:
            raise HTTPException(status_code=410, detail="session closed or expired")

        async def generate():
            try:
                # 门闩点：此刻所有候选都只是 pending，正文一个字节都没发出。
                await s.hooks.before_holds_start(
                    [i.doc_id for i in plan.items]
                )
                # 全部租约先 start；清除在首字节前开始的条目被静默剔除。
                surviving: list[PlannedItem] = []
                for item in plan.items:
                    try:
                        await s.registry.start(item.hold_token)
                    except Exception:
                        continue
                    surviving.append(item)
                # 真流式：逐条 yield，首字节（本帧）发出后整条响应即算
                # "已开始"，清除必须等待本生成器结束（含断连）后才能落库。
                yield b'{"items":['
                for idx, item in enumerate(surviving):
                    if idx > 0:
                        # 前一条字节已发出、租约仍持有；此处可阻塞模拟
                        # 慢速响应，验证清除等待与断连释放。
                        await s.hooks.between_items(idx, item.doc_id)
                        yield b","
                    payload = {
                        "doc_id": item.doc_id,
                        "rev_id": item.rev_id,
                        "position": item.position,
                        "score": item.score,
                        "title": item.title,
                        "tags": item.tags,
                        "body": item.body,
                    }
                    yield json.dumps(payload, ensure_ascii=False).encode("utf-8")
                    if idx == 0:
                        await s.hooks.after_first_byte(list(
                            {i.doc_id for i in surviving[: idx + 1]}
                        ))
                yield (
                    b'],"next_cursor":'
                    + json.dumps(plan.next_cursor).encode("utf-8")
                    + b"}"
                )
            finally:
                # 正常完成、异常、客户端断连（GeneratorExit）都会释放，
                # 清除不会被永久卡住。release 对未 start 的 pending 同样有效。
                for item in plan.items:
                    await s.registry.release(item.hold_token)

        # media_type 固定，首字节之前的异常仍可转为对应 HTTP 错误
        return StreamingResponse(generate(), media_type="application/json")

    # ------------------------------------------------------------ 发布包 ----
    def _package_error(exc: PackageError) -> HTTPException:
        return HTTPException(status_code=exc.status, detail=exc.message)

    @app.post("/packages")
    async def submit_package(req: Request, payload: PackageSubmitIn,
                             x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        documents = []
        for item in payload.documents:
            doc = item.model_dump()
            # 以"字段是否出现在请求中"决定是否替换，而不是以值非空判断。
            doc["provided"] = set(item.model_fields_set) & set(FIELDS)
            documents.append(doc)
        try:
            return await s.packages.submit(user, documents)
        except PackageError as exc:
            raise _package_error(exc)

    @app.get("/packages")
    async def list_packages(req: Request,
                            x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        return {"packages": await s.packages.list_for_user(user)}

    @app.get("/packages/{package_id}")
    async def get_package(req: Request, package_id: str,
                          x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.packages.pending_view(package_id, user)
        except PackageError as exc:
            raise _package_error(exc)

    @app.post("/packages/{package_id}/approve")
    async def approve_doc(req: Request, package_id: str, payload: ApproveIn,
                          x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.packages.approve(package_id, payload.doc_id, user)
        except PackageError as exc:
            raise _package_error(exc)

    @app.post("/packages/{package_id}/publish")
    async def publish_package(req: Request, package_id: str,
                              x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            result = await s.packages.publish(package_id, user)
        except PackageError as exc:
            raise _package_error(exc)
        # 上线后新搜索应看到整包效果；已开始的搜索沿用原快照，无需处理。
        return result

    @app.post("/packages/{package_id}/withdraw")
    async def withdraw_package(req: Request, package_id: str,
                               x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.packages.withdraw(package_id, user)
        except PackageError as exc:
            raise _package_error(exc)

    # ------------------------------------------------------------ 协作草稿 ----
    def _draft_error(exc: DraftError) -> HTTPException:
        return HTTPException(status_code=exc.status, detail=exc.message)

    @app.post("/drafts")
    async def create_draft(req: Request, payload: DraftCreateIn,
                           x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.drafts.create(
                user, payload.doc_id, payload.editors, payload.reviewers
            )
        except DraftError as exc:
            raise _draft_error(exc)

    @app.get("/drafts/{draft_id}")
    async def get_draft(req: Request, draft_id: str,
                        x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.drafts.get(draft_id, user)
        except DraftError as exc:
            raise _draft_error(exc)

    @app.get("/drafts/{draft_id}/revisions/{rev_no}")
    async def get_draft_revision(req: Request, draft_id: str, rev_no: int,
                                 x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.drafts.revision_body(draft_id, user, rev_no)
        except DraftError as exc:
            raise _draft_error(exc)

    @app.post("/drafts/{draft_id}/edits")
    async def edit_draft(req: Request, draft_id: str, payload: DraftEditIn,
                         x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.drafts.edit(
                draft_id, user, payload.rev_no, payload.request_id,
                payload.start, payload.end, payload.text,
            )
        except DraftError as exc:
            raise _draft_error(exc)

    @app.post("/drafts/{draft_id}/annotations")
    async def annotate_draft(req: Request, draft_id: str,
                             payload: DraftAnnotateIn,
                             x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.drafts.annotate(
                draft_id, user, payload.rev_no, payload.start,
                payload.end, payload.text,
            )
        except DraftError as exc:
            raise _draft_error(exc)

    @app.post("/drafts/{draft_id}/annotations/{ann_id}/resolve")
    async def resolve_annotation(req: Request, draft_id: str, ann_id: str,
                                 x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.drafts.resolve_annotation(draft_id, ann_id, user)
        except DraftError as exc:
            raise _draft_error(exc)

    @app.post("/drafts/{draft_id}/close")
    async def close_draft(req: Request, draft_id: str,
                          x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.drafts.close(draft_id, user)
        except DraftError as exc:
            raise _draft_error(exc)

    # ------------------------------------------------------------ 培训 ----
    def _training_error(exc: TrainingError) -> HTTPException:
        return HTTPException(status_code=exc.status, detail=exc.message)

    @app.post("/admin/training/courses")
    async def open_course(req: Request, payload: CourseIn,
                          x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.training.open_course(
                user, payload.students, payload.manuals,
                payload.restricted_doc_id,
            )
        except TrainingError as exc:
            raise _training_error(exc)

    @app.get("/training/courses")
    async def list_courses(req: Request,
                           x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        return {"courses": await s.training.list_courses(user)}

    @app.get("/training/courses/{course_id}")
    async def get_course(req: Request, course_id: str,
                         x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.training.course_summary(course_id, user)
        except TrainingError as exc:
            raise _training_error(exc)

    @app.get("/training/courses/{course_id}/progress")
    async def course_progress(req: Request, course_id: str,
                              x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.training.progress(course_id, user)
        except TrainingError as exc:
            raise _training_error(exc)

    @app.post("/training/courses/{course_id}/acknowledgements")
    async def acknowledge(req: Request, course_id: str, payload: AcknowledgeIn,
                          x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.training.acknowledge(
                course_id, user, payload.doc_id, payload.rev_id
            )
        except TrainingError as exc:
            raise _training_error(exc)

    @app.post("/training/courses/{course_id}/qualification")
    async def claim_qualification(req: Request, course_id: str,
                                  x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            return await s.training.claim_qualification(course_id, user)
        except TrainingError as exc:
            raise _training_error(exc)

    # ------------------------------------------------------ 会话生命周期 ----
    @app.delete("/search/sessions/{session_id}")
    async def close_session(req: Request, session_id: str,
                            x_user: Optional[str] = Header(default=None)):
        user = _require_user(x_user)
        s = svc(req)
        try:
            await s.sessions.close(session_id, user)
        except SessionClosed:
            raise HTTPException(status_code=410, detail="session closed or expired")
        except PermissionError:
            raise HTTPException(status_code=403, detail="not your session")
        return {"closed": session_id}

    @app.post("/admin/sweep")
    async def sweep(req: Request, x_user: Optional[str] = Header(default=None)):
        _require_user(x_user)
        s = svc(req)
        expired = await s.sessions.sweep_expired()
        return {"expired_sessions": expired}

    # ------------------------------------------------------------ 清除 ----
    @app.post("/documents/{doc_id}/purge")
    async def purge(req: Request, doc_id: str,
                    x_user: Optional[str] = Header(default=None)):
        _require_user(x_user)
        s = svc(req)
        try:
            result = await purge_document(
                s.db, s.registry, doc_id,
                now=s.clock.time(),
                wait_timeout=s.purge_wait_timeout,
            )
        except KeyError:
            raise HTTPException(status_code=404, detail="not found")
        except PurgeTimeoutError:
            raise HTTPException(
                status_code=503,
                detail="readers still active after timeout; bytes retained, retry",
            )
        return result

    # ------------------------------------------------------------ 时钟 ----
    @app.post("/admin/clock/advance")
    async def advance_clock(req: Request, payload: ClockIn,
                            x_user: Optional[str] = Header(default=None)):
        _require_user(x_user)
        s = svc(req)
        now = s.clock.advance(payload.seconds)
        # 推进后顺手做一次显式过期回收
        expired = await s.sessions.sweep_expired()
        return {"now": now, "expired_sessions": expired}

    @app.get("/health")
    async def health():
        return {"ok": True}

    return app
