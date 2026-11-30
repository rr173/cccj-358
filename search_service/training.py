"""培训签收与资格核发。

模型
----
* ``training_courses``            部署管理员开设的课程：学员名单 + 必修手册
  （一份或多份）+ 一份受限资料。开课后名单与资料固定，没有修改接口。
* ``training_course_students``    指定学员名单；只有名单内的学员能签收、领证。
* ``training_course_manuals``     必修手册（有序）。
* ``training_acknowledgements``   每次签收一行，钉在"签收时的现行修订"上。
  失效不是删除而是置 ``invalidated=1``：失效永久、不可复活，补签是插入新行。
* ``training_qualifications``     一次领证一个编号；资格引用的签收集合
  （``training_qualification_acks``）任一失效，该编号即永久无效。

语义要点
--------
* 签收要求：调用者在课程名单内、doc 是该课程必修手册、rev 是**此刻**的
  现行修订且调用者此刻可读该手册。重复签收同一仍然有效的签收是幂等的。
* 失效时机：现行修订更换；调用者对该手册失去读权（撤权或整组替换）；
  文档被彻底清除。失效按文档发生，其它文档上未受影响的签收继续有效。
* 领证要求：所有必修手册都存在一条**仍然有效**的签收（且签收的修订仍是
  现行修订）。已有仍有效的资格时返回同一编号；旧编号失效后补签需要重新
  领取，编号不复用。
* 受限资料的读取 = 普通读权 ∧ 至少一门以该资料为受限资料的课程的有效资格。
  资格不能代替普通授权，普通读权也不会因为资格而扩大。

本模块不保存任何文档正文，只保存文档/修订标识。
"""
from __future__ import annotations

from typing import Any, Optional

from .clock import ManualClock
from .db import DB, new_id


# ------------------------------------------------------------------ 错误 ----
class TrainingError(Exception):
    status = 400

    def __init__(self, message: str = "") -> None:
        super().__init__(message)
        self.message = message


class TrainingNotFound(TrainingError):
    status = 404


class TrainingForbidden(TrainingError):
    status = 403


class TrainingInvalid(TrainingError):
    status = 422


class TrainingConflict(TrainingError):
    status = 409


class TrainingService:
    def __init__(
        self, db: DB, clock: ManualClock, admin: Optional[str]
    ) -> None:
        self.db = db
        self.clock = clock
        self.admin = admin

    # ------------------------------------------------------------ 管理员 ----
    def require_admin(self, user: str) -> None:
        # 未配置管理员时没有任何人可以通过管理接口（失败关闭）。
        if self.admin is None or user != self.admin:
            raise TrainingForbidden("training administrator only")

    async def open_course(
        self, user: str, students: list[str], manuals: list[str],
        restricted_doc_id: str,
    ) -> dict:
        self.require_admin(user)
        students = list(dict.fromkeys(students))
        manuals = list(manuals)
        if not students:
            raise TrainingInvalid("at least one student is required")
        if not manuals:
            raise TrainingInvalid("at least one manual is required")
        if len(set(manuals)) != len(manuals):
            raise TrainingInvalid("duplicate manual")
        if restricted_doc_id in manuals:
            raise TrainingInvalid(
                "the same document cannot be both manual and restricted material"
            )

        now = self.clock.time()
        course_id = new_id()
        # 存在性、清除状态与"跨课程不得兼任两种角色"都在写事务内校验，
        # 与写入一起串行化：并发开课也按某个先后顺序解释。
        async with self.db.txn() as c:
            for doc_id in manuals:
                await self._require_live_doc(c, doc_id)
            await self._require_live_doc(c, restricted_doc_id)

            for doc_id in manuals:
                cur = await c.execute(
                    "SELECT 1 FROM training_courses WHERE restricted_doc_id=? "
                    "LIMIT 1",
                    (doc_id,),
                )
                if await cur.fetchone() is not None:
                    raise TrainingInvalid(
                        f"document {doc_id} is restricted material in a course"
                    )
            cur = await c.execute(
                "SELECT 1 FROM training_course_manuals WHERE doc_id=? LIMIT 1",
                (restricted_doc_id,),
            )
            if await cur.fetchone() is not None:
                raise TrainingInvalid(
                    f"document {restricted_doc_id} is a manual in a course"
                )

            await c.execute(
                "INSERT INTO training_courses(course_id, created_by,"
                " restricted_doc_id, created_at) VALUES(?,?,?,?)",
                (course_id, user, restricted_doc_id, now),
            )
            await c.executemany(
                'INSERT INTO training_course_students(course_id, "user")'
                " VALUES(?,?)",
                [(course_id, s) for s in students],
            )
            await c.executemany(
                "INSERT INTO training_course_manuals(course_id, doc_id, position)"
                " VALUES(?,?,?)",
                [(course_id, d, i) for i, d in enumerate(manuals)],
            )
        return await self.course_summary(course_id, user)

    @staticmethod
    async def _require_live_doc(c: Any, doc_id: str) -> None:
        cur = await c.execute(
            "SELECT 1 FROM documents WHERE doc_id=?", (doc_id,)
        )
        if await cur.fetchone() is None:
            raise TrainingNotFound(f"unknown document {doc_id}")
        cur = await c.execute(
            "SELECT 1 FROM purge_events WHERE doc_id=?", (doc_id,)
        )
        if await cur.fetchone() is not None:
            raise TrainingConflict(f"document {doc_id} has been purged")

    # ------------------------------------------------------------ 学员 ----
    async def _load_course(self, c: Any, course_id: str) -> Any:
        cur = await c.execute(
            "SELECT * FROM training_courses WHERE course_id=?", (course_id,)
        )
        row = await cur.fetchone()
        if row is None:
            raise TrainingNotFound("unknown course")
        return row

    @staticmethod
    async def _require_student(c: Any, course_id: str, user: str) -> None:
        cur = await c.execute(
            'SELECT 1 FROM training_course_students '
            'WHERE course_id=? AND "user"=?',
            (course_id, user),
        )
        if await cur.fetchone() is None:
            raise TrainingForbidden("not enrolled in this course")

    async def acknowledge(
        self, course_id: str, user: str, doc_id: str, rev_id: str
    ) -> dict:
        now = self.clock.time()
        async with self.db.txn() as c:
            await self._load_course(c, course_id)
            await self._require_student(c, course_id, user)

            cur = await c.execute(
                "SELECT 1 FROM training_course_manuals "
                "WHERE course_id=? AND doc_id=?",
                (course_id, doc_id),
            )
            if await cur.fetchone() is None:
                raise TrainingInvalid("document is not a manual of this course")

            doc = await c.execute(
                "SELECT * FROM documents WHERE doc_id=?", (doc_id,)
            )
            doc = await doc.fetchone()
            if doc is None:
                raise TrainingNotFound("unknown document")
            cur = await c.execute(
                "SELECT 1 FROM purge_events WHERE doc_id=?", (doc_id,)
            )
            if await cur.fetchone() is not None:
                raise TrainingConflict("document has been purged")
            # 只有"此刻"的现行修订可以签收；旧修订、未来修订一律拒绝。
            if rev_id != doc["current_rev_id"]:
                raise TrainingConflict("revision is not current")
            rev = await c.execute(
                "SELECT * FROM revisions WHERE rev_id=?", (rev_id,)
            )
            rev = await rev.fetchone()
            if rev is None or rev["purged"] or rev["doc_id"] != doc_id:
                raise TrainingConflict("revision is not readable")
            # 手册同样要求普通读权（受限资料不能兼任手册）。
            if not await self.db.can_access(doc_id, user, c):
                raise TrainingForbidden("cannot read this manual")

            existing = await self.db.get_active_ack_for_doc(
                c, course_id, doc_id, user
            )
            # 重复签收不改变仍然有效的签收（以及引用它的资格）。
            if existing is not None and existing["rev_id"] == rev_id:
                return self._ack_view(existing, repeated=True)
            if existing is not None:
                # 防御：有效签收理应总是钉在现行修订上；若不一致则使其
                # 永久失效后再插入新的签收。
                await c.execute(
                    "UPDATE training_acknowledgements SET invalidated=1,"
                    " invalidated_at=?, invalidated_reason='revision changed'"
                    " WHERE ack_id=? AND invalidated=0",
                    (now, existing["ack_id"]),
                )

            ack_id = new_id()
            await c.execute(
                "INSERT INTO training_acknowledgements(ack_id, course_id,"
                ' doc_id, "user", rev_id, signed_at) VALUES(?,?,?,?,?,?)',
                (ack_id, course_id, doc_id, user, rev_id, now),
            )
            row = await c.execute(
                "SELECT * FROM training_acknowledgements WHERE ack_id=?",
                (ack_id,),
            )
            return self._ack_view(await row.fetchone(), repeated=False)

    @staticmethod
    def _ack_view(row: Any, *, repeated: bool) -> dict:
        return {
            "ack_id": row["ack_id"],
            "course_id": row["course_id"],
            "doc_id": row["doc_id"],
            "rev_id": row["rev_id"],
            "signed_at": row["signed_at"],
            "repeated": repeated,
        }

    async def claim_qualification(self, course_id: str, user: str) -> dict:
        now = self.clock.time()
        async with self.db.txn() as c:
            course = await self._load_course(c, course_id)
            await self._require_student(c, course_id, user)

            cur = await c.execute(
                "SELECT doc_id FROM training_course_manuals WHERE course_id=? "
                "ORDER BY position",
                (course_id,),
            )
            manuals = [row["doc_id"] for row in await cur.fetchall()]

            ack_ids: list[str] = []
            for doc_id in manuals:
                ack = await self.db.get_active_ack_for_doc(
                    c, course_id, doc_id, user
                )
                if ack is None or not await self._ack_still_valid(
                    c, ack, doc_id
                ):
                    raise TrainingConflict(
                        "all required manuals must have a valid acknowledgement"
                    )
                ack_ids.append(ack["ack_id"])

            existing = await self.db.get_active_qualification(
                c, course_id, user
            )
            # 重领仍有效的资格返回同一编号，不新增记录、不改签收。
            if existing is not None:
                return {
                    "course_id": course_id,
                    "qual_id": existing["qual_id"],
                    "issued_at": existing["issued_at"],
                    "restricted_doc_id": course["restricted_doc_id"],
                    "reissued": True,
                }

            qual_id = new_id()
            await c.execute(
                "INSERT INTO training_qualifications(qual_id, course_id,"
                ' "user", issued_at) VALUES(?,?,?,?)',
                (qual_id, course_id, user, now),
            )
            await c.executemany(
                "INSERT INTO training_qualification_acks(qual_id, ack_id)"
                " VALUES(?,?)",
                [(qual_id, aid) for aid in ack_ids],
            )
            return {
                "course_id": course_id,
                "qual_id": qual_id,
                "issued_at": now,
                "restricted_doc_id": course["restricted_doc_id"],
                "reissued": False,
            }

    @staticmethod
    async def _ack_still_valid(c: Any, ack: Any, doc_id: str) -> bool:
        if ack["invalidated"]:
            return False
        cur = await c.execute(
            "SELECT 1 FROM documents d WHERE d.doc_id=? AND d.current_rev_id=?",
            (doc_id, ack["rev_id"]),
        )
        if await cur.fetchone() is None:
            return False
        cur = await c.execute(
            "SELECT 1 FROM revisions WHERE rev_id=? AND purged=0",
            (ack["rev_id"],),
        )
        if await cur.fetchone() is None:
            return False
        cur = await c.execute(
            "SELECT 1 FROM purge_events WHERE doc_id=?", (doc_id,)
        )
        return await cur.fetchone() is None

    # ------------------------------------------------------------ 查询 ----
    async def progress(self, course_id: str, user: str) -> dict:
        course = await self.db.get_course(course_id)
        if course is None:
            raise TrainingNotFound("unknown course")
        if user != self.admin:
            if user not in await self.db.list_course_students(course_id):
                raise TrainingForbidden("not enrolled in this course")
        return await self._progress(course_id, user)

    async def _progress(self, course_id: str, user: str) -> dict:
        course = await self.db.get_course(course_id)
        manuals = await self.db.list_course_manuals(course_id)
        acks = {
            row["doc_id"]: row
            for row in await self.db.list_active_acks(course_id, user)
        }
        # 受限资料是否存在有效资格（多门课程共享同一份资料时，任一门即可）。
        has_qual = await self.db.has_valid_qualification_for_doc(
            course["restricted_doc_id"], user
        )
        entries = []
        all_ok = bool(manuals)
        for doc_id in manuals:
            ack = acks.get(doc_id)
            still = ack is not None and await self._ack_still_valid(
                self.db.conn, ack, doc_id
            )
            if not still:
                all_ok = False
            entries.append({
                "doc_id": doc_id,
                "acknowledged": still,
                "rev_id": ack["rev_id"] if ack is not None else None,
                "signed_at": ack["signed_at"] if ack is not None else None,
                # 进度接口只暴露标识与状态，不返回任何手册/资料正文。
                "restricted_material_readable": has_qual,
            })
        quals = await self.db.list_active_qualifications(course_id, user)
        qual = (
            {"qual_id": quals[0]["qual_id"], "issued_at": quals[0]["issued_at"]}
            if quals else None
        )
        return {
            "course_id": course_id,
            "restricted_doc_id": course["restricted_doc_id"],
            "manuals": entries,
            "all_acknowledged": all_ok,
            "qualification": qual,
        }

    async def course_summary(self, course_id: str, user: str) -> dict:
        course = await self.db.get_course(course_id)
        if course is None:
            raise TrainingNotFound("unknown course")
        students = await self.db.list_course_students(course_id)
        if user != self.admin:
            if user not in students:
                raise TrainingForbidden("not enrolled in this course")
        manuals = await self.db.list_course_manuals(course_id)
        view = {
            "course_id": course_id,
            "created_by": course["created_by"],
            "created_at": course["created_at"],
            "restricted_doc_id": course["restricted_doc_id"],
            "manuals": manuals,
        }
        if user == self.admin:
            view["students"] = sorted(students)
        return view
    async def list_courses(self, user: str) -> list[dict]:
        ids: list[str] = []
        if user == self.admin:
            cur = await self.db.conn.execute(
                "SELECT course_id FROM training_courses "
                "WHERE created_by=? ORDER BY created_at, course_id",
                (user,),
            )
            ids = [row["course_id"] for row in await cur.fetchall()]
        for cid in await self.db.courses_for_user(user):
            if cid not in ids:
                ids.append(cid)
        out = []
        for cid in ids:
            summary = await self.course_summary(cid, user)
            summary["progress"] = await self._progress(cid, user)
            out.append(summary)
        return out


# ------------------------------------------------------------------ 失效钩子
async def invalidate_on_revision_change(
    db: DB, c: Any, doc_id: str, rev_id: str, now: float
) -> int:
    """文档产生新现行修订时调用（同一写事务内）。

    所有不是签在这份新修订上的有效签收永久失效；未涉及该文档的签收
    不受影响。相同内容后来再次成为现行修订也是新的 rev_id，旧签收不会
    复活。
    """
    return await db.invalidate_acks_not_for_rev(
        c, doc_id, rev_id, now, "current revision changed"
    )
