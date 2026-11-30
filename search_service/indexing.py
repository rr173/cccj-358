"""自实现的检索与排序（不接外部搜索引擎）。

- 子串匹配：大小写不敏感；计数按"重叠出现"次数（``"aa" in "aaa" -> 2``），
  标题命中次数 + 正文命中次数即为匹配次数 score。
- 候选预筛：每个现行修订在写入时建立小写 trigram 倒排（SQLite 表），
  查询 trigram 取交集；长度不足 3 的查询回退全表扫描。trigram 只是预筛，
  最终仍以真实子串判断与计数为准，杜绝误召回。
- 标签过滤：要求标签集合是文档标签集合的子集（AND），按精确字符串匹配。
- 排序：score 降序、doc_id 升序，完全确定。
"""
from __future__ import annotations

import json
from dataclasses import dataclass
from typing import Optional

from .db import DB


def trigrams(text: str) -> list[str]:
    t = text.lower()
    # set：同一修订内 gram 去重，倒排表更小
    grams = {t[i : i + 3] for i in range(len(t) - 2)}
    return sorted(grams)


def count_overlapping(text: str, needle: str) -> int:
    """统计 needle 在 text 中的重叠出现次数；空 needle 记 0。"""
    if not needle:
        return 0
    n, m = len(text), len(needle)
    if m > n:
        return 0
    total = 0
    for i in range(n - m + 1):
        if text[i : i + m] == needle:
            total += 1
    return total


def match_score(title: str, body: str, needle_lower: str) -> int:
    if not needle_lower:
        return 0
    return (
        count_overlapping(title.lower(), needle_lower)
        + count_overlapping(body.lower(), needle_lower)
    )


def has_substring(title: str, body: str, needle_lower: str) -> bool:
    if not needle_lower:
        return True
    return needle_lower in title.lower() or needle_lower in body.lower()


def tags_match(doc_tags: list[str], required: list[str]) -> bool:
    if not required:
        return True
    return set(required).issubset(set(doc_tags))


@dataclass(frozen=True)
class Match:
    doc_id: str
    rev_id: str
    score: int


async def search_current(
    db: DB, user: str, query: str, required_tags: list[str]
) -> list[Match]:
    """在"当前"状态上检索：只考虑现行、未清除、且用户此刻可读的文档。

    搜索会话在启动瞬间调用一次，结果固化为会话候选；之后的增改与授权
    变化都不再影响该会话。可读 = 普通读权 ∧（非受限资料 ∨ 持有对应课程
    的当前有效资格）。
    """
    readable = await db.accessible_docs(user)
    needle = query.strip().lower()
    q_grams = trigrams(needle)
    prefilter: Optional[set[str]] = (
        await db.trigram_candidate_revs(q_grams) if q_grams else None
    )

    cur = await db.conn.execute(
        "SELECT r.* FROM revisions r JOIN documents d "
        "ON d.current_rev_id = r.rev_id WHERE r.purged=0"
    )
    rows = list(await cur.fetchall())

    matches: list[Match] = []
    for row in rows:
        if row["doc_id"] not in readable:
            continue
        if prefilter is not None and row["rev_id"] not in prefilter:
            continue
        doc_tags = json.loads(row["tags_json"] or "[]")
        if not tags_match(doc_tags, required_tags):
            continue
        title = row["title"] or ""
        body = row["body"] or ""
        if not has_substring(title, body, needle):
            continue
        matches.append(
            Match(
                doc_id=row["doc_id"],
                rev_id=row["rev_id"],
                score=match_score(title, body, needle),
            )
        )

    matches.sort(key=lambda m: (-m.score, m.doc_id))
    return matches
