# -*- coding: utf-8 -*-
"""草稿桶门闩 · 把未定稿桶与正式写入彻底隔开。

口径（三处页面共用，保证跨页票数对得上）：
- 桶册中 status == 草稿 的桶为草稿桶：既不能建立正式分片会话，也不能凭其签发出站票据。
- 只有在册且非草稿的桶才计入可分片范围；草稿标记与可分片标记严禁并写。
- 出站签发必须引用已登记的合并主行，且该主行沿链回溯到的桶为在册非草稿桶，
  否则该签发行只能算“影子签发”，不得作为正式出站凭证。
- WRITE_LOCK 为进程内串行门闩：桶册、分片会话、出站签发的写口在同一把锁内完成
  读-校-写，避免两路并发管理请求互相覆盖主行、账实跑偏。
"""
from __future__ import annotations

import threading
from typing import Any

from db import connect

DRAFT_STATUS = "草稿"

# 进程内写锁：Tornado 单进程内所有管理写口共用，重入锁便于同线程嵌套调用。
WRITE_LOCK = threading.RLock()


class DraftBucketError(ValueError):
    """草稿桶禁入或关联边不合法时抛出，HTTP 层按 400 处理。"""


def _rows(conn, sql: str, params: tuple = ()) -> list[dict[str, Any]]:
    return [dict(row) for row in conn.execute(sql, params).fetchall()]


def bucket_status(bucket_code: str) -> str | None:
    """返回桶当前状态；桶不在册返回 None。"""
    code = str(bucket_code or "").strip()
    if not code:
        return None
    with connect() as conn:
        row = conn.execute(
            "SELECT status FROM bucket_book WHERE bucket_code=? ORDER BY id DESC LIMIT 1",
            (code,),
        ).fetchone()
    return str(row["status"]) if row else None


def is_draft_bucket(bucket_code: str) -> bool:
    return bucket_status(bucket_code) == DRAFT_STATUS


def ensure_bucket_active(bucket_code: str, *, scene: str) -> None:
    """正式写入入口统一门闩：桶不在册或仍为草稿一律拒绝。"""
    code = str(bucket_code or "").strip()
    if not code:
        raise DraftBucketError(f"{scene}拒绝：桶代号不能为空")
    status = bucket_status(code)
    if status is None:
        raise DraftBucketError(f"{scene}拒绝：桶 {code} 尚未在桶册登记")
    if status == DRAFT_STATUS:
        raise DraftBucketError(
            f"{scene}拒绝：桶 {code} 仍为草稿态，配额与分片编码边界尚未生效，禁入正式写入"
        )


def list_buckets() -> list[dict[str, Any]]:
    with connect() as conn:
        return _rows(conn, "SELECT * FROM bucket_book ORDER BY id")


def draft_buckets() -> list[dict[str, Any]]:
    return [row for row in list_buckets() if str(row.get("status") or "") == DRAFT_STATUS]


def draft_codes() -> list[str]:
    return [str(row.get("bucket_code") or "") for row in draft_buckets()]


def shardable_buckets() -> list[dict[str, Any]]:
    """可分片桶 = 在册且非草稿。草稿桶永远不会被计入。"""
    return [row for row in list_buckets() if str(row.get("status") or "") != DRAFT_STATUS]


def shardable_codes() -> list[str]:
    return [str(row.get("bucket_code") or "") for row in shardable_buckets()]


def _bucket_of_merge(conn, merge_no: str) -> str | None:
    """沿 合并 → ETag链 → 分片会话 回溯合并主行所属桶。"""
    merge = conn.execute(
        "SELECT chain_no FROM merge_complete WHERE merge_no=? ORDER BY id DESC LIMIT 1",
        (merge_no,),
    ).fetchone()
    if not merge:
        return None
    chain = conn.execute(
        "SELECT session_no FROM etag_chain WHERE chain_no=? ORDER BY id DESC LIMIT 1",
        (merge["chain_no"],),
    ).fetchone()
    if not chain:
        return None
    session = conn.execute(
        "SELECT bucket_code FROM shard_session WHERE session_no=? ORDER BY id DESC LIMIT 1",
        (chain["session_no"],),
    ).fetchone()
    return str(session["bucket_code"]) if session else None


def classify_release(sign: dict[str, Any]) -> dict[str, Any]:
    """给单条签发行打上正式/影子标记，不改动表结构。"""
    out = dict(sign)
    with connect() as conn:
        bucket_code = _bucket_of_merge(conn, str(sign.get("merge_no") or ""))
        bucket_st = (
            conn.execute(
                "SELECT status FROM bucket_book WHERE bucket_code=?",
                (bucket_code,),
            ).fetchone()["status"]
            if bucket_code
            else None
        )
    reason = ""
    shadow = False
    if bucket_code is None:
        shadow = True
        reason = "合并主行缺失或链路无法回溯到桶，按影子签发隔离"
    elif bucket_st is None:
        shadow = True
        reason = f"关联桶 {bucket_code} 已不在桶册，按影子签发隔离"
    elif bucket_st == DRAFT_STATUS:
        shadow = True
        reason = f"关联桶 {bucket_code} 仍为草稿态，影子签发不得作为正式出站凭证"
    out["bucket_code"] = bucket_code or ""
    out["is_shadow"] = shadow
    out["shadow_reason"] = reason
    return out


def list_releases_classified(limit: int = 500) -> list[dict[str, Any]]:
    """单连接批量分类，避免压测时逐行开连接。"""
    with connect() as conn:
        rows = _rows(conn, "SELECT * FROM outbound_sign ORDER BY id DESC LIMIT ?", (limit,))
        bucket_status_map = {
            str(r["bucket_code"]): str(r["status"])
            for r in conn.execute("SELECT bucket_code, status FROM bucket_book").fetchall()
        }

        def bucket_of(merge_no: str) -> str | None:
            merge = conn.execute(
                "SELECT chain_no FROM merge_complete WHERE merge_no=? ORDER BY id DESC LIMIT 1",
                (merge_no,),
            ).fetchone()
            if not merge:
                return None
            chain = conn.execute(
                "SELECT session_no FROM etag_chain WHERE chain_no=? ORDER BY id DESC LIMIT 1",
                (merge["chain_no"],),
            ).fetchone()
            if not chain:
                return None
            session = conn.execute(
                "SELECT bucket_code FROM shard_session WHERE session_no=? ORDER BY id DESC LIMIT 1",
                (chain["session_no"],),
            ).fetchone()
            return str(session["bucket_code"]) if session else None

        classified = []
        for row in rows:
            out = dict(row)
            bucket_code = bucket_of(str(row.get("merge_no") or ""))
            shadow = False
            reason = ""
            if bucket_code is None:
                shadow, reason = True, "合并主行缺失或链路无法回溯到桶，按影子签发隔离"
            elif bucket_code not in bucket_status_map:
                shadow, reason = True, f"关联桶 {bucket_code} 已不在桶册，按影子签发隔离"
            elif bucket_status_map[bucket_code] == DRAFT_STATUS:
                shadow, reason = True, f"关联桶 {bucket_code} 仍为草稿态，影子签发不得作为正式出站凭证"
            out["bucket_code"] = bucket_code or ""
            out["is_shadow"] = shadow
            out["shadow_reason"] = reason
            classified.append(out)
    return classified


def ensure_release_edge(payload: dict[str, Any]) -> None:
    """出站签发写入门闩：合并边必须存在，且回溯到的桶在册、非草稿。"""
    merge_no = str((payload or {}).get("merge_no") or "").strip()
    if not merge_no:
        raise DraftBucketError("出站签发拒绝：合并号不能为空")
    with connect() as conn:
        bucket_code = _bucket_of_merge(conn, merge_no)
        merge_exists = conn.execute(
            "SELECT 1 FROM merge_complete WHERE merge_no=? LIMIT 1",
            (merge_no,),
        ).fetchone()
    if not merge_exists:
        raise DraftBucketError(f"出站签发拒绝：合并主行 {merge_no} 未登记，不能签发")
    if bucket_code is None:
        raise DraftBucketError(
            f"出站签发拒绝：合并主行 {merge_no} 无法沿链回溯到在册桶"
        )
    ensure_bucket_active(bucket_code, scene="出站签发")


def guard_bundle() -> dict[str, Any]:
    """三页共用的草稿禁入口径快照，也是跨页对账依据。"""
    drafts = draft_buckets()
    shardable = shardable_buckets()
    releases = list_releases_classified()
    shadows = [row for row in releases if row.get("is_shadow")]
    formal = [row for row in releases if not row.get("is_shadow")]
    return {
        "title": "草稿桶禁入门闩",
        "draft_status": DRAFT_STATUS,
        "draft_buckets": drafts,
        "draft_codes": [str(row.get("bucket_code") or "") for row in drafts],
        "shardable_buckets": shardable,
        "shardable_codes": [str(row.get("bucket_code") or "") for row in shardable],
        "shardable_count": len(shardable),
        "blocked_actions": [
            "草稿桶禁止建立正式分片会话",
            "草稿桶禁止签发出站票据",
            "草稿桶不计入可分片范围",
        ],
        "shadow_signs": shadows,
        "shadow_count": len(shadows),
        "formal_sign_count": len(formal),
        "total_sign_count": len(releases),
    }
