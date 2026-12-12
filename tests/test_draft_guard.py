# -*- coding: utf-8 -*-
"""草稿桶禁入 · 门闩、争用与压测。

覆盖题面三处风险点：
- 失败测甲：桶状态仍为草稿时，可分片统计计数与关联签发主行都不得增加。
- 失败测乙：分片会话进度页对账不得把草稿桶误标成可正常分片。
- 争用失败测：两路并发连接同时把 BKT-COLD 推向接入/签发，必须串行吸收、主行不双开。
另含批量灌入 + 在线切流压测零失败，以及转正后两页一并放开。
"""
from __future__ import annotations

import contextlib
import json
import threading
from concurrent.futures import ThreadPoolExecutor

import pytest

from http_core import boot, handle
from db import connect
from services import buckets_svc, draft_guard, releases_svc, sessions_svc


@contextlib.contextmanager
def db_conn():
    conn = connect()
    try:
        yield conn
    finally:
        conn.close()


@pytest.fixture()
def world(tmp_path, monkeypatch):
    monkeypatch.setenv("OBJSHARD_DATA", str(tmp_path / "draft"))
    boot()
    status, payload, _ctype, cookie, *_ = handle(
        "POST", "/api/login", {"username": "admin", "password": "admin123"}, {}, {}
    )
    assert status == 200
    token = cookie[1]
    return {"token": token, "cookies": {"objshard_session": token}}


def call(method, path, body=None, cookies=None):
    status, payload, ctype, *_ = handle(method, path, body, cookies or {}, {})
    data = json.loads(payload.decode("utf-8")) if payload else {}
    return status, data


# ---------- 门闩基础口径 ----------

def test_guard_marks_cold_draft_and_excludes_from_shardable(world):
    guard = draft_guard.guard_bundle()
    assert "BKT-COLD" in guard["draft_codes"]
    assert "BKT-COLD" not in guard["shardable_codes"]
    # 草稿与可分片标记严禁并写。
    for row in buckets_svc.list_items():
        if row["bucket_code"] == "BKT-COLD":
            assert row["is_draft"] is True and row["shardable"] is False
        else:
            assert row["shardable"] is True
    # 可分片计数 = 总桶数 - 草稿桶数（种子 5 桶，1 个草稿）。
    assert guard["shardable_count"] == 4
    assert guard["shardable_count"] == buckets_svc.summarize()["shardable_count"]


def test_guard_endpoint_serves_three_pages(world):
    status, data = call("GET", "/api/draft/guard", cookies=world["cookies"])
    assert status == 200
    assert "BKT-COLD" in data["draft_codes"]
    assert data["shardable_count"] >= 1
    assert "草稿桶禁止建立正式分片会话" in data["blocked_actions"]
    # 未登录拒绝。
    anon, body = call("GET", "/api/draft/guard")
    assert anon == 401 and "未登录" in body["error"]


# ---------- 失败测甲：草稿桶上会话与签发计数不得增加 ----------

def test_draft_bucket_rejects_session_creation(world):
    before = sessions_svc.summarize()
    status, data = call(
        "POST",
        "/api/sessions",
        {
            "session_no": "SES-COLD-X",
            "bucket_code": "BKT-COLD",
            "object_key": "cold/x.bin",
            "part_size": 8,
            "declared_parts": 2,
        },
        world["cookies"],
    )
    assert status == 400 and "草稿" in data["error"]
    after = sessions_svc.summarize()
    # 可分片统计计数不得增加，草稿桶拦截计数不进可承载口径。
    assert after["shardable_session_count"] == before["shardable_session_count"]
    assert after["total"] == before["total"]
    with db_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) AS c FROM shard_session WHERE session_no='SES-COLD-X'"
        ).fetchone()["c"] == 0


def test_draft_bucket_rejects_shard_open(world):
    status, data = call(
        "POST",
        "/api/shard/open",
        {"bucket": "BKT-COLD", "object_key": "cold/y.bin"},
        world["cookies"],
    )
    assert status == 200 and data["status"] == "失败" and "草稿" in data["reason"]
    # 未登记桶同样拒绝。
    status, data = call(
        "POST", "/api/shard/open", {"bucket": "BKT-NOPE", "object_key": "z.bin"}, world["cookies"]
    )
    assert data["status"] == "失败" and "登记" in data["reason"]


def test_draft_bucket_rejects_release_and_keeps_sign_count(world):
    # 先造出一条挂在 BKT-COLD 链路上的合并主行（绕过服务写口直接铺账，模拟历史链边）。
    ts = "2026-12-12T00:00:00+08:00"
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO shard_session(session_no, bucket_code, object_key, part_size, declared_parts, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            ["SES-COLD", "BKT-COLD", "cold/o.bin", 8.0, 1.0, "草稿", "冷档历史会话", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO etag_chain(chain_no, session_no, part_count, composite_etag, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["ET-COLD", "SES-COLD", 1.0, "a" * 32 + "-1", "已核对", "冷档链", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO merge_complete(merge_no, chain_no, object_etag, merged_bytes, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["MRG-COLD", "ET-COLD", "a" * 32 + "-1", 8.0, "待出站", "冷档合并", "seeder", ts, ts],
        )
        conn.commit()
    guard_before = draft_guard.guard_bundle()
    status, data = call(
        "POST",
        "/api/releases",
        {"sign_no": "OUT-COLD", "merge_no": "MRG-COLD", "signer": "值班员", "ticket": "T-COLD"},
        world["cookies"],
    )
    assert status == 400 and "草稿" in data["error"]
    with db_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) AS c FROM outbound_sign WHERE sign_no='OUT-COLD'"
        ).fetchone()["c"] == 0
    guard_after = draft_guard.guard_bundle()
    # 正式/影子/总票数一个都不能涨。
    assert guard_after["total_sign_count"] == guard_before["total_sign_count"]
    assert guard_after["formal_sign_count"] == guard_before["formal_sign_count"]
    assert guard_after["shadow_count"] == guard_before["shadow_count"]
    # 未登记合并边也拒。
    status, data = call(
        "POST",
        "/api/releases",
        {"sign_no": "OUT-GHOST", "merge_no": "MRG-MISSING", "signer": "值班员", "ticket": "T-X"},
        world["cookies"],
    )
    assert status == 400 and "合并主行" in data["error"]


# ---------- 失败测乙：会话进度页不得把草稿桶算进可分片 ----------

def test_sessions_summary_excludes_draft_bucket(world):
    summary = sessions_svc.summarize()
    assert "BKT-COLD" not in summary["shardable_codes"]
    assert "BKT-COLD" in summary["draft_bucket_codes"]
    assert summary["shardable_bucket_count"] == draft_guard.guard_bundle()["shardable_count"]
    # 门闩接口与桶册汇总、会话汇总三处票数一致。
    assert summary["shardable_bucket_count"] == buckets_svc.summarize()["shardable_count"]


def test_triage_and_snapshot_flag_draft(world):
    from services.shard_gate import snapshot, triage

    texts = " ".join(i["text"] + i["ref"] for i in triage()["items"])
    assert "BKT-COLD" in texts and "草稿桶禁入" in texts
    snap = snapshot("BKT-COLD")
    guard = snap["draft_guard"]
    assert "BKT-COLD" in guard["draft_codes"]
    assert "BKT-COLD" not in guard["shardable_codes"]


# ---------- 转正后两页一并放开；影子签发识别 ----------

def test_promotion_opens_session_and_release_together(world):
    # 转正 BKT-COLD。
    with db_conn() as conn:
        row = conn.execute("SELECT id FROM bucket_book WHERE bucket_code='BKT-COLD'").fetchone()
        bucket_id = int(row["id"])
    buckets_svc.update_status(bucket_id, "进行中", "admin")
    assert draft_guard.bucket_status("BKT-COLD") == "进行中"
    assert "BKT-COLD" in draft_guard.shardable_codes()

    # 会话页放开。
    status, data = call(
        "POST",
        "/api/sessions",
        {
            "session_no": "SES-COLD-OK",
            "bucket_code": "BKT-COLD",
            "object_key": "cold/o.bin",
            "part_size": 8,
            "declared_parts": 1,
        },
        world["cookies"],
    )
    assert status == 200 and data["item"]["bucket_code"] == "BKT-COLD"

    # 铺完整链边后签发放开。
    ts = "2026-12-12T00:00:00+08:00"
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO etag_chain(chain_no, session_no, part_count, composite_etag, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["ET-COLD-OK", "SES-COLD-OK", 1.0, "b" * 32 + "-1", "已核对", "冷档链", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO merge_complete(merge_no, chain_no, object_etag, merged_bytes, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["MRG-COLD-OK", "ET-COLD-OK", "b" * 32 + "-1", 8.0, "待出站", "冷档合并", "seeder", ts, ts],
        )
        conn.commit()
    status, data = call(
        "POST",
        "/api/releases",
        {"sign_no": "OUT-COLD-OK", "merge_no": "MRG-COLD-OK", "signer": "值班员", "ticket": "T-OK"},
        world["cookies"],
    )
    assert status == 200 and data["item"]["sign_no"] == "OUT-COLD-OK"
    guard = draft_guard.guard_bundle()
    assert guard["formal_sign_count"] >= 1
    assert all(s["sign_no"] != "OUT-COLD-OK" or not s["is_shadow"] for s in guard["shadow_signs"])


def test_seed_out_ok_is_not_shadow(world):
    # 种子 OUT-OK 沿 MRG-OK→ET-OK→SES-OK→BKT-HOT（非草稿），必须算正式票。
    guard = draft_guard.guard_bundle()
    assert guard["formal_sign_count"] == 1
    assert guard["shadow_count"] == 0
    rows = releases_svc.list_items()
    out_ok = next(r for r in rows if r["sign_no"] == "OUT-OK")
    assert out_ok["is_shadow"] is False and out_ok["bucket_code"] == "BKT-HOT"


# ---------- 争用失败测：两路并发推 BKT-COLD，串行吸收、主行不双开 ----------

def test_concurrent_promotion_and_signing_serialized(world):
    with db_conn() as conn:
        cold_id = int(conn.execute(
            "SELECT id FROM bucket_book WHERE bucket_code='BKT-COLD'"
        ).fetchone()["id"])
        # 冷档合并边。
        ts = "2026-12-12T00:00:00+08:00"
        conn.execute(
            "INSERT INTO shard_session(session_no, bucket_code, object_key, part_size, declared_parts, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            ["SES-C", "BKT-COLD", "c/o.bin", 8.0, 1.0, "草稿", "冷档", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO etag_chain(chain_no, session_no, part_count, composite_etag, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["ET-C", "SES-C", 1.0, "c" * 32 + "-1", "已核对", "冷档链", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO merge_complete(merge_no, chain_no, object_etag, merged_bytes, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["MRG-C", "ET-C", "c" * 32 + "-1", 8.0, "待出站", "冷档合并", "seeder", ts, ts],
        )
        conn.commit()

    sign_payload = {"sign_no": "OUT-RACE", "merge_no": "MRG-C", "signer": "值班员", "ticket": "T-RACE"}

    # 确定性交错一：写锁被占住（模拟另一路管理请求正在推进），签发路必须排队，
    # 且在桶仍为草稿的判定时刻被门闩拦截、零行落库。
    entered = threading.Event()
    release = threading.Event()
    sign_result = {}

    def hold_lock():
        with draft_guard.WRITE_LOCK:
            entered.set()
            release.wait(timeout=5)

    def queued_sign():
        entered.wait(timeout=5)
        sign_result["status"], sign_result["data"] = call(
            "POST", "/api/releases", sign_payload, world["cookies"]
        )

    holder = threading.Thread(target=hold_lock)
    waiter = threading.Thread(target=queued_sign)
    holder.start(); waiter.start()
    # 等签发路进入排队（此时桶状态确定仍是草稿），再放开锁让它在锁内跑门闩。
    waiter.join(timeout=2)
    assert waiter.is_alive()  # 锁未释放前写口只能排队
    release.set()
    holder.join(); waiter.join()
    assert sign_result["status"] == 400 and "草稿" in sign_result["data"]["error"]
    with db_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) AS c FROM outbound_sign WHERE sign_no='OUT-RACE'"
        ).fetchone()["c"] == 0
        assert conn.execute(
            "SELECT status FROM bucket_book WHERE id=?", (cold_id,)
        ).fetchone()["status"] == "草稿"

    # 确定性交错二：转正先完成并释放写锁，签发路随后进入 → 放行且仅一张正式票。
    buckets_svc.update_status(cold_id, "进行中", "admin")
    status_ok, data_ok = call("POST", "/api/releases", sign_payload, world["cookies"])
    assert status_ok == 200 and data_ok["item"]["sign_no"] == "OUT-RACE"
    with db_conn() as conn:
        assert conn.execute(
            "SELECT COUNT(*) AS c FROM outbound_sign WHERE sign_no='OUT-RACE'"
        ).fetchone()["c"] == 1
        assert conn.execute(
            "SELECT status FROM bucket_book WHERE id=?", (cold_id,)
        ).fetchone()["status"] == "进行中"


def test_write_lock_serializes_management_requests(world):
    # 写锁互斥性：持锁期间另一路管理写口必须排队，不能穿插覆盖主行。
    entered = threading.Event()
    release = threading.Event()
    observed_during_lock = []

    def hold():
        with draft_guard.WRITE_LOCK:
            entered.set()
            release.wait(timeout=5)

    def try_write():
        entered.wait(timeout=5)
        # 锁被占着时尝试非阻塞获取，应当失败，证明写口确实串行。
        acquired = draft_guard.WRITE_LOCK.acquire(blocking=False)
        observed_during_lock.append(acquired)
        if acquired:
            draft_guard.WRITE_LOCK.release()

    t1 = threading.Thread(target=hold)
    t2 = threading.Thread(target=try_write)
    t1.start(); t2.start(); t2.join()
    release.set(); t1.join()
    assert observed_during_lock == [False]


def test_concurrent_duplicate_sign_is_idempotent_not_double_open(world):
    # 先在正式桶 BKT-HOT 上铺一条未被占用的合并主行。
    ts = "2026-12-12T00:00:00+08:00"
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO shard_session(session_no, bucket_code, object_key, part_size, declared_parts, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            ["SES-DUP", "BKT-HOT", "hot/dup.bin", 8.0, 1.0, "进行中", "热档", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO etag_chain(chain_no, session_no, part_count, composite_etag, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["ET-DUP", "SES-DUP", 1.0, "e" * 32 + "-1", "已核对", "热档链", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO merge_complete(merge_no, chain_no, object_etag, merged_bytes, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["MRG-DUP", "ET-DUP", "e" * 32 + "-1", 8.0, "待出站", "热档合并", "seeder", ts, ts],
        )
        conn.commit()

    # 两路用同一签发号 + 同一合并边并发签发。
    barrier = threading.Barrier(2)
    results = []

    def fire():
        barrier.wait()
        status, data = call(
            "POST",
            "/api/releases",
            {"sign_no": "OUT-DUP", "merge_no": "MRG-DUP", "signer": "值班员", "ticket": "T-DUP"},
            world["cookies"],
        )
        results.append((status, data))

    threads = [threading.Thread(target=fire) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    with db_conn() as conn:
        count = conn.execute(
            "SELECT COUNT(*) AS c FROM outbound_sign WHERE sign_no='OUT-DUP'"
        ).fetchone()["c"]
        merge_count = conn.execute(
            "SELECT COUNT(*) AS c FROM outbound_sign WHERE merge_no='MRG-DUP'"
        ).fetchone()["c"]
    # 同号幂等吸收，同一合并主行禁止双开。
    assert count == 1
    assert merge_count == 1
    assert all(status == 200 for status, _ in results)


# ---------- 批量灌入 + 在线切流压测：拦截与正常流量全部零失败 ----------

def test_bulk_draft_flood_and_normal_traffic_zero_failure(world):
    # 先登记一批正式桶供正常流量使用。
    for i in range(6):
        buckets_svc.create_item(
            {
                "bucket_code": f"BKT-LIVE-{i}",
                "region_code": "华东",
                "quota_gb": 10,
                "storage_class": "标准",
                "status": "进行中",
            },
            "admin",
        )

    jobs: list[tuple[str, dict]] = []
    # 30 个打草稿桶的非法会话请求（应全部 400 拦截）。
    for i in range(30):
        jobs.append(
            (
                "blocked-session",
                {
                    "session_no": f"SES-FLOOD-{i}",
                    "bucket_code": "BKT-COLD",
                    "object_key": f"cold/{i}.bin",
                    "part_size": 8,
                    "declared_parts": 2,
                },
            )
        )
    # 30 个打正式桶的合法会话请求（应全部 200）。
    for i in range(30):
        jobs.append(
            (
                "ok-session",
                {
                    "session_no": f"SES-LIVE-{i}",
                    "bucket_code": f"BKT-LIVE-{i % 6}",
                    "object_key": f"live/{i}.bin",
                    "part_size": 8,
                    "declared_parts": 2,
                },
            )
        )
    # 20 个打草稿合并边的非法签发请求（应全部 400）。
    ts = "2026-12-12T00:00:00+08:00"
    with db_conn() as conn:
        conn.execute(
            "INSERT INTO shard_session(session_no, bucket_code, object_key, part_size, declared_parts, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?,?)",
            ["SES-FLOOD-C", "BKT-COLD", "cold/f.bin", 8.0, 1.0, "草稿", "冷档", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO etag_chain(chain_no, session_no, part_count, composite_etag, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["ET-FLOOD-C", "SES-FLOOD-C", 1.0, "d" * 32 + "-1", "已核对", "冷档链", "seeder", ts, ts],
        )
        conn.execute(
            "INSERT INTO merge_complete(merge_no, chain_no, object_etag, merged_bytes, status, note, actor, created_at, updated_at) VALUES (?,?,?,?,?,?,?,?,?)",
            ["MRG-FLOOD-C", "ET-FLOOD-C", "d" * 32 + "-1", 8.0, "待出站", "冷档合并", "seeder", ts, ts],
        )
        conn.commit()
    for i in range(20):
        jobs.append(
            (
                "blocked-sign",
                {"sign_no": f"OUT-FLOOD-{i}", "merge_no": "MRG-FLOOD-C", "signer": "值班员", "ticket": f"T-{i}"},
            )
        )

    failures = []

    def run(job):
        kind, body = job
        path = "/api/releases" if kind.endswith("sign") else "/api/sessions"
        status, data = call("POST", path, body, world["cookies"])
        return kind, status, data

    with ThreadPoolExecutor(max_workers=8) as pool:
        for kind, status, data in pool.map(run, jobs):
            if kind.startswith("blocked"):
                if status != 400:
                    failures.append(f"{kind} 应拦截却返回 {status}: {data}")
            elif status != 200:
                failures.append(f"{kind} 应放行却返回 {status}: {data}")

    assert not failures, failures

    # 账实核对：非法请求零落库，合法请求全数落库，可分片计数不被草稿污染。
    with db_conn() as conn:
        blocked_sessions = conn.execute(
            "SELECT COUNT(*) AS c FROM shard_session WHERE bucket_code='BKT-COLD'"
        ).fetchone()["c"]
        live_sessions = conn.execute(
            "SELECT COUNT(*) AS c FROM shard_session WHERE session_no LIKE 'SES-LIVE-%'"
        ).fetchone()["c"]
        blocked_signs = conn.execute(
            "SELECT COUNT(*) AS c FROM outbound_sign WHERE merge_no='MRG-FLOOD-C'"
        ).fetchone()["c"]
    assert blocked_sessions == 1  # 只有压测前手工铺的 SES-FLOOD-C
    assert live_sessions == 30
    assert blocked_signs == 0

    guard = draft_guard.guard_bundle()
    summary = sessions_svc.summarize()
    assert "BKT-COLD" not in summary["shardable_codes"]
    # 跨页票数对得上：桶册可分片数 == 门闩可分片数 == 会话页口径。
    assert guard["shardable_count"] == summary["shardable_bucket_count"]
    assert guard["total_sign_count"] == releases_svc.summarize()["total"]
