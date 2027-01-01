"""P2-05 固定种子随机操作测试与不变量检查器（含可打印/可重放失败种子）。

用法（重放某个失败种子）：
    .venv\\Scripts\\python.exe tests\\test_randomized.py --seed 12345 --steps 80
"""

from __future__ import annotations

import argparse
import json
import random
import sqlite3
import sys
import time
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

# 支持直接以脚本运行（python tests/test_randomized.py --seed ...）时找到仓库根目录下的 app 与 tests 包
_REPO_ROOT = str(Path(__file__).resolve().parents[1])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

import pytest

from app.clock import FakeClock
from app.effects import EffectSink
from app.errors import (
    IdempotencyConflictError,
    InvalidTaskStateError,
    TaskNotFoundError,
)
from app.model import ATTEMPT_STATUS_FOR_FAILURE, FailureKind, TaskStatus
from app.store import TaskStore
from tests.conftest import START_MS, make_params, open_raw, raw_scalar

_TERMINAL_STATUSES = {"succeeded", "dead_letter", "cancelled"}
_ATTEMPT_EVENT_TYPES = {"task_claimed", "task_retrying", "task_dead_letter", "task_succeeded"}


# ---------------------------------------------------------------------------
# 不变量检查器（基于单个只读一致性快照，并发写期间也可安全调用而不产生撕裂误报）
# ---------------------------------------------------------------------------


def _load_snapshot(db_path: str | Path):
    conn = sqlite3.connect(str(db_path), timeout=10.0, isolation_level=None)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute("BEGIN")  # 延迟只读事务：首次 SELECT 建立一致性读快照
        fk_violations = [dict(r) for r in conn.execute("PRAGMA foreign_key_check").fetchall()]
        tasks = [dict(r) for r in conn.execute("SELECT * FROM tasks").fetchall()]
        attempts = [
            dict(r) for r in conn.execute("SELECT * FROM attempts ORDER BY task_id, attempt_no").fetchall()
        ]
        events = [dict(r) for r in conn.execute("SELECT * FROM events ORDER BY seq").fetchall()]
        effects = [dict(r) for r in conn.execute("SELECT * FROM effects ORDER BY effect_key").fetchall()]
    finally:
        if conn.in_transaction:
            conn.rollback()
        conn.close()
    return fk_violations, tasks, attempts, events, effects


def check_all_invariants(db_path: str | Path) -> dict:
    """直接对持久化表检查计划 6.3 的全部 7 条不变量，返回规模统计。

    任何一条不满足立即抛 AssertionError（附具体 task_id 和原因）。
    """
    fk_violations, tasks, attempts, events, effects = _load_snapshot(db_path)

    # 基础外键完整性
    assert fk_violations == [], f"foreign_key_check 发现外键违规: {fk_violations[:5]}"

    # 不变量 1：创建幂等唯一（idempotency_key 全局唯一）
    by_task: dict[str, dict] = {}
    idem_keys: list[str] = []
    for t in tasks:
        assert t["id"] not in by_task, f"重复 task.id: {t['id']}"
        by_task[t["id"]] = t
        idem_keys.append(t["idempotency_key"])
        assert t["status"] in ("pending", "running", "retrying", "succeeded", "dead_letter", "cancelled"), (
            f"非法任务状态: {t['id']} status={t['status']}"
        )
    assert len(idem_keys) == len(set(idem_keys)), "存在重复 idempotency_key"

    by_task_attempts: dict[str, list[dict]] = defaultdict(list)
    for a in attempts:
        by_task_attempts[a["task_id"]].append(a)
        # 尝试行自身字段自洽
        st = a["status"]
        if st == "running":
            assert a["finished_at_ms"] is None and a["error_kind"] is None, f"running 尝试字段异常: {a['id']}"
        elif st == "succeeded":
            assert a["finished_at_ms"] is not None and a["error_kind"] is None, f"succeeded 尝试字段异常: {a['id']}"
        elif st in ("failed_retryable", "failed_permanent", "timed_out"):
            assert a["finished_at_ms"] is not None and a["error_kind"] is not None, f"失败尝试缺结束时间/类型: {a['id']}"
        else:
            raise AssertionError(f"未知尝试状态 {st}: {a['id']}")

    for a in attempts:
        assert a["task_id"] in by_task, f"尝试指向不存在任务: {a['id']}"

    # 不变量 2/3/4/5：逐任务检查尝试、令牌、预算、终态
    for tid, t in by_task.items():
        t_atts = by_task_attempts[tid]
        assert t["attempts_used"] == len(t_atts), (
            f"不变量5违反(attempts_used != 尝试行数): task={tid} used={t['attempts_used']} rows={len(t_atts)}"
        )
        nos = [a["attempt_no"] for a in t_atts]
        assert nos == list(range(1, len(t_atts) + 1)), (
            f"尝试编号不连续/复用: task={tid} attempt_nos={nos}"
        )
        assert t["attempts_used"] <= t["max_attempts"], f"尝试超出预算: task={tid}"

        running = [a for a in t_atts if a["status"] == "running"]
        succeeded = [a for a in t_atts if a["status"] == "succeeded"]
        assert len(running) <= 1, f"不变量2违反(多个 running 执行者): task={tid}"
        assert len(succeeded) <= 1, f"不变量5违反(多条 succeeded 尝试): task={tid}"

        st = t["status"]
        if st == "running":
            assert len(running) == 1 and t["current_attempt_id"] == running[0]["id"], (
                f"running 任务缺少匹配的执行尝试: task={tid}"
            )
        elif st == "cancelled":
            assert len(running) <= 1, f"cancelled 任务有多个 running 尝试: task={tid}"
        else:
            assert len(running) == 0, f"非 running 任务残留 running 尝试: task={tid} status={st}"

        if st == "succeeded":
            assert len(succeeded) == 1 and succeeded[0]["attempt_no"] == t["attempts_used"], (
                f"succeeded 任务的最后成功尝试不唯一或不在最后一次: task={tid}"
            )
        else:
            assert len(succeeded) == 0, f"非 succeeded 任务却有 succeeded 尝试: task={tid}"

        if st == "dead_letter":
            assert t["attempts_used"] >= 1, f"从未执行过的任务进入 dead_letter: task={tid}"

        if t["attempts_used"] == 0:
            assert t["current_attempt_id"] is None, f"attempts_used=0 但 current_attempt_id 非空: {tid}"
        else:
            assert t["current_attempt_id"] == t_atts[-1]["id"], (
                f"current_attempt_id 未指向最新尝试: task={tid}"
            )

        if st in _TERMINAL_STATUSES:
            assert t["finished_at_ms"] is not None, f"终态任务缺 finished_at_ms: task={tid}"
        else:
            assert t["finished_at_ms"] is None, f"非终态任务却写 finished_at_ms: task={tid}"

    # 不变量 7 + 不变量 4：事件流可解释每一次状态改变，且终态不被改写（死信仅允许 task_redrive 例外）
    by_task_events: dict[str, list[dict]] = defaultdict(list)
    seqs = []
    for e in events:
        seqs.append(e["seq"])
        assert e["task_id"] in by_task, f"事件指向不存在任务: seq={e['seq']} task={e['task_id']}"
        by_task_events[e["task_id"]].append(e)
    for prev, cur in zip(seqs, seqs[1:]):
        assert cur > prev, f"事件 seq 非严格递增: {prev} -> {cur}"

    for tid, t in by_task.items():
        t_evs = by_task_events[tid]
        assert len(t_evs) >= 1, f"任务没有任何创建/状态事件: task={tid}"
        first = t_evs[0]
        assert first["event_type"] == "task_created" and first["attempt_id"] is None, (
            f"首事件不是 task_created: task={tid} type={first['event_type']}"
        )
        p0 = json.loads(first["payload_json"])
        assert p0.get("from_status") is None and p0.get("to_status") == "pending", (
            f"task_created 事件状态异常: task={tid} payload={p0}"
        )

        attempt_ids = {a["id"] for a in by_task_attempts[tid]}
        expected = "pending"
        for e in t_evs[1:]:
            p = json.loads(e["payload_json"])
            assert p.get("from_status") == expected and p.get("to_status") != expected, (
                f"事件链断裂/原地踏步: task={tid} seq={e['seq']} "
                f"expect_from={expected} got={p.get('from_status')}->{p.get('to_status')}"
            )
            if expected in ("succeeded", "cancelled"):
                raise AssertionError(
                    f"不变量4违反(终态被后续事件改写): task={tid} terminal={expected} -> {p.get('to_status')} at seq={e['seq']}"
                )
            if expected == "dead_letter":
                assert e["event_type"] == "task_redrive", (
                    f"dead_letter 只能由人工重投离开，出现非法转换事件: task={tid} type={e['event_type']}"
                )
            if e["event_type"] in _ATTEMPT_EVENT_TYPES:
                assert e["attempt_id"] is not None and e["attempt_id"] in attempt_ids, (
                    f"状态事件缺少有效关联尝试: task={tid} seq={e['seq']} type={e['event_type']}"
                )
            elif e["attempt_id"] is not None:
                assert e["attempt_id"] in attempt_ids, f"事件 attempt_id 不属于本任务: seq={e['seq']}"
            expected = p["to_status"]

        assert expected == t["status"], (
            f"不变量7违反(事件链终点与当前状态不一致): task={tid} 事件推导={expected} 表内={t['status']}"
        )

    # 不变量 6：受控效果唯一与稳定效果键
    effect_keys = [e["effect_key"] for e in effects]
    effect_tids = [e["task_id"] for e in effects]
    assert len(effect_keys) == len(set(effect_keys)), "effects 表存在重复 effect_key"
    assert len(effect_tids) == len(set(effect_tids)), f"不变量6违反(同一任务多条效果): {effect_tids}"
    for e in effects:
        assert e["effect_key"] == e["task_id"], (
            f"效果键不是稳定逻辑任务键: effect_key={e['effect_key']} task_id={e['task_id']}"
        )
        assert e["task_id"] in by_task, f"效果指向不存在的任务: {e}"
        json.loads(e["result_json"])  # 必须是合法 JSON

    return {
        "task_count": len(tasks),
        "attempt_count": len(attempts),
        "event_count": len(events),
        "effect_count": len(effects),
    }


# ---------------------------------------------------------------------------
# 随机操作上下文、生成器与单步精确 Oracle
# ---------------------------------------------------------------------------


class _RandomContext:
    def __init__(self, db_path: str | Path, seed: int) -> None:
        self.seed = seed
        self.clock = FakeClock(START_MS)
        self.store = TaskStore(db_path, clock=self.clock)
        self.sink = EffectSink(self.store)
        self.rng = random.Random(seed)
        self.key_by_tid: dict[str, str] = {}
        self.known_tids: list[str] = []
        self.created_params: list[dict] = []
        self.known_tokens: list[tuple[str, str]] = []
        self.key_counter = 0
        self.trace: list = []
        self.op_counts: Counter = Counter()
        self.checks_passed = 0

    def record_claim_token(self, claim) -> None:
        if claim is not None:
            self.known_tokens.append((claim.task_id, claim.attempt_id))

    def pick_task_id(self) -> str:
        return self.rng.choice(self.known_tids)

    def pick_token(self) -> tuple[str, str]:
        r = self.rng.random()
        tid: str | None = None
        aid: str | None = None
        if self.known_tokens and r < 0.60:
            tid, aid = self.rng.choice(self.known_tokens)
        else:
            tid = self.pick_task_id()
            t = self.store.get_task(tid)
            if t is not None and t.current_attempt_id and r < 0.85:
                aid = t.current_attempt_id
            elif self.known_tokens:
                _, aid = self.rng.choice(self.known_tokens)
            else:
                aid = f"fake-token-{self.seed}-{self.key_counter}"

        # 8% 概率故意张冠李戴（拿 A 任务的 token 去交 B 任务）
        if len(self.known_tids) > 1 and self.rng.random() < 0.08:
            other = self.rng.choice([x for x in self.known_tids if x != tid])
            tid = other
        return tid, aid  # type: ignore[return-value]


def _generate_step_op(ctx: _RandomContext, step_index: int) -> dict:
    rng = ctx.rng
    if not ctx.known_tids:
        return {"kind": "enqueue", "mode": "new"}

    kind = rng.choices(
        population=[
            "enqueue", "claim", "complete", "fail_retryable", "fail_timeout",
            "fail_permanent", "redrive", "effect_write", "cancel", "clock_tick",
        ],
        weights=[10, 18, 13, 13, 7, 7, 11, 10, 4, 7],
        k=1,
    )[0]

    if kind == "enqueue":
        r = rng.random()
        if ctx.created_params and r < 0.25:
            return {"kind": "enqueue", "mode": "replay_same", "params": dict(rng.choice(ctx.created_params))}
        if ctx.created_params and r < 0.38:
            p = dict(rng.choice(ctx.created_params))
            p["name"] = f"{p['name']}-mutated-{step_index}"  # 改语义字段必改指纹
            return {"kind": "enqueue", "mode": "replay_conflict", "params": p}
        return {"kind": "enqueue", "mode": "new"}

    if kind == "claim":
        return {"kind": "claim", "worker_id": f"rw-{rng.randint(1, 6)}"}

    if kind in ("complete", "fail_retryable", "fail_timeout", "fail_permanent"):
        tid, aid = ctx.pick_token()
        delay_ms = rng.choice([0, 20, 100, 300])
        return {"kind": kind, "task_id": tid, "attempt_id": aid, "retry_delay_ms": delay_ms}

    if kind == "redrive":
        if rng.random() < 0.10:
            tid = f"missing-task-{step_index}"
        else:
            tid = ctx.pick_task_id()
        return {
            "kind": "redrive",
            "task_id": tid,
            "extra_attempts": rng.choice([1, 1, 2, 3]),
            "actor": rng.choice(["ops-alice", "ops-bob", "operator"]),
        }

    if kind == "effect_write":
        return {"kind": "effect_write", "task_id": ctx.pick_task_id()}

    if kind == "cancel":
        return {"kind": "cancel", "task_id": ctx.pick_task_id()}

    return {"kind": "clock_tick", "delta_ms": rng.choice([0, 10, 50, 150, 400, 2000])}


def _precheck_token(ctx: _RandomContext, task_id: str, attempt_id: str) -> bool:
    t = ctx.store.get_task(task_id)
    if t is None or t.status != TaskStatus.RUNNING or t.current_attempt_id != attempt_id:
        return False
    atts = {a.id: a for a in ctx.store.list_attempts(task_id)}
    a = atts.get(attempt_id)
    return a is not None and a.status.value == "running"


def _assert_no_writes(ctx: _RandomContext, tid: str, before_task, before_attempts, before_ev_count: int) -> None:
    assert ctx.store.get_task(tid) == before_task, f"拒绝操作时 task 被改写: {tid}"
    assert ctx.store.list_attempts(tid) == before_attempts, f"拒绝操作时 attempts 被改写: {tid}"
    ev_now = ctx.store.list_events(limit=100_000)
    assert len(ev_now) == before_ev_count, f"拒绝操作时多写了事件: before={before_ev_count} now={len(ev_now)}"


def _execute_random_step(ctx: _RandomContext, op: dict, step_index: int) -> list:
    """执行一步单线程随机操作并做精确 Oracle 断言，末尾检查全库不变量，返回可复现 trace 项。"""
    kind = op["kind"]
    ctx.op_counts[kind] += 1
    s = ctx.store
    now_ms = ctx.clock.now_ms()
    trace_item: list = [kind]

    if kind == "enqueue":
        mode = op["mode"]
        if mode == "new":
            # 每次新建前推进 1~5ms，使所有任务 created_at_ms 全局唯一：
            # claim 排序元组 (priority, available_at_ms, created_at_ms) 在第三级必然分出胜负，
            # 第 4 级随机 UUID 永不参与决胜，保证同种子跨库 100% 可复现。
            ctx.clock.advance_ms(ctx.rng.randint(1, 5))
            key = f"rk-{ctx.seed}-{ctx.key_counter}"
            ctx.key_counter += 1
            params = make_params(
                idempotency_key=key,
                name=f"job-{ctx.key_counter}",
                handler=ctx.rng.choice(["builtin_ok", "flaky", "always_fail"]),
                payload={"seed": ctx.seed, "idx": ctx.key_counter},
                priority=ctx.rng.randint(0, 9),
                max_attempts=ctx.rng.randint(1, 4),
                delay_ms=ctx.rng.choice([0, 0, 50, 200]),
            )
            res = s.create_task(**params)
            assert res.created is True
            assert res.task.id not in ctx.key_by_tid
            ctx.key_by_tid[res.task.id] = key
            ctx.known_tids.append(res.task.id)
            ctx.created_params.append(params)
            trace_item += ["new", key, res.task.status.value]
        elif mode == "replay_same":
            params = dict(op["params"])
            before_ev = raw_scalar(s.db_path, "SELECT COUNT(*) FROM events")
            res = s.create_task(**params)
            assert res.created is False
            assert res.task.idempotency_key == params["idempotency_key"]
            assert raw_scalar(s.db_path, "SELECT COUNT(*) FROM events") == before_ev
            trace_item += ["replay_same", res.task.idempotency_key, res.task.status.value]
        else:  # replay_conflict
            params = dict(op["params"])
            existing_before = s.get_task_by_idempotency_key(params["idempotency_key"])
            before_ev = raw_scalar(s.db_path, "SELECT COUNT(*) FROM events")
            raised = False
            try:
                s.create_task(**params)
            except IdempotencyConflictError as exc:
                raised = True
                assert existing_before is not None and exc.existing_task_id == existing_before.id
            assert raised, "同键不同指纹必须抛 IdempotencyConflictError"
            assert s.get_task_by_idempotency_key(params["idempotency_key"]) == existing_before
            assert raw_scalar(s.db_path, "SELECT COUNT(*) FROM events") == before_ev
            trace_item += ["replay_conflict", params["idempotency_key"], "conflict"]

    elif kind == "claim":
        c = s.claim_task(op["worker_id"])
        ctx.record_claim_token(c)
        if c is None:
            trace_item += [None]
        else:
            assert c.task.status == TaskStatus.RUNNING and c.attempt.status.value == "running"
            assert c.attempt.attempt_no == c.task.attempts_used
            assert c.stable_effect_key == c.task_id
            trace_item += [ctx.key_by_tid[c.task_id], c.attempt.attempt_no]

    elif kind == "complete":
        tid, aid = op["task_id"], op["attempt_id"]
        valid = _precheck_token(ctx, tid, aid)
        before_t = s.get_task(tid)
        before_a = s.list_attempts(tid) if before_t else []
        before_ev = raw_scalar(s.db_path, "SELECT COUNT(*) FROM events")
        ok = s.complete_attempt(tid, aid)
        assert ok == valid, f"complete_attempt 返回值 {ok} 与令牌有效性 {valid} 不符"
        if valid:
            after = s.get_task(tid)
            assert after is not None and after.status == TaskStatus.SUCCEEDED
            assert after.finished_at_ms == now_ms
            assert raw_scalar(s.db_path, "SELECT COUNT(*) FROM events") == before_ev + 1
        else:
            _assert_no_writes(ctx, tid, before_t, before_a, before_ev)
        trace_item += [ok, s.get_task(tid).status.value if s.get_task(tid) else None]

    elif kind in ("fail_retryable", "fail_timeout", "fail_permanent"):
        tid, aid = op["task_id"], op["attempt_id"]
        fk_map = {
            "fail_retryable": FailureKind.RETRYABLE,
            "fail_timeout": FailureKind.TIMEOUT,
            "fail_permanent": FailureKind.PERMANENT,
        }
        fk = fk_map[kind]
        valid = _precheck_token(ctx, tid, aid)
        before_t = s.get_task(tid)
        before_a = s.list_attempts(tid) if before_t else []
        before_ev = raw_scalar(s.db_path, "SELECT COUNT(*) FROM events")
        ok = s.fail_attempt(
            tid,
            aid,
            error_kind=fk,
            error_message=f"rand-{kind}",
            retry_delay_ms=op["retry_delay_ms"],
        )
        assert ok == valid, f"fail_attempt({kind}) 返回值 {ok} 与令牌有效性 {valid} 不符"
        if valid:
            assert before_t is not None
            after = s.get_task(tid)
            assert after is not None
            target_att = {a.id: a for a in s.list_attempts(tid)}[aid]
            assert target_att.status == ATTEMPT_STATUS_FOR_FAILURE[fk]
            assert target_att.error_kind == fk
            if fk == FailureKind.PERMANENT or before_t.attempts_used >= before_t.max_attempts:
                assert after.status == TaskStatus.DEAD_LETTER
                assert after.finished_at_ms == now_ms
            else:
                assert after.status == TaskStatus.RETRYING
                assert after.available_at_ms == now_ms + op["retry_delay_ms"]
                assert after.finished_at_ms is None
            assert raw_scalar(s.db_path, "SELECT COUNT(*) FROM events") == before_ev + 1
        else:
            _assert_no_writes(ctx, tid, before_t, before_a, before_ev)
        t_after = s.get_task(tid)
        trace_item += [ok, t_after.status.value if t_after else None]

    elif kind == "redrive":
        tid = op["task_id"]
        before_t = s.get_task(tid)
        before_a = s.list_attempts(tid) if before_t else []
        before_ev = raw_scalar(s.db_path, "SELECT COUNT(*) FROM events")
        if before_t is None:
            with pytest.raises(TaskNotFoundError):
                s.redrive_task(tid, extra_attempts=op["extra_attempts"], actor=op["actor"])
            trace_item += ["not_found"]
        elif before_t.status != TaskStatus.DEAD_LETTER:
            with pytest.raises(InvalidTaskStateError) as ei:
                s.redrive_task(tid, extra_attempts=op["extra_attempts"], actor=op["actor"])
            assert ei.value.task_id == tid
            _assert_no_writes(ctx, tid, before_t, before_a, before_ev)
            trace_item += ["rejected_non_dead", before_t.status.value]
        else:
            out = s.redrive_task(tid, extra_attempts=op["extra_attempts"], actor=op["actor"])
            assert out.status == TaskStatus.PENDING
            assert out.max_attempts == before_t.max_attempts + op["extra_attempts"]
            assert out.attempts_used == before_t.attempts_used
            assert out.available_at_ms == now_ms and out.finished_at_ms is None
            assert s.list_attempts(tid) == before_a  # 旧尝试完整保留
            assert raw_scalar(s.db_path, "SELECT COUNT(*) FROM events") == before_ev + 1
            assert ctx.key_by_tid[tid] == out.idempotency_key
            trace_item += ["ok", out.max_attempts]

    elif kind == "effect_write":
        tid = op["task_id"]
        t = s.get_task(tid)
        assert t is not None
        existed = ctx.sink.get_effect_for_task(tid)
        payload_to_try = {"step": step_index, "nonce": ctx.rng.randint(1, 10**6)}
        wr = ctx.sink.record_effect(
            effect_key=t.stable_effect_key, task_id=t.id, result=payload_to_try
        )
        if existed is None:
            assert wr.inserted is True
            assert wr.effect.result == payload_to_try
            trace_item += ["inserted", tid in ctx.key_by_tid]
        else:
            assert wr.inserted is False
            assert wr.effect.result == existed.result
            assert wr.effect.created_at_ms == existed.created_at_ms
            trace_item += ["reused"]

    elif kind == "cancel":
        tid = op["task_id"]
        before_t = s.get_task(tid)
        before_a = s.list_attempts(tid)
        before_ev = raw_scalar(s.db_path, "SELECT COUNT(*) FROM events")
        if before_t is not None and before_t.status.value in ("pending", "retrying", "running"):
            with open_raw(s.db_path) as conn:
                conn.execute(
                    "UPDATE tasks SET status = 'cancelled', finished_at_ms = ?, updated_at_ms = ? WHERE id = ?",
                    (now_ms, now_ms, tid),
                )
                conn.execute(
                    "INSERT INTO events (task_id, attempt_id, event_type, payload_json, created_at_ms) "
                    "VALUES (?, ?, 'task_cancelled', ?, ?)",
                    (tid, before_t.current_attempt_id, '{"from_status":"%s","to_status":"cancelled"}' % before_t.status.value, now_ms),
                )
            assert s.get_task(tid).status == TaskStatus.CANCELLED
            trace_item += ["cancelled"]
        else:
            _assert_no_writes(ctx, tid, before_t, before_a, before_ev)
            trace_item += ["noop_terminal"]

    elif kind == "clock_tick":
        ctx.clock.advance_ms(op["delta_ms"])
        trace_item += [op["delta_ms"], ctx.clock.now_ms() - START_MS]

    check_all_invariants(ctx.store.db_path)
    ctx.checks_passed += 1
    return trace_item


# ---------------------------------------------------------------------------
# 多线程并发风暴阶段（公开 API 随机穿插 + 历史 token 迟到回调 + 主控快照检查 + drain）
# ---------------------------------------------------------------------------


def _run_storm(ctx: _RandomContext, threads: int, per_thread: int) -> int:
    seed = ctx.seed
    db_path = ctx.store.db_path
    known_tids = list(ctx.known_tids)
    snapshot_tokens = list(ctx.known_tokens)

    # 主线程预先为每个并发 worker 生成确定性的操作计划（避免多线程共享 RNG 导致不可复现）
    plans: list[list[tuple]] = []
    for w in range(threads):
        prng = random.Random(seed * 1000 + w)
        plan = []
        for _ in range(per_thread):
            op_type = prng.choice(
                ["claim", "complete", "fail_retry", "fail_timeout", "fail_perm", "redrive", "effect"]
            )
            tid = prng.choice(known_tids) if known_tids else ""
            aid = prng.choice(snapshot_tokens)[1] if snapshot_tokens and prng.random() < 0.7 else None
            if aid is None and tid and prng.random() < 0.5:
                t = ctx.store.get_task(tid)
                aid = t.current_attempt_id if t else None
            plan.append((op_type, tid, aid, prng.choice([0, 10, 30]), prng.choice([1, 2])))
        plans.append(plan)

    def run_worker(w: int) -> int:
        local_store = TaskStore(db_path, clock=ctx.clock, busy_timeout_ms=5000, max_busy_retries=10)
        local_sink = EffectSink(local_store)
        count = 0
        held_claims: list[tuple[str, str]] = []
        for op_type, tid, aid, delay_ms, extra in plans[w]:
            try:
                if op_type == "claim":
                    c = local_store.claim_task(f"storm-w{w}")
                    if c is not None:
                        held_claims.append((c.task_id, c.attempt_id))
                        count += 1
                elif op_type == "complete":
                    if aid is not None:
                        local_store.complete_attempt(tid, aid)
                        count += 1
                    elif held_claims:
                        t0, a0 = held_claims[-1]
                        local_store.complete_attempt(t0, a0)
                        count += 1
                elif op_type in ("fail_retry", "fail_timeout", "fail_perm"):
                    kind = {
                        "fail_retry": "retryable",
                        "fail_timeout": "timeout",
                        "fail_perm": "permanent",
                    }[op_type]
                    target_aid = aid
                    target_tid = tid
                    if held_claims and (aid is None or w % 2 == 0):
                        target_tid, target_aid = held_claims[-1]
                    if target_aid is not None:
                        local_store.fail_attempt(
                            target_tid, target_aid, error_kind=kind, error_message=f"storm-{op_type}", retry_delay_ms=delay_ms
                        )
                        count += 1
                elif op_type == "redrive":
                    try:
                        local_store.redrive_task(tid, extra_attempts=extra, actor=f"storm-op-{w}")
                        count += 1
                    except InvalidTaskStateError:
                        count += 1  # 非法状态拒绝也是预期并发行为
                    except TaskNotFoundError:
                        pass
                elif op_type == "effect":
                    if tid:
                        local_sink.record_effect(effect_key=tid, task_id=tid, result={"storm_w": w, "count": count})
                        count += 1
            except sqlite3.OperationalError as exc:
                # 非 BUSY 的 OperationalError 一律报错，不掩盖真实 SQL 错误
                code = getattr(exc, "sqlite_errorcode", None)
                if code is None or (code & 0xFF) != sqlite3.SQLITE_BUSY:
                    raise
        # 注意：worker 故意不强制全部 complete 掉 held_claims，留一些 running 让 drain 阶段处理
        return count

    with ThreadPoolExecutor(max_workers=threads + 1) as pool:
        futures = [pool.submit(run_worker, w) for w in range(threads)]

        def late_callback_flooder():
            lr = random.Random(seed + 777)
            n = 0
            for _ in range(30):
                if not snapshot_tokens:
                    break
                tid, aid = lr.choice(snapshot_tokens)
                local_store = TaskStore(db_path, clock=ctx.clock)
                local_store.complete_attempt(tid, aid)
                local_store.fail_attempt(tid, aid, error_kind="retryable", error_message="late storm cb", retry_delay_ms=0)
                n += 2
                time.sleep(0.002)
            return n

        flood_future = pool.submit(late_callback_flooder)

        # 主控在并发进行期间用一致性只读快照反复检查全部 7 条不变量
        while True:
            pending_futures = [f for f in futures + [flood_future] if not f.done()]
            check_all_invariants(db_path)
            ctx.checks_passed += 1
            if not pending_futures:
                break
            time.sleep(0.05)

        total_ops = sum(f.result() for f in futures) + flood_future.result()

    # Drain 收敛：先把遗留 running 任务用其当前合法 token 完成确认，再把所有到期 pending/retrying 办结
    ctx.clock.set_ms(START_MS + 10**12)
    drain_store = TaskStore(db_path, clock=ctx.clock, busy_timeout_ms=5000, max_busy_retries=10)
    for _ in range(10):
        with open_raw(db_path) as conn:
            running_rows = conn.execute("SELECT id, current_attempt_id FROM tasks WHERE status = 'running'").fetchall()
        if not running_rows:
            break
        for r in running_rows:
            drain_store.complete_attempt(r["id"], r["current_attempt_id"])

    for _ in range(2000):
        c = drain_store.claim_task("storm-drain")
        if c is None:
            break
        assert drain_store.complete_attempt(c.task_id, c.attempt_id) is True

    check_all_invariants(db_path)
    ctx.checks_passed += 1

    # 物理完整性终检
    conn = sqlite3.connect(str(db_path))
    try:
        assert conn.execute("PRAGMA integrity_check").fetchone()[0] == "ok"
    finally:
        conn.close()

    remaining = int(
        __import__("tests.conftest", fromlist=["raw_scalar"]).raw_scalar(
            db_path, "SELECT COUNT(*) FROM tasks WHERE status IN ('pending', 'running', 'retrying')"
        )
    )
    return total_ops if remaining == 0 else -1


# ---------------------------------------------------------------------------
# 顶层入口：带可打印失败种子包装的 run_random_ops 与 CLI
# ---------------------------------------------------------------------------


def _final_tasks_by_key(store: TaskStore) -> list[tuple]:
    rows = []
    for t in store.list_events(limit=1):
        pass
    with open_raw(store.db_path) as conn:
        for r in conn.execute(
            "SELECT idempotency_key, status, attempts_used, max_attempts FROM tasks ORDER BY idempotency_key"
        ).fetchall():
            rows.append((r["idempotency_key"], r["status"], r["attempts_used"], r["max_attempts"]))
    return rows


def run_random_ops(
    db_path: str | Path,
    seed: int,
    *,
    steps: int = 60,
    storm_threads: int = 0,
    storm_steps_per_thread: int = 0,
) -> dict:
    ctx = _RandomContext(db_path, seed)
    step_index = -1
    current_op: Any = None
    try:
        for step_index in range(steps):
            current_op = _generate_step_op(ctx, step_index)
            item = _execute_random_step(ctx, current_op, step_index)
            ctx.trace.append(item)

        concurrent_ops = 0
        remaining_non_terminal = None
        if storm_threads > 0:
            current_op = {"kind": "concurrent_storm", "threads": storm_threads}
            step_index = steps  # 标记处于风暴阶段
            concurrent_ops = _run_storm(ctx, storm_threads, storm_steps_per_thread)
            if concurrent_ops < 0:
                raise AssertionError("drain 后仍存在未终态任务")

        summary = check_all_invariants(db_path)
        with open_raw(db_path) as conn:
            remaining_non_terminal = int(
                conn.execute(
                    "SELECT COUNT(*) FROM tasks WHERE status IN ('pending', 'running', 'retrying')"
                ).fetchone()[0]
            )

        return {
            "seed": seed,
            "steps_executed": steps,
            "checks_passed": ctx.checks_passed,
            "task_count": summary["task_count"],
            "attempt_count": summary["attempt_count"],
            "effect_count": summary["effect_count"],
            "event_count": summary["event_count"],
            "op_counts": dict(ctx.op_counts),
            "trace": ctx.trace,
            "final_tasks_by_key": _final_tasks_by_key(ctx.store),
            "concurrent_operations": concurrent_ops,
            "remaining_non_terminal": remaining_non_terminal,
        }
    except Exception as exc:
        raise AssertionError(
            f"RANDOMIZED FAILURE seed={seed} step_index={step_index} op={current_op!r}\n"
            f"一键重放此种子: python tests/test_randomized.py --seed {seed} --steps {steps}\n"
            f"原始错误: {type(exc).__name__}: {exc}"
        ) from exc


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="重放指定种子的 L1 随机操作测试")
    parser.add_argument("--seed", type=int, required=True, help="随机种子整数")
    parser.add_argument("--steps", type=int, default=60, help="单步随机操作步数")
    parser.add_argument("--storm-threads", type=int, default=0, help="可选并发风暴线程数")
    parser.add_argument("--storm-steps", type=int, default=0, help="每并发线程操作数")
    parser.add_argument("--db", type=str, default=None, help="数据库文件路径（默认放仓库 _tmp/random_replay）")
    args = parser.parse_args(argv)

    root = Path(__file__).resolve().parents[1]
    db_path = Path(args.db) if args.db else root / "_tmp" / "random_replay" / f"seed_{args.seed}.db"
    db_path.parent.mkdir(parents=True, exist_ok=True)
    for suffix in ("", "-wal", "-shm"):
        p = Path(str(db_path) + suffix)
        if p.exists():
            p.unlink()

    result = run_random_ops(
        db_path,
        args.seed,
        steps=args.steps,
        storm_threads=args.storm_threads,
        storm_steps_per_thread=args.storm_steps,
    )
    print(
        f"OK seed={result['seed']} steps={result['steps_executed']} "
        f"tasks={result['task_count']} attempts={result['attempt_count']} "
        f"effects={result['effect_count']} events={result['event_count']} "
        f"invariant_checks={result['checks_passed']} db={db_path}"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())


# ---------------------------------------------------------------------------
# 1. 不变量检查器本身的有效性与“咬人能力”（防止检查器是永远 pass 的摆设）
# ---------------------------------------------------------------------------


def _seed_small_state(db_path: Path):
    """构造一个包含正常任务、尝试、效果和重投事件的合法小库。"""
    from app.clock import FakeClock
    from app.effects import EffectSink
    from app.store import TaskStore
    from tests.conftest import make_params, open_raw

    clock = FakeClock(START_MS)
    store = TaskStore(db_path, clock=clock)
    t1 = store.create_task(**make_params(idempotency_key="m-t1", max_attempts=2)).task
    c1 = store.claim_task("w1")
    assert c1 is not None
    store.fail_attempt(t1.id, c1.attempt_id, error_kind="retryable", error_message="flap", retry_delay_ms=10)
    clock.advance_ms(10)
    c2 = store.claim_task("w2")
    assert c2 is not None
    store.fail_attempt(t1.id, c2.attempt_id, error_kind="permanent", error_message="bad")
    assert store.get_task(t1.id).status.value == "dead_letter"

    # 另一个任务成功并写入效果
    t2 = store.create_task(**make_params(idempotency_key="m-t2", handler="builtin_ok")).task
    c3 = store.claim_task("w3")
    assert c3 is not None and c3.task_id == t2.id
    EffectSink(store).record_effect(effect_key=t2.id, task_id=t2.id, result={"ok": True})
    store.complete_attempt(t2.id, c3.attempt_id)
    return store, t1, t2


def test_checker_passes_on_clean_state(tmp_path: Path):
    db = tmp_path / "clean.db"
    _seed_small_state(db)
    summary = check_all_invariants(db)
    assert summary["task_count"] == 2
    assert summary["attempt_count"] == 3
    assert summary["effect_count"] == 1
    assert summary["event_count"] >= 6


@pytest.mark.parametrize(
    "mutation",
    [
        "attempts_used_mismatch",
        "event_chain_broken_from_status",
        "missing_last_event",
        "succeeded_without_succeeded_attempt",
        "effect_key_not_stable_task_id",
        "attempt_succeeded_while_task_dead_letter",
        "cancelled_rewritten_to_running",
    ],
)
def test_checker_catches_injected_corruptions(tmp_path: Path, mutation: str):
    from tests.conftest import open_raw

    db = tmp_path / f"mut_{mutation}.db"
    store, t1, t2 = _seed_small_state(db)
    check_all_invariants(db)  # 注入前确认是干净的

    with open_raw(db) as conn:
        if mutation == "attempts_used_mismatch":
            # 放大 max_attempts 绕开单行 CHECK 后，篡改 attempts_used 使其与 attempts 行数不符（跨表不变量）
            conn.execute("UPDATE tasks SET max_attempts = 10, attempts_used = attempts_used + 1 WHERE id = ?", (t1.id,))
        elif mutation == "event_chain_broken_from_status":
            # 把中间某条事件的 from_status 改错，破坏链条连续性
            row = conn.execute(
                "SELECT seq FROM events WHERE task_id = ? ORDER BY seq LIMIT 1 OFFSET 1", (t1.id,)
            ).fetchone()
            conn.execute(
                "UPDATE events SET payload_json = '{\"from_status\":\"succeeded\",\"to_status\":\"running\"}' WHERE seq = ?",
                (row["seq"],),
            )
        elif mutation == "missing_last_event":
            conn.execute(
                "DELETE FROM events WHERE seq = (SELECT MAX(seq) FROM events WHERE task_id = ?)",
                (t2.id,),
            )
        elif mutation == "succeeded_without_succeeded_attempt":
            # 把 t2 状态改 succeeded 但把它的 succeeded attempt 状态篡改成非 succeeded 会撞 CHECK；
            # 改为插入一个新 pending 任务再直接改成 succeeded（有 finished_at_ms）但没有成功尝试
            conn.execute(
                "INSERT INTO tasks (id, name, handler, payload_json, priority, status, max_attempts, attempts_used, "
                "idempotency_key, request_hash, available_at_ms, current_attempt_id, created_at_ms, updated_at_ms, finished_at_ms) "
                "VALUES ('fake-succ', 'f', 'builtin_ok', '{}', 0, 'succeeded', 3, 0, 'fake-key-1', "
                "'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa', ?, NULL, ?, ?, ?)",
                (START_MS, START_MS, START_MS, START_MS),
            )
        elif mutation == "effect_key_not_stable_task_id":
            # 不违反 PK/UNIQUE，但违反“稳定效果键等于逻辑任务 id”契约（如误用随机键）
            conn.execute(
                "INSERT INTO effects (effect_key, task_id, result_json, created_at_ms) VALUES (?, ?, '{}', ?)",
                ("random-non-stable-key", t1.id, START_MS),
            )
        elif mutation == "attempt_succeeded_while_task_dead_letter":
            # 数据库单行 CHECK 允许，但跨表违反“dead_letter 任务不能有 succeeded 尝试”：
            # 把 t1 的第 1 次失败尝试篡改为 succeeded（t1 原本无 succeeded 尝试，不撞部分唯一索引）
            first_att = conn.execute(
                "SELECT id FROM attempts WHERE task_id = ? ORDER BY attempt_no LIMIT 1", (t1.id,)
            ).fetchone()
            conn.execute(
                "UPDATE attempts SET status = 'succeeded', error_kind = NULL, error_message = NULL WHERE id = ?",
                (first_att["id"],),
            )
        elif mutation == "cancelled_rewritten_to_running":
            # 模拟终态被普通回调改写为 running（同时给一条事件让链条闭合，测试检查器是否识别业务终态异常）
            conn.execute("UPDATE tasks SET status = 'running', finished_at_ms = NULL WHERE id = ?", (t2.id,))

    with pytest.raises(AssertionError):
        check_all_invariants(db)


# ---------------------------------------------------------------------------
# 2. 多 seed 随机穿插：领取、失败、重试、确认、幂等创建、效果、人工重投、取消
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("seed", [11, 22, 33, 44])
def test_random_single_step_with_exact_oracles_multiple_seeds(tmp_path: Path, seed: int):
    db = tmp_path / f"rand_{seed}.db"
    result = run_random_ops(db, seed, steps=60)
    assert result["seed"] == seed
    assert result["steps_executed"] == 60
    assert result["checks_passed"] >= 60  # 每一步都跑过全量不变量检查
    assert result["task_count"] >= 1
    # 由于穿插了各种操作，至少应覆盖领取、确认/失败尝试和若干状态转换
    assert result["op_counts"]["claim"] > 0


@pytest.mark.parametrize("seed", [101, 202])
def test_random_concurrent_storm_with_late_callbacks_and_drain(tmp_path: Path, seed: int):
    db = tmp_path / f"storm_{seed}.db"
    result = run_random_ops(
        db,
        seed,
        steps=30,
        storm_threads=4,
        storm_steps_per_thread=20,
    )
    assert result["seed"] == seed
    assert result["concurrent_operations"] > 0
    # 最终收敛后：不再有 pending/retrying/running 残留（死信/取消/成功都可解释）
    assert result["remaining_non_terminal"] == 0
    assert result["checks_passed"] > 0


# ---------------------------------------------------------------------------
# 3. 固定种子可复现 + 失败种子可打印、可重放
# ---------------------------------------------------------------------------


def test_same_seed_reproduces_identical_trace_and_final_state(tmp_path: Path):
    r1 = run_random_ops(tmp_path / "rep_a.db", 4242, steps=50)
    r2 = run_random_ops(tmp_path / "rep_b.db", 4242, steps=50)

    # 操作结果轨迹（不含随机 UUID，只用业务键/序号/返回状态）逐条完全相同
    assert r1["trace"] == r2["trace"]
    assert len(r1["trace"]) == 50
    # 最终任务表按幂等键排序后的 (key, status, used, max) 完全相同
    assert r1["final_tasks_by_key"] == r2["final_tasks_by_key"]
    # 不同种子的 trace 应当不同（验证 seed 真的驱动了不同序列）
    r3 = run_random_ops(tmp_path / "rep_c.db", 4243, steps=50)
    assert r3["trace"] != r1["trace"]


def test_failure_message_prints_seed_and_step_for_replay(tmp_path: Path, monkeypatch):
    import sys

    mod = sys.modules[__name__]  # 精确取当前被 pytest 加载的模块实例，避免 tests.x 双实例导致 patch 失效

    orig_execute = getattr(mod, "_execute_random_step", None)
    assert callable(orig_execute), "run_random_ops 应通过模块级 _execute_random_step 执行每一步"

    def flaky_step(ctx, op, step_index: int):
        if step_index == 5:
            raise AssertionError("人为注入第 5 步失败")
        return orig_execute(ctx, op, step_index)

    monkeypatch.setattr(mod, "_execute_random_step", flaky_step)
    with pytest.raises(AssertionError) as ei:
        run_random_ops(tmp_path / "fail_seed.db", 987654, steps=20)

    msg = str(ei.value)
    assert "987654" in msg  # 失败种子必须直接印在报错里
    assert "5" in msg  # 失败步号可定位
    assert "test_randomized.py" in msg and "--seed 987654" in msg  # 给出可直接复制的一键重放命令


def test_main_cli_replays_given_seed(tmp_path: Path, capsys):
    db = tmp_path / "cli_replay.db"
    code = main(["--seed", "777", "--steps", "20", "--db", str(db)])
    assert code == 0
    out = capsys.readouterr().out
    assert "777" in out and "OK" in out


def test_script_entrypoint_subprocess_replay_works(tmp_path: Path):
    """真实以子进程脚本方式执行 tests/test_randomized.py，验证一键重放命令可用。"""
    import os
    import subprocess
    import sys

    db = tmp_path / "subproc_seed.db"
    env = dict(os.environ)
    env["PYTHONIOENCODING"] = "utf-8"
    proc = subprocess.run(
        [sys.executable, str(Path(__file__).resolve()), "--seed", "555", "--steps", "12", "--db", str(db)],
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=env,
        timeout=60,
    )
    assert proc.returncode == 0, f"子进程重放失败: {proc.stdout}\n{proc.stderr}"
    assert "OK" in proc.stdout and "555" in proc.stdout

