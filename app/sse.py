"""SSE 帧格式化与事件游标解析纯工具（P3-02）。

本模块只做纯计算：不连接数据库、不修改任何任务/尝试/事件状态。
SSE 订阅只是持久化 events 表的只读投影，事件帧以递增 seq 作为 id。
"""

from __future__ import annotations

import json
from typing import Any

from app.model import Event

KEEPALIVE_FRAME = ": keep-alive\n\n"


def parse_event_cursor(raw: str | int | None) -> int:
    """解析事件游标为 >= 0 的整数。

    - None -> 0（从头开始推送所有 seq > 0 的事件）
    - 非负 int -> 原值
    - 纯十进制数字字符串（允许首尾空白）-> int 值
    其余（负数、小数、非数字字符串、bool 等）一律抛 ValueError。
    """
    if raw is None:
        return 0
    if isinstance(raw, bool):
        raise ValueError("event cursor must be a non-negative integer string, not bool")
    if isinstance(raw, int):
        if raw < 0:
            raise ValueError(f"event cursor must be >= 0, got {raw}")
        return raw
    if not isinstance(raw, str):
        raise ValueError(f"event cursor must be a string, got {type(raw).__name__}")
    text = raw.strip()
    if not text or not text.isascii() or not text.isdigit():
        raise ValueError(f"invalid event cursor {raw!r}: expected a non-negative integer string")
    return int(text)


def event_to_dict(event: Event) -> dict[str, Any]:
    """把存储层 Event 序列化为 JSON 字典（HTTP /api/v1/events 与 SSE data 共用同一结构）。"""
    return {
        "seq": event.seq,
        "task_id": event.task_id,
        "attempt_id": event.attempt_id,
        "event_type": event.event_type,
        "payload": event.payload,
        "created_at_ms": event.created_at_ms,
    }


def format_sse_frame(seq: int, event_type: str, data: Any) -> str:
    """生成标准 SSE 帧：id / event / data 三行，末尾空行（\\n\\n）分隔。

    data 使用 json.dumps(..., ensure_ascii=False) 保证非 ASCII 文本原样可读且单行无换行。
    """
    data_json = json.dumps(data, ensure_ascii=False)
    return f"id: {seq}\nevent: {event_type}\ndata: {data_json}\n\n"


def format_event_frame(event: Event) -> str:
    """直接把一个持久化 Event 格式化为 SSE 帧。"""
    return format_sse_frame(event.seq, event.event_type, event_to_dict(event))
