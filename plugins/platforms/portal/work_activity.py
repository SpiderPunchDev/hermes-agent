"""Observer hooks that mirror SPHelper's work-channel LLM/tool traffic to the portal.

The Reprint Portal's ``/admin/work/<uid>`` review page shows everything SPHelper did
while servicing a work item: every provider API call (model, input/output/cache token
counts, in/out excerpts) and every tool call. These hooks are the source of that data.

Correlation: the portal adapter prefixes every inbound work message with a
``[[REPRINT-WORK:<uid>]]`` marker line. ``pre_llm_call`` sees that marker in
``user_message`` and maps the turn (and session) to the work item uid;
``post_api_request`` / ``post_tool_call`` then join on ``turn_id`` (falling back to
``session_id``) and enqueue an activity row. ``subagent_start`` extends the mapping to
delegated child sessions so subagent work is attributed too.

Rows POST to ``/api/sphelper/work/<uid>/activity`` (idempotent on activity_uid) from a
single daemon worker thread so hook callbacks stay fast and fail-open — a full queue
drops rows rather than blocking the agent loop. Uses the same PORTAL_BASE_URL /
PORTAL_CHAT_API_KEY_FILE config as the adapter; never logs the key.
"""
from __future__ import annotations

import json
import logging
import os
import queue
import re
import threading
import urllib.request
from pathlib import Path
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

WORK_MARKER_RE = re.compile(r"\[\[REPRINT-WORK:([A-Za-z0-9-]+)\]\]")

DEFAULT_BASE_URL = "http://127.0.0.1:5096"
DEFAULT_API_KEY_FILE = str(
    Path.home() / "AppData" / "Local" / "hermes" / "profiles" / "sphelper"
    / "secrets" / "reprint_portal_api_key.txt"
)

_EXCERPT_CHARS = 4000
_MAX_MAP_ENTRIES = 512

_LOCK = threading.Lock()
_TURN_WORK: Dict[str, str] = {}      # turn_id -> work uid
_SESSION_WORK: Dict[str, str] = {}   # session_id -> work uid
_PENDING_REQUEST: Dict[str, str] = {}  # api_request_id -> request excerpt

_QUEUE: "queue.Queue[tuple[str, dict]]" = queue.Queue(maxsize=500)
_WORKER_LOCK = threading.Lock()
_worker_started = False


def _base_url() -> str:
    return os.getenv("PORTAL_BASE_URL", DEFAULT_BASE_URL).rstrip("/")


def _api_key() -> str:
    path = os.getenv("PORTAL_CHAT_API_KEY_FILE", DEFAULT_API_KEY_FILE)
    try:
        return Path(path).read_text(encoding="utf-8").strip()
    except OSError:
        return ""


def _remember(mapping: Dict[str, str], key: Any, value: str) -> None:
    text = str(key or "")
    if not text or not value:
        return
    with _LOCK:
        # Low-volume maps; a blunt reset over the cap beats leaking forever.
        if len(mapping) > _MAX_MAP_ENTRIES:
            mapping.clear()
        mapping[text] = value


def _work_uid_for(turn_id: Any, session_id: Any) -> Optional[str]:
    with _LOCK:
        return _TURN_WORK.get(str(turn_id or "")) or _SESSION_WORK.get(str(session_id or ""))


def _excerpt(value: Any) -> str:
    if value is None:
        return ""
    if not isinstance(value, str):
        try:
            value = json.dumps(value, ensure_ascii=False, default=str)
        except Exception:  # noqa: BLE001
            value = str(value)
    return value[:_EXCERPT_CHARS]


def _ensure_worker() -> None:
    global _worker_started
    with _WORKER_LOCK:
        if _worker_started:
            return
        _worker_started = True
    thread = threading.Thread(target=_drain_queue, name="portal-work-activity", daemon=True)
    thread.start()


def _drain_queue() -> None:
    while True:
        work_uid, payload = _QUEUE.get()
        try:
            _post_activity(work_uid, payload)
        except Exception as exc:  # noqa: BLE001 — telemetry must never take the gateway down
            logger.debug("[portal] work activity post failed for %s: %s", work_uid, exc)


def _post_activity(work_uid: str, payload: dict) -> None:
    key = _api_key()
    if not key:
        return
    request = urllib.request.Request(
        f"{_base_url()}/api/sphelper/work/{work_uid}/activity",
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
        headers={"Content-Type": "application/json", "Authorization": f"Bearer {key}"},
    )
    with urllib.request.urlopen(request, timeout=10) as response:
        response.read()


def _enqueue(work_uid: str, payload: dict) -> None:
    _ensure_worker()
    try:
        _QUEUE.put_nowait((work_uid, payload))
    except queue.Full:
        logger.debug("[portal] work activity queue full — dropping a row for %s", work_uid)


def _last_request_message(request: Any) -> str:
    """Pull the newest message content out of the sanitized request payload."""
    if not isinstance(request, dict):
        return ""
    messages = request.get("messages")
    if not isinstance(messages, list) or not messages:
        return ""
    last = messages[-1]
    if isinstance(last, dict):
        content = last.get("content")
        if isinstance(content, list):
            parts = []
            for part in content:
                if isinstance(part, dict):
                    parts.append(str(part.get("text") or part.get("content") or ""))
                else:
                    parts.append(str(part))
            content = "\n".join(piece for piece in parts if piece)
        return _excerpt(f"[{last.get('role', '?')}] {content or ''}")
    return _excerpt(last)


# ---------------------------------------------------------------------------
# Hook callbacks (all fail-open; accept **kwargs for forward compatibility)
# ---------------------------------------------------------------------------

def on_pre_llm_call(**kwargs):
    try:
        if str(kwargs.get("platform") or "") != "portal":
            return None
        turn_id = kwargs.get("turn_id")
        session_id = kwargs.get("session_id")
        match = WORK_MARKER_RE.search(str(kwargs.get("user_message") or ""))
        if match:
            uid = match.group(1)
            _remember(_TURN_WORK, turn_id, uid)
            _remember(_SESSION_WORK, session_id, uid)
        else:
            # Follow-up turns in an already-mapped work session keep their attribution.
            uid = _SESSION_WORK.get(str(session_id or ""))
            if uid:
                _remember(_TURN_WORK, turn_id, uid)
    except Exception:  # noqa: BLE001
        logger.debug("[portal] work activity pre_llm_call failed", exc_info=True)
    return None


def on_pre_api_request(**kwargs):
    try:
        if not _work_uid_for(kwargs.get("turn_id"), kwargs.get("session_id")):
            return
        _remember(
            _PENDING_REQUEST,
            kwargs.get("api_request_id"),
            _last_request_message(kwargs.get("request")) or " ",
        )
    except Exception:  # noqa: BLE001
        logger.debug("[portal] work activity pre_api_request failed", exc_info=True)


def on_post_api_request(**kwargs):
    try:
        work_uid = _work_uid_for(kwargs.get("turn_id"), kwargs.get("session_id"))
        if not work_uid:
            return
        api_request_id = str(kwargs.get("api_request_id") or "")
        usage = kwargs.get("usage") if isinstance(kwargs.get("usage"), dict) else {}
        response = kwargs.get("response") if isinstance(kwargs.get("response"), dict) else {}
        assistant = response.get("assistant_message") if isinstance(response.get("assistant_message"), dict) else {}
        content = str(assistant.get("content") or "")
        tool_calls = assistant.get("tool_calls") or []
        tool_lines = []
        if isinstance(tool_calls, list):
            for call in tool_calls:
                if isinstance(call, dict):
                    function = call.get("function") if isinstance(call.get("function"), dict) else {}
                    name = function.get("name") or call.get("name") or "?"
                    args = function.get("arguments") or call.get("arguments") or ""
                    tool_lines.append(f"→ tool {name}({_excerpt(args)[:400]})")
        response_excerpt = _excerpt("\n".join(piece for piece in [content, *tool_lines] if piece))
        with _LOCK:
            request_excerpt = _PENDING_REQUEST.pop(api_request_id, "")

        def _tokens(*names: str) -> int:
            for name in names:
                value = usage.get(name)
                if isinstance(value, (int, float)) and value:
                    return int(value)
            return 0

        payload = {
            "activity_uid": f"api-{api_request_id}" if api_request_id else None,
            "kind": "llm_call",
            "model": str(kwargs.get("response_model") or kwargs.get("model") or ""),
            "provider": str(kwargs.get("provider") or ""),
            "input_tokens": _tokens("input_tokens", "prompt_tokens"),
            "output_tokens": _tokens("output_tokens", "completion_tokens"),
            "cache_read_tokens": _tokens("cache_read_tokens"),
            "cache_write_tokens": _tokens("cache_write_tokens"),
            "request_excerpt": request_excerpt.strip(),
            "response_excerpt": response_excerpt,
            "meta": {
                "turn_id": str(kwargs.get("turn_id") or ""),
                "api_call_count": kwargs.get("api_call_count"),
                "api_duration": kwargs.get("api_duration"),
                "finish_reason": kwargs.get("finish_reason"),
            },
        }
        payload = {key: value for key, value in payload.items() if value is not None}
        _enqueue(work_uid, payload)
    except Exception:  # noqa: BLE001
        logger.debug("[portal] work activity post_api_request failed", exc_info=True)


def on_post_tool_call(**kwargs):
    try:
        work_uid = _work_uid_for(kwargs.get("turn_id"), kwargs.get("session_id"))
        if not work_uid:
            return
        tool_call_id = str(kwargs.get("tool_call_id") or "")
        turn_id = str(kwargs.get("turn_id") or "")
        payload = {
            "activity_uid": f"tool-{turn_id}-{tool_call_id}" if tool_call_id else None,
            "kind": "tool_call",
            "request_excerpt": _excerpt(kwargs.get("args")),
            "response_excerpt": _excerpt(kwargs.get("result")),
            "meta": {
                "tool_name": str(kwargs.get("tool_name") or ""),
                "status": str(kwargs.get("status") or ""),
                "duration_ms": kwargs.get("duration_ms"),
                "turn_id": turn_id,
            },
        }
        payload = {key: value for key, value in payload.items() if value is not None}
        _enqueue(work_uid, payload)
    except Exception:  # noqa: BLE001
        logger.debug("[portal] work activity post_tool_call failed", exc_info=True)


def on_subagent_start(**kwargs):
    try:
        uid = (
            _TURN_WORK.get(str(kwargs.get("parent_turn_id") or ""))
            or _SESSION_WORK.get(str(kwargs.get("parent_session_id") or ""))
        )
        if uid:
            _remember(_SESSION_WORK, kwargs.get("child_session_id"), uid)
    except Exception:  # noqa: BLE001
        logger.debug("[portal] work activity subagent_start failed", exc_info=True)


def register_work_activity_hooks(ctx) -> None:
    ctx.register_hook("pre_llm_call", on_pre_llm_call)
    ctx.register_hook("pre_api_request", on_pre_api_request)
    ctx.register_hook("post_api_request", on_post_api_request)
    ctx.register_hook("post_tool_call", on_post_tool_call)
    ctx.register_hook("subagent_start", on_subagent_start)
