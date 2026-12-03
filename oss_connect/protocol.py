"""Version 1 JSON envelopes and object paths for an OSS message bus.

This module knows nothing about application request types or any storage SDK.
``root_uri`` identifies the protocol namespace, including any version subdirectory.
"""

from __future__ import annotations

import posixpath
import re
import uuid
from datetime import datetime, timezone
from typing import Any, Dict, Optional

PROTOCOL_VERSION = "1.0"
DEFAULT_SUBDIR = "oss_connect/protocol/v1"
TERMINAL_STATUSES = {"succeeded", "failed", "cancelled", "skipped"}


def is_terminal_status(status: str) -> bool:
    return str(status or "").strip().lower() in TERMINAL_STATUSES


def utc_now() -> str:
    """Return a UTC ISO-8601 timestamp with the v1 wire format's second precision."""
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")


def parse_time(value: Any) -> Optional[datetime]:
    """Parse an ISO-8601 time into UTC; treat a naive timestamp as UTC."""
    text = str(value or "").strip()
    if not text:
        return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except (ValueError, TypeError, OverflowError):
        return None


def _clean_key(value: str) -> str:
    normalized = posixpath.normpath("/" + str(value or "").strip().replace("\\", "/")).lstrip("/")
    return "" if normalized == "." else normalized


def child_uri(root_uri: str, *parts: str) -> str:
    """Join object path components using the original v1 path normalization."""
    root = str(root_uri or "").strip().rstrip("/")
    clean_parts = [_clean_key(part).strip("/") for part in parts if str(part or "").strip()]
    return root + ("/" + "/".join(clean_parts) if clean_parts else "")


def parse_s3_uri(uri: str) -> tuple[str, str]:
    """Return ``(bucket, normalized bucket-relative key)`` for an S3 URI."""
    raw = str(uri or "").strip()
    index = raw.lower().find("s3://")
    if index < 0:
        raise ValueError(f"Invalid OSS URI: {uri}")
    bucket, _, key = raw[index + len("s3://") :].partition("/")
    if not bucket.strip():
        raise ValueError(f"OSS URI has no bucket: {uri}")
    return bucket, _clean_key(key)


def new_request_id() -> str:
    return str(uuid.uuid4())


def protocol_uris(
    root_uri: str,
    request_id: Optional[str] = None,
    *,
    timestamp: Optional[str] = None,
) -> Dict[str, str]:
    """Build the same request, response, cancellation and payload paths as v1."""
    request_id = str(request_id or new_request_id()).strip()
    if not request_id:
        raise ValueError("request_id cannot be empty")
    now = utc_now()
    now_dt = parse_time(now)
    assert now_dt is not None
    timestamp = str(timestamp or now_dt.strftime("%Y%m%dT%H%M%SZ")).strip()
    date_part = timestamp[:8] if re.fullmatch(r"\d{8}T\d{6}Z", timestamp) else now_dt.strftime("%Y%m%d")
    safe_id = re.sub(r"[^A-Za-z0-9_.-]+", "_", request_id).strip("._") or "request"
    base_name = f"{timestamp}_{safe_id}"
    return {
        "request_id": request_id,
        "timestamp": timestamp,
        "created_at": now,
        "payload_uri": child_uri(root_uri, "payloads", request_id, "input.zip"),
        "request_uri": child_uri(root_uri, "requests", date_part, base_name + ".request.json"),
        "response_uri": child_uri(root_uri, "responses", date_part, base_name + ".response.json"),
        "cancel_uri": child_uri(root_uri, "cancels", date_part, base_name + ".cancel.json"),
    }


def request_payload(
    request_type: str,
    request_id: str,
    data: Dict[str, Any],
    *,
    response_uri: str,
    created_at: Optional[str] = None,
    source: str = "oss_connect",
) -> Dict[str, Any]:
    """Wrap application data in a v1 request envelope."""
    return {
        "protocol_version": PROTOCOL_VERSION,
        "request_id": str(request_id),
        "request_type": str(request_type),
        "created_at": created_at or utc_now(),
        "source": source,
        "response_uri": str(response_uri),
        "data": data,
    }


def prepare_cancel_request(
    root_uri: str,
    target_request_id: str,
    *,
    reason: str = "client_cancelled",
    request_id: Optional[str] = None,
    source: str = "oss_connect",
) -> Dict[str, Any]:
    """Construct a cancellation without writing it to storage."""
    uris = protocol_uris(root_uri, request_id)
    payload = request_payload(
        "cancel_request",
        uris["request_id"],
        {"target_request_id": str(target_request_id), "reason": str(reason or "client_cancelled")},
        response_uri=uris["response_uri"],
        created_at=uris["created_at"],
        source=source,
    )
    return {**uris, "payload": payload}
