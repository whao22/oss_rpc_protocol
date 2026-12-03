"""Synchronous client for asynchronous requests sent through object storage."""

from __future__ import annotations

import math
import posixpath
import time
from typing import Any, Callable, Dict, Optional

from .protocol import is_terminal_status, parse_s3_uri, prepare_cancel_request, protocol_uris, request_payload
from .storage import ObjectStore


class ProtocolClient:
    """Prepare requests, publish them, and poll responses using a supplied store.

    ``root_uri`` is the full protocol namespace, for example
    ``s3://bucket/project/oss_connect/protocol/v1``. Request types and application
    payloads remain the caller's responsibility.
    """

    def __init__(self, store: ObjectStore, root_uri: str, source: str = "oss_connect") -> None:
        self.store = store
        self.root_uri = str(root_uri).strip().rstrip("/")
        parse_s3_uri(self.root_uri)
        self.source = source

    def prepare_request(
        self,
        request_type: str,
        data: Dict[str, Any],
        request_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Allocate paths without publishing; upload attachments before submit."""
        uris = protocol_uris(self.root_uri, request_id)
        payload = request_payload(
            request_type,
            uris["request_id"],
            data,
            response_uri=uris["response_uri"],
            created_at=uris["created_at"],
            source=self.source,
        )
        return {**uris, "payload": payload}

    def submit(self, prepared: Dict[str, Any]) -> Dict[str, Any]:
        """Publish a prepared request after its attachments have been uploaded."""
        payload = prepared["payload"]
        uri = prepared["cancel_uri"] if payload.get("request_type") == "cancel_request" else prepared["request_uri"]
        self.store.put_json(uri, payload)
        return prepared

    def cancel(
        self,
        target_request_id: str,
        reason: str = "client_cancelled",
        request_id: Optional[str] = None,
    ) -> Dict[str, Any]:
        """Publish a cancellation and return its own request and response paths."""
        return self.submit(prepare_cancel_request(
            self.root_uri,
            target_request_id,
            reason=reason,
            request_id=request_id,
            source=self.source,
        ))

    def read_response(self, response_uri: str) -> Optional[Dict[str, Any]]:
        """Return the current response, or None while it has not been created.

        LIST checks for existence first so an expected missing response does not
        enter an SDK's GET retry loop. Unexpected storage failures propagate.
        """
        bucket, key = parse_s3_uri(response_uri)
        parent = posixpath.dirname(key)
        parent_uri = f"s3://{bucket}" + (f"/{parent}" if parent else "")
        for listed_key in self.store.list_keys(parent_uri):
            listed = str(listed_key)
            if listed.lower().startswith("s3://"):
                listed_bucket, listed = parse_s3_uri(listed)
                if listed_bucket != bucket:
                    continue
            if listed.lstrip("/") != key:
                continue
            try:
                return self.store.read_json(response_uri)
            except FileNotFoundError:
                return None
        return None

    def wait_response(
        self,
        response_uri: str,
        *,
        timeout: Optional[float] = None,
        poll_interval: float = 1.0,
        on_progress: Optional[Callable[[Dict[str, Any]], None]] = None,
        cancel_check: Optional[Callable[[], bool]] = None,
    ) -> Dict[str, Any]:
        """Wait for any terminal response, including failed/cancelled/skipped.

        The caller interprets the terminal status and result/error fields.
        ``on_progress`` receives each observed nonterminal response. ``timeout``
        is elapsed seconds (None means unlimited), and a true ``cancel_check``
        raises InterruptedError without sending a remote cancellation. A timeout
        raises TimeoutError. Storage calls themselves are not interrupted.
        """
        if not math.isfinite(poll_interval) or poll_interval <= 0:
            raise ValueError("poll_interval must be finite and positive")
        if timeout is not None and (not math.isfinite(timeout) or timeout < 0):
            raise ValueError("timeout must be finite and nonnegative, or None")
        deadline = None if timeout is None else time.monotonic() + timeout
        first_poll = True
        while True:
            if cancel_check is not None and cancel_check():
                raise InterruptedError(f"Response polling cancelled: {response_uri}")
            if not first_poll and deadline is not None and time.monotonic() >= deadline:
                raise TimeoutError(f"Timed out waiting for OSS response: {response_uri}")
            first_poll = False
            response = self.read_response(response_uri)
            if response is not None:
                if is_terminal_status(response.get("status", "")):
                    return response
                if on_progress is not None:
                    on_progress(response)
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is not None and remaining <= 0:
                raise TimeoutError(f"Timed out waiting for OSS response: {response_uri}")
            sleep_interval = poll_interval if remaining is None else min(poll_interval, remaining)
            wake_at = time.monotonic() + sleep_interval
            while True:
                if cancel_check is not None and cancel_check():
                    raise InterruptedError(f"Response polling cancelled: {response_uri}")
                sleep_seconds = wake_at - time.monotonic()
                if sleep_seconds <= 0:
                    break
                time.sleep(min(sleep_seconds, 0.1) if cancel_check is not None else sleep_seconds)
