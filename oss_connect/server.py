"""Single-process, object-storage-backed asynchronous request server.

Handlers own application semantics.  This module owns the v1 envelope, polling,
deduplication, cancellation, resource scheduling and response publication.  The
state backend must belong to one server process.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
from pathlib import Path
import threading
import time
from typing import Any, Callable, Mapping, Optional
import uuid

from .protocol import PROTOCOL_VERSION, child_uri, is_terminal_status, parse_s3_uri, parse_time, utc_now
from .storage import ObjectStore, ProtocolStateStore

logger = logging.getLogger(__name__)


class RequestContext:
    """Application-facing request, progress and cooperative cancellation API."""

    def __init__(self, server: OssProtocolServer, request: dict[str, Any]):
        self._server = server
        self.request = request

    @property
    def request_id(self) -> str:
        return str(self.request["request_id"])

    @property
    def data(self) -> dict[str, Any]:
        return self.request["data"]

    def publish(
        self,
        status: str,
        *,
        progress: Optional[dict[str, Any]] = None,
        result: Optional[dict[str, Any]] = None,
        error: Optional[dict[str, Any]] = None,
    ) -> bool:
        return self._server._publish_protocol_response(
            self.request, status, progress=progress, result=result, error=error
        )

    def is_cancelled(self) -> bool:
        return self._server._protocol_stop.is_set() or self.request["cancel_event"].is_set()

    def wait(self, seconds: float) -> bool:
        """Wait up to ``seconds``; return True if cancellation/stop interrupts it."""
        deadline = time.monotonic() + max(0.0, seconds)
        while not self.is_cancelled():
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            self.request["cancel_event"].wait(min(0.1, remaining))
        return True

    @staticmethod
    def now() -> str:
        return utc_now()


Handler = Callable[[RequestContext], Optional[dict[str, Any]]]


class OssProtocolServer:
    """Poll a v1 namespace and dispatch request types to registered handlers.

    ``prepare_request(type, data)`` may validate application arguments and return
    metadata for the handler, including ``target_keys``. Resource keys are tuples:
    a key conflicts with its prefixes and descendants, so ``("group",)`` locks
    the whole group and ``("group", "resource")`` locks only that resource.

    A handler can publish its own terminal response, or return a dictionary that
    becomes a ``succeeded`` result. Cancellation is cooperative. Call
    ``stop_accepting()`` before stopping application resources, then ``shutdown``
    to publish ``skipped`` for unfinished requests.
    """

    def __init__(
        self,
        *,
        root_uri: str,
        store: ObjectStore,
        handlers: Mapping[str, Handler],
        state_path: str | os.PathLike[str] | None = None,
        state_store: ProtocolStateStore | None = None,
        prepare_request: Optional[Callable[[str, dict[str, Any]], dict[str, Any]]] = None,
        poll_interval_s: float = 5.0,
        max_workers: int = 4,
        skip_historical: bool = True,
    ):
        parse_s3_uri(root_uri)
        if "cancel_request" in handlers:
            raise ValueError("cancel_request is reserved by the protocol")
        if poll_interval_s <= 0:
            raise ValueError("poll_interval_s must be positive")
        if max_workers < 1:
            raise ValueError("max_workers must be positive")
        if (state_path is None) == (state_store is None):
            raise ValueError("Provide exactly one of state_path and state_store")
        self.store = store
        self.state_path = Path(state_path) if state_path is not None else None
        self.state_store = state_store
        self.handlers = dict(handlers)
        self.prepare_request = prepare_request
        self.skip_historical = skip_historical
        self._protocol_root_uri = str(root_uri).strip().rstrip("/")
        self._protocol_requests_uri = child_uri(self._protocol_root_uri, "requests")
        self._protocol_cancels_uri = child_uri(self._protocol_root_uri, "cancels")
        self._protocol_poll_interval_s = float(poll_interval_s)
        self._max_protocol_workers = int(max_workers)
        self._protocol_lock = threading.RLock()
        self._poll_lock = threading.Lock()
        self._protocol_workers: dict[str, threading.Thread] = {}
        self._protocol_records: dict[str, dict[str, Any]] = {}
        self._protocol_active_targets: dict[str, list[tuple[Any, ...]]] = {}
        self._protocol_pending_cancels: dict[str, dict[str, Any]] = {}
        self._protocol_started_at = utc_now()
        self._protocol_started_at_dt = parse_time(self._protocol_started_at)
        self._protocol_stop = threading.Event()
        self._protocol_shutting_down = False
        self._protocol_thread: Optional[threading.Thread] = None

    def start(self) -> None:
        """Start the background poller; repeated starts while running are harmless."""
        with self._protocol_lock:
            if self._protocol_shutting_down:
                raise RuntimeError("A stopped protocol server cannot be restarted")
            if self._protocol_thread is not None:
                return
            self._protocol_thread = threading.Thread(
                target=self._protocol_watch_loop, name="oss-connect-poller", daemon=True
            )
            self._protocol_thread.start()

    def poll_once(self) -> None:
        """Scan cancellation objects first, then ordinary requests."""
        with self._poll_lock:
            for prefix, suffix in (
                (self._protocol_cancels_uri, ".cancel.json"),
                (self._protocol_requests_uri, ".request.json"),
            ):
                for request_uri in self._poll_objects(prefix, suffix):
                    self._accept_protocol_request_uri(request_uri)

    def stop_accepting(self) -> None:
        """Signal cancellation and suppress further handler progress/completion."""
        self._protocol_stop.set()
        with self._protocol_lock:
            self._protocol_shutting_down = True
            self._mark_shutdown_records_locked()

    def shutdown(self, reason: str = "server_shutdown") -> None:
        """Stop polling and mark unfinished application requests as skipped.

        Workers are cooperative daemon threads and are not forcibly terminated.
        Applications must stop their own processes/resources between
        ``stop_accepting`` and this call if they need synchronous cleanup.
        """
        self.stop_accepting()
        thread = self._protocol_thread
        if thread is not None and thread is not threading.current_thread() and thread.is_alive():
            thread.join(timeout=2.0)
        with self._protocol_lock:
            self._mark_shutdown_records_locked()
            records = list(self._protocol_records.values())
        for record in records:
            if record.get("request_type") == "cancel_request":
                continue
            if self._protocol_record_has_terminal_response(record):
                if record.get("pending_response"):
                    self._retry_pending_protocol_response(record)
                continue
            self._publish_shutdown_response(record, reason)

    def _publish_shutdown_response(self, record: dict[str, Any], reason: str) -> None:
        """Applications with durable jobs may override this to publish queued."""
        self._publish_protocol_response(
            record, "skipped", _shutdown=True,
            result={"skip_reason": reason, "server_stopped_at": utc_now()},
        )

    def _mark_shutdown_records_locked(self) -> None:
        for record in self._protocol_records.values():
            if record.get("request_type") == "cancel_request" or self._protocol_record_has_terminal_response(record):
                continue
            record["shutdown_requested"] = True
            record["cancel_event"].set()

    def _load_protocol_processed_state(self) -> dict[str, Any]:
        if self.state_store is not None:
            return self.state_store.protocol_states()
        assert self.state_path is not None
        try:
            payload = json.loads(self.state_path.read_text(encoding="utf-8"))
            return payload if isinstance(payload, dict) else {}
        except FileNotFoundError:
            return {}
        except Exception as exc:
            logger.warning("Cannot read oss_connect processed state; using empty state: %s", exc)
            return {}

    def _update_protocol_processed_record(self, key: str, updates: dict[str, Any]) -> None:
        with self._protocol_lock:
            if self.state_store is not None:
                self.state_store.update_protocol(key, updates)
                return
            assert self.state_path is not None
            state = self._load_protocol_processed_state()
            record = state.get(key)
            if not isinstance(record, dict):
                record = {}
            record.update(updates)
            state[key] = record
            self.state_path.parent.mkdir(parents=True, exist_ok=True)
            tmp = self.state_path.with_name(f"{self.state_path.name}.tmp_{os.getpid()}")
            try:
                tmp.write_text(json.dumps(state, ensure_ascii=False, indent=2, sort_keys=True), encoding="utf-8")
                os.replace(tmp, self.state_path)
            finally:
                try:
                    tmp.unlink(missing_ok=True)
                except OSError:
                    pass

    def _save_record(self, record: dict[str, Any]) -> None:
        updates = {
            field: record.get(field, "")
            for field in ("request_id", "request_type", "request_uri", "response_uri", "status", "updated_at", "last_publish_error")
        }
        updates["pending_response"] = record.get("pending_response")
        updates["response"] = record.get("response")
        if "data" in record:
            updates["request_sha256"] = self._request_digest(record["data"])
        previous = self._load_protocol_processed_state().get(str(record.get("_state_key") or record["request_id"]), {})
        for field in ("request_uri", "response_uri"):
            plural = field + "s"
            updates[plural] = sorted(set(previous.get(plural, [])) | {value for value in (previous.get(field), record.get(field)) if value})
        result = record.get("result")
        if isinstance(result, dict) and result.get("skip_reason"):
            updates["skip_reason"] = result["skip_reason"]
            for name in ("request_created_at", "server_started_at"):
                if name in result:
                    updates[name] = result[name]
        self._update_protocol_processed_record(str(record.get("_state_key") or record["request_id"]), updates)

    def _protocol_response_uri_from_request_uri(self, request_uri: str) -> str:
        for prefix, suffix in ((self._protocol_requests_uri, ".request.json"), (self._protocol_cancels_uri, ".cancel.json")):
            if request_uri.startswith(prefix + "/") and request_uri.endswith(suffix):
                relative = request_uri[len(prefix) + 1:-len(suffix)]
                return child_uri(self._protocol_root_uri, "responses", relative + ".response.json")
        return child_uri(self._protocol_root_uri, "responses", "unknown", f"{uuid.uuid4().hex}.response.json")

    @staticmethod
    def _protocol_request_id_from_uri(request_uri: str) -> str:
        name = request_uri.rsplit("/", 1)[-1]
        for suffix in (".request.json", ".cancel.json"):
            if name.endswith(suffix):
                stem = name[:-len(suffix)]
                return (stem.split("_", 1)[1] if "_" in stem else stem) or "unknown"
        return "unknown"

    @staticmethod
    def _protocol_error(code: str, message: str, details: Optional[dict[str, Any]] = None) -> dict[str, Any]:
        payload: dict[str, Any] = {"code": code, "message": message}
        if details:
            payload["details"] = details
        return payload

    def _is_historical_protocol_created_at(self, value: Any) -> bool:
        created_at = parse_time(value)
        return bool(self.skip_historical and created_at and self._protocol_started_at_dt and created_at < self._protocol_started_at_dt)

    @staticmethod
    def _protocol_record_has_terminal_response(record: dict[str, Any]) -> bool:
        pending = record.get("pending_response")
        return is_terminal_status(record.get("status", "")) or (
            isinstance(pending, dict) and is_terminal_status(pending.get("status", ""))
        )

    def _protocol_publish_lock(self, record: dict[str, Any]) -> Any:
        with self._protocol_lock:
            return record.setdefault("_publish_lock", threading.Lock())

    def _publish_protocol_response(
        self,
        record: dict[str, Any],
        status: str,
        *,
        progress: Optional[dict[str, Any]] = None,
        result: Optional[dict[str, Any]] = None,
        error: Optional[dict[str, Any]] = None,
        _shutdown: bool = False,
    ) -> bool:
        with self._protocol_publish_lock(record):
            with self._protocol_lock:
                if is_terminal_status(record.get("status", "")):
                    return str(record["status"]).strip().lower() == status.strip().lower()
                pending = record.get("pending_response")
                if isinstance(pending, dict) and is_terminal_status(pending.get("status", "")):
                    return False
                if record.get("shutdown_requested") and not _shutdown:
                    return False
                payload = {
                    "protocol_version": PROTOCOL_VERSION,
                    "request_id": record["request_id"],
                    "request_type": record["request_type"],
                    "status": str(status),
                    "created_at": record.get("response_created_at") or utc_now(),
                    "updated_at": utc_now(),
                    "progress": progress,
                    "result": result,
                    "error": error,
                }
                if is_terminal_status(status):
                    # Write ahead of OSS: an ACK can be lost, or the process can
                    # exit immediately after PUT. Recovery must resend this same
                    # terminal result, never accepted/progress or another outcome.
                    previous_status = record.get("status")
                    record.update(status="publish_failed", pending_response=payload, updated_at=payload["updated_at"])
                    try:
                        self._save_record(record)
                    except Exception:
                        record.pop("pending_response", None)
                        record["status"] = previous_status
                        raise
            try:
                self.store.put_json(record["response_uri"], payload)
            except Exception as exc:
                with self._protocol_lock:
                    # Progress yields to shutdown. A journaled terminal result
                    # retains ownership even when the network ACK is lost.
                    if record.get("shutdown_requested") and not _shutdown and not is_terminal_status(status):
                        return False
                    record["last_publish_error"] = str(exc)
                    record["pending_response"] = payload
                    record["status"] = "publish_failed" if is_terminal_status(status) else status
                    record["updated_at"] = payload["updated_at"]
                    if result is not None:
                        record["result"] = result
                    self._save_record(record)
                logger.warning("Protocol response publish failed: %s request_id=%s", exc, record["request_id"])
                return False
            with self._protocol_lock:
                if record.get("shutdown_requested") and not _shutdown and not is_terminal_status(status):
                    return False
                self._commit_response(record, payload)
            return True

    def _commit_response(self, record: dict[str, Any], payload: dict[str, Any]) -> None:
        record.pop("pending_response", None)
        record["last_publish_error"] = ""
        for name in ("status", "updated_at", "result", "error"):
            record[name] = payload.get(name)
        record["response"] = payload
        self._save_record(record)

    def _retry_pending_protocol_response(self, record: dict[str, Any]) -> bool:
        # Serialize retries with new progress/terminal writes for the same request.
        with self._protocol_publish_lock(record):
            with self._protocol_lock:
                pending = record.get("pending_response")
                if not isinstance(pending, dict):
                    return False
                if is_terminal_status(record.get("status", "")):
                    return False
                if record.get("shutdown_requested") and not is_terminal_status(pending.get("status", "")):
                    return False
            try:
                self.store.put_json(record["response_uri"], pending)
            except Exception as exc:
                record["last_publish_error"] = str(exc)
                logger.warning("Protocol response retry failed: %s request_id=%s", exc, record["request_id"])
                return False
            with self._protocol_lock:
                if record.get("shutdown_requested") and not is_terminal_status(pending.get("status", "")):
                    return False
                self._commit_response(record, pending)
            return True

    def _fallback_record(self, request_uri: str, payload: Any) -> dict[str, Any]:
        data = payload if isinstance(payload, dict) else {}
        return {
            "protocol_version": data.get("protocol_version", PROTOCOL_VERSION),
            "request_id": str(data.get("request_id") or "").strip() or self._protocol_request_id_from_uri(request_uri),
            "request_type": str(data.get("request_type") or "unknown").strip() or "unknown",
            "request_uri": request_uri,
            "response_uri": str(data.get("response_uri") or "").strip() or self._protocol_response_uri_from_request_uri(request_uri),
            "created_at": str(data.get("created_at") or ""),
            "source": str(data.get("source") or ""),
            "response_created_at": utc_now(),
            "cancel_event": threading.Event(),
        }

    def _mark_ignored_historical_protocol_request(self, record: dict[str, Any]) -> None:
        self._publish_protocol_response(
            record,
            "skipped",
            result={
                "skip_reason": "server_started_after_request_created",
                "request_created_at": str(record.get("created_at") or ""),
                "server_started_at": self._protocol_started_at,
            },
        )

    def _protocol_record_from_payload(self, request_uri: str, payload: Any) -> dict[str, Any]:
        if not isinstance(payload, dict):
            raise ValueError("protocol request must be a JSON object")
        if str(payload.get("protocol_version", "")).strip() != PROTOCOL_VERSION:
            raise ValueError(f"Unsupported protocol_version: {payload.get('protocol_version')}")
        request_id = str(payload.get("request_id", "")).strip()
        request_type = str(payload.get("request_type", "")).strip()
        if not request_id:
            raise ValueError("protocol request is missing request_id")
        if request_type != "cancel_request" and request_type not in self.handlers:
            raise ValueError(f"Unsupported request_type: {request_type}")
        data = payload.get("data")
        if not isinstance(data, dict):
            raise ValueError("protocol request data must be a JSON object")
        if parse_time(payload.get("created_at")) is None:
            raise ValueError("protocol request created_at is missing or invalid")
        record = self._fallback_record(request_uri, payload)
        record["data"] = data
        if request_type != "cancel_request" and self.prepare_request is not None:
            metadata = self.prepare_request(request_type, data)
            if not isinstance(metadata, dict):
                raise ValueError("prepare_request must return a dictionary")
            reserved = set(record) | {
                "status", "progress", "result", "error", "updated_at", "last_publish_error",
                "pending_response", "shutdown_requested", "_publish_lock", "_state_key",
                "response", "request_sha256", "request_uris", "response_uris",
            }
            if reserved.intersection(metadata):
                raise ValueError("prepare_request metadata cannot override protocol fields")
            record.update(metadata)
        keys = record.get("target_keys") or []
        if not isinstance(keys, (list, tuple)) or any(not isinstance(key, (list, tuple)) or not key for key in keys):
            raise ValueError("target_keys must contain non-empty tuple/list resource paths")
        record["target_keys"] = [tuple(key) for key in keys]
        return record

    def _poll_objects(self, prefix_uri: str, suffix: str) -> list[str]:
        try:
            keys = self.store.list_keys(prefix_uri)
            bucket, _ = parse_s3_uri(self._protocol_root_uri)
            return sorted(
                key if key.lower().startswith("s3://") else f"s3://{bucket}/{key.lstrip('/')}"
                for key in keys
                if key.endswith(suffix)
            )
        except Exception as exc:
            logger.warning("Protocol list failed: %s %s", prefix_uri, exc)
            return []

    def _protocol_watch_loop(self) -> None:
        logger.info("oss_connect protocol poller started: %s", self._protocol_root_uri)
        while not self._protocol_stop.is_set():
            try:
                self.poll_once()
            except Exception:
                logger.exception("oss_connect protocol poll failed")
            self._protocol_stop.wait(self._protocol_poll_interval_s)

    def _restore_pending(self, record: dict[str, Any], state: Any) -> bool:
        if not isinstance(state, dict) or state.get("status") != "publish_failed":
            return False
        pending = state.get("pending_response")
        if not isinstance(pending, dict) or not is_terminal_status(pending.get("status", "")):
            return False
        record.update(status="publish_failed", pending_response=pending)
        # Keep the response address associated with the durable terminal result.
        record["response_uri"] = state.get("response_uri") or record["response_uri"]
        self._retry_pending_protocol_response(record)
        return True

    @staticmethod
    def _request_digest(data: dict[str, Any]) -> str:
        return hashlib.sha256(json.dumps(data, sort_keys=True, ensure_ascii=False).encode()).hexdigest()

    @staticmethod
    def _owns_uri(state: dict[str, Any], field: str, uri: str) -> bool:
        return state.get(field) == uri or uri in state.get(field + "s", [])

    def _reuse_terminal_record(self, key: str, state: Any) -> bool:
        if not isinstance(state, dict) or not self._protocol_record_has_terminal_response(state):
            return False
        if is_terminal_status(state.get("status", "")):
            return True
        with self._protocol_lock:
            record = self._protocol_records.get(key)
            if key in self._protocol_workers:
                return True
        if record is not None:
            self._retry_pending_protocol_response(record)
            return True
        record = self._fallback_record(state["request_uri"], state)
        record["_state_key"] = key
        return self._restore_pending(record, state)

    def _reject_protocol_request(self, request_uri: str, payload: Any, error: Exception, state: dict[str, Any]) -> None:
        incoming = self._fallback_record(request_uri, payload)
        for key, stored in state.items():
            if (isinstance(stored, dict) and
                    (self._owns_uri(stored, "request_uri", request_uri) or
                     self._owns_uri(stored, "response_uri", incoming["response_uri"])) and
                    self._reuse_terminal_record(key, stored)):
                return
        with self._protocol_lock:
            known = next((record for record in self._protocol_records.values()
                          if record["request_uri"] == request_uri or record["response_uri"] == incoming["response_uri"]), None)
            if known is not None and (known["request_uri"] != request_uri or known["request_id"] in self._protocol_workers):
                return
        if known is not None:
            self._dispatch_protocol_record(known)
            return
        incoming["_state_key"] = f"invalid:{request_uri}"
        if self._is_historical_protocol_created_at(incoming.get("created_at")):
            self._mark_ignored_historical_protocol_request(incoming)
        else:
            self._publish_protocol_response(
                incoming, "failed", error=self._protocol_error("validation_error", str(error), {"request_uri": request_uri})
            )

    def _accept_protocol_request_uri(self, request_uri: str) -> None:
        state = self._load_protocol_processed_state()
        invalid_key = f"invalid:{request_uri}"
        if self._reuse_terminal_record(invalid_key, state.get(invalid_key)):
            return
        for key, stored in state.items():
            if (isinstance(stored, dict) and self._owns_uri(stored, "request_uri", request_uri)
                    and self._reuse_terminal_record(key, stored)):
                return
        try:
            payload = self.store.read_json(request_uri)
        except (json.JSONDecodeError, UnicodeDecodeError) as error:
            self._reject_protocol_request(request_uri, None, error, state)
            return
        except Exception as error:
            logger.warning("Cannot read protocol request %s; will retry: %s", request_uri, error)
            return
        hint = self._fallback_record(request_uri, payload)
        # Check response ownership before application validation/binding can
        # create a job or replay a result at another request's address.
        for key, stored in state.items():
            if (isinstance(stored, dict) and self._owns_uri(stored, "response_uri", hint["response_uri"])
                    and stored.get("request_id") != hint["request_id"]):
                self._reuse_terminal_record(key, stored)
                return
        with self._protocol_lock:
            if any(record["response_uri"] == hint["response_uri"] and record["request_id"] != hint["request_id"]
                   for record in self._protocol_records.values()):
                return
        try:
            incoming = self._protocol_record_from_payload(request_uri, payload)
            stored = state.get(incoming["request_id"], {})
            if "request_sha256" in stored and (stored["request_sha256"] != self._request_digest(incoming["data"]) or
                                               stored.get("request_type") != incoming["request_type"]):
                raise ValueError("request_id is already bound to different input")
        except (ValueError, TypeError, KeyError) as error:
            self._reject_protocol_request(request_uri, payload, error, state)
            return
        except Exception as error:
            logger.warning("Cannot prepare protocol request %s; will retry: %s", request_uri, error)
            return
        request_id = incoming["request_id"]
        if is_terminal_status(incoming.get("status", "")):
            # An application may have replayed its durable business result.
            self._save_record(incoming)
            return
        if is_terminal_status(stored.get("status", "")) and isinstance(stored.get("response"), dict):
            try:
                self.store.put_json(incoming["response_uri"], stored["response"])
                self._commit_response(incoming, stored["response"])
            except Exception as error:
                logger.warning("Cannot replay terminal response %s; will retry: %s", request_id, error)
            return
        if self._reuse_terminal_record(request_id, stored):
            return
        with self._protocol_lock:
            record = self._protocol_records.get(request_id)
            if record is None:
                record = incoming
                self._protocol_records[request_id] = record
                if self._protocol_pending_cancels.pop(request_id, None) is not None:
                    record["cancel_event"].set()
            if request_id in self._protocol_workers:
                return
        self._dispatch_protocol_record(record)

    def _dispatch_protocol_record(self, record: dict[str, Any]) -> None:
        if record.get("pending_response"):
            self._retry_pending_protocol_response(record)
            return
        if self._protocol_record_has_terminal_response(record):
            return
        if self._protocol_shutting_down and record["request_type"] != "cancel_request":
            record["shutdown_requested"] = True
            record["cancel_event"].set()
            self._publish_shutdown_response(record, "server_shutdown")
            return
        if self._is_historical_protocol_created_at(record.get("created_at")):
            self._mark_ignored_historical_protocol_request(record)
            return
        if record["request_type"] == "cancel_request":
            self._process_protocol_cancel_request(record)
        else:
            self._try_start_protocol_worker(record)

    def _protocol_targets_conflict_locked(self, target_keys: list[tuple[Any, ...]], exclude_request_id: str) -> bool:
        for request_id, active_keys in self._protocol_active_targets.items():
            if request_id == exclude_request_id:
                continue
            for key in target_keys:
                for active in active_keys:
                    length = min(len(key), len(active))
                    if key[:length] == active[:length]:
                        return True
        return False

    def _try_start_protocol_worker(self, record: dict[str, Any]) -> None:
        request_id = record["request_id"]
        queued = ""
        with self._protocol_lock:
            if request_id in self._protocol_workers:
                return
            if self._protocol_shutting_down:
                record["shutdown_requested"] = True
                record["cancel_event"].set()
                outcome = "skipped"
            elif record["cancel_event"].is_set():
                outcome = "cancelled"
            elif self._protocol_targets_conflict_locked(record["target_keys"], request_id):
                outcome = "queued"
                queued = "等待占用目标资源的任务完成"
            elif len(self._protocol_workers) >= self._max_protocol_workers:
                outcome = "queued"
                queued = "等待协议 worker 空闲"
            else:
                outcome = "accepted"
                worker = threading.Thread(
                    target=self._run_protocol_worker, args=(request_id,), name=f"oss-connect-{request_id}", daemon=True
                )
                # Reserve before publishing accepted. Only the worker's finally
                # removes this reservation; is_alive() is false before start().
                self._protocol_workers[request_id] = worker
                self._protocol_active_targets[request_id] = record["target_keys"]
        if outcome == "skipped":
            self._publish_shutdown_response(record, "server_shutdown")
        elif outcome == "cancelled":
            self._publish_protocol_response(record, "cancelled")
        elif outcome == "queued":
            self._publish_protocol_response(record, "queued", progress={"stage": "queued", "message": queued, "percent": None})
        else:
            try:
                self._publish_protocol_response(record, "accepted", progress={"stage": "accepted", "message": "服务端已接受请求", "percent": None})
                worker.start()
            except Exception:
                with self._protocol_lock:
                    self._protocol_workers.pop(request_id, None)
                    self._protocol_active_targets.pop(request_id, None)
                raise

    def _process_protocol_cancel_request(self, record: dict[str, Any]) -> None:
        target_request_id = str(record["data"].get("target_request_id", "")).strip()
        accepted = pending = already_terminal = False
        with self._protocol_lock:
            target = self._protocol_records.get(target_request_id)
            if target is not None:
                already_terminal = self._protocol_record_has_terminal_response(target)
                if not already_terminal:
                    target["cancel_event"].set()
                    accepted = True
            elif target_request_id:
                processed = self._load_protocol_processed_state().get(target_request_id)
                already_terminal = isinstance(processed, dict) and self._protocol_record_has_terminal_response(processed)
                if not already_terminal:
                    self._protocol_pending_cancels[target_request_id] = {
                        "cancel_request_id": record["request_id"],
                        "reason": record["data"].get("reason", ""),
                        "created_at": utc_now(),
                    }
                    pending = True
        if accepted and target is not None:
            self._publish_protocol_response(target, "cancel_requested", progress={"stage": "cancel_requested", "message": "客户端请求取消", "percent": None})
        self._publish_protocol_response(
            record,
            "succeeded",
            result={"target_request_id": target_request_id, "cancel_requested": accepted, "pending": pending, "already_terminal": already_terminal},
        )

    def _run_protocol_worker(self, request_id: str) -> None:
        with self._protocol_lock:
            record = self._protocol_records[request_id]
        context = RequestContext(self, record)
        try:
            if context.is_cancelled():
                context.publish("cancelled")
                return
            result = self.handlers[record["request_type"]](context)
            if not self._protocol_record_has_terminal_response(record):
                context.publish("cancelled" if context.is_cancelled() else "succeeded", result=result)
        except Exception as exc:
            logger.exception("Protocol request failed: %s", request_id)
            context.publish("failed", error=self._protocol_error("internal_error", str(exc)))
        finally:
            with self._protocol_lock:
                self._protocol_workers.pop(request_id, None)
                self._protocol_active_targets.pop(request_id, None)
