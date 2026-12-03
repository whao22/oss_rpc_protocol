"""Protocol tests use only an in-memory object store, without AOSS or GPUs."""
from copy import deepcopy
from pathlib import Path
import json
import sys
import threading

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from oss_connect import CallbackObjectStore, OssProtocolServer, ProtocolClient
from oss_connect.protocol import (
    PROTOCOL_VERSION,
    TERMINAL_STATUSES,
    is_terminal_status,
    protocol_uris,
    request_payload,
)

ROOT = "s3://test-bucket/project/oss_connect/protocol/v1"


class MemoryStore:
    def __init__(self, *, full_uris=False):
        self.objects = {}
        self.writes = []
        self.failures = {}
        self.failed_writes = []
        self.full_uris = full_uris
        self.condition = threading.Condition()
        self.reads = []

    def list_keys(self, prefix_uri):
        prefix = prefix_uri.rstrip("/") + "/"
        with self.condition:
            uris = sorted(uri for uri in self.objects if uri.startswith(prefix))
        return uris if self.full_uris else [uri.split("/", 3)[3] for uri in uris]

    def read_json(self, uri):
        with self.condition:
            self.reads.append(uri)
            return deepcopy(self.objects[uri])

    def put_json(self, uri, payload):
        with self.condition:
            status = payload.get("status")
            if self.failures.get(status, 0):
                self.failures[status] -= 1
                self.failed_writes.append(deepcopy(payload))
                self.condition.notify_all()
                raise OSError("temporary object store failure")
            self.objects[uri] = deepcopy(payload)
            self.writes.append((uri, deepcopy(payload)))
            self.condition.notify_all()

    def wait_response(self, uri, status=None):
        with self.condition:
            ready = self.condition.wait_for(
                lambda: uri in self.objects
                and (self.objects[uri].get("status") == status if status else self.objects[uri].get("status") in TERMINAL_STATUSES),
                timeout=3,
            )
            assert ready, f"response {status or 'terminal'} not published: {self.objects.get(uri)}"
            return deepcopy(self.objects[uri])

    def wait_failed_publish(self):
        with self.condition:
            assert self.condition.wait_for(lambda: bool(self.failed_writes), timeout=3)


def join_worker(workers):
    assert len(workers) == 1
    workers[0].join(timeout=3)
    assert not workers[0].is_alive()


@pytest.fixture
def make_server(tmp_path):
    servers = []

    def create(store, handlers, **kwargs):
        state_path = kwargs.pop("state_path", tmp_path / f"state-{len(servers)}.json")
        server = OssProtocolServer(
            root_uri=ROOT,
            store=store,
            state_path=state_path,
            handlers=handlers,
            **kwargs,
        )
        servers.append(server)
        return server

    yield create
    for server in servers:
        server.shutdown()


def test_v1_wire_paths_and_envelope_are_preserved():
    uris = protocol_uris(ROOT, "request-123", timestamp="20261119T090000Z")
    assert uris["request_uri"] == ROOT + "/requests/20261119/20261119T090000Z_request-123.request.json"
    assert uris["response_uri"] == ROOT + "/responses/20261119/20261119T090000Z_request-123.response.json"
    assert uris["cancel_uri"] == ROOT + "/cancels/20261119/20261119T090000Z_request-123.cancel.json"
    assert uris["payload_uri"] == ROOT + "/payloads/request-123/input.zip"
    assert request_payload("resize_image", "request-123", {"width": 40}, response_uri=uris["response_uri"], created_at="2026-11-19T09:00:00Z", source="image-tool") == {
        "protocol_version": "1.0",
        "request_id": "request-123",
        "request_type": "resize_image",
        "created_at": "2026-11-19T09:00:00Z",
        "source": "image-tool",
        "response_uri": uris["response_uri"],
        "data": {"width": 40},
    }
    assert PROTOCOL_VERSION == "1.0"
    assert all(is_terminal_status(status.upper()) for status in TERMINAL_STATUSES)
    assert not is_terminal_status("running")


@pytest.mark.parametrize("full_uris", [False, True])
def test_generic_handler_progress_result_and_duplicate_poll(make_server, full_uris):
    store = MemoryStore(full_uris=full_uris)
    calls = []
    workers = []

    def resize(context):
        calls.append(context.data)
        workers.append(threading.current_thread())
        context.publish("running", progress={"stage": "resize", "percent": 50})
        return {"width": context.data["width"] * 2}

    server = make_server(store, {"resize_image": resize})
    client = ProtocolClient(store, ROOT, source="image-tool")
    prepared = client.prepare_request("resize_image", {"width": 40})
    client.submit(prepared)
    server.poll_once()
    response = store.wait_response(prepared["response_uri"])
    join_worker(workers)
    for _ in range(3):
        server.poll_once()
    assert calls == [{"width": 40}]
    assert response["status"] == "succeeded"
    assert response["result"] == {"width": 80}
    assert response["request_id"] == prepared["request_id"]
    assert [payload["status"] for uri, payload in store.writes if uri == prepared["response_uri"]] == ["accepted", "running", "succeeded"]
    assert client.read_response(prepared["response_uri"]) == response


def test_background_poller_executes_requests(make_server):
    store = MemoryStore()
    server = make_server(store, {"echo": lambda context: context.data}, poll_interval_s=0.01)
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("echo", {"value": 7})
    client.submit(prepared)
    server.start()
    assert store.wait_response(prepared["response_uri"])["result"] == {"value": 7}
    server.shutdown()


@pytest.mark.parametrize("block_by", ["workers", "resource"])
def test_worker_limit_and_resource_prefix_conflicts_queue_requests(make_server, block_by):
    store = MemoryStore()
    entered = threading.Event()
    release = threading.Event()
    first_workers = []
    calls = []

    def run(context):
        calls.append(context.request_id)
        if context.data["first"]:
            first_workers.append(threading.current_thread())
            entered.set()
            while not release.is_set() and not context.is_cancelled():
                context.wait(0.05)
        return {"done": True}

    server = make_server(
        store,
        {"work": run},
        max_workers=1 if block_by == "workers" else 4,
        prepare_request=lambda request_type, data: {"target_keys": [tuple(data["target"])]},
    )
    client = ProtocolClient(store, ROOT)
    first = client.prepare_request("work", {"first": True, "target": ["tenant"]}, request_id="a-first")
    second = client.prepare_request("work", {"first": False, "target": ["other"] if block_by == "workers" else ["tenant", "item"]}, request_id="b-second")
    client.submit(first)
    client.submit(second)
    server.poll_once()
    assert entered.wait(3)
    store.wait_response(second["response_uri"], "queued")
    assert calls == ["a-first"]
    release.set()
    join_worker(first_workers)
    server.poll_once()
    assert store.wait_response(second["response_uri"])["status"] == "succeeded"
    assert calls == ["a-first", "b-second"]


def test_different_resources_can_run_concurrently(make_server):
    store = MemoryStore()
    both_entered = threading.Barrier(3)
    release = threading.Event()
    workers = []

    def work(context):
        workers.append(threading.current_thread())
        both_entered.wait(timeout=3)
        while not release.is_set() and not context.is_cancelled():
            context.wait(0.05)
        return {"done": True}

    server = make_server(store, {"work": work}, max_workers=2, prepare_request=lambda request_type, data: {"target_keys": [("tenant", data["item"])]})
    client = ProtocolClient(store, ROOT)
    prepared = [client.prepare_request("work", {"item": item}) for item in ("a", "b")]
    for request in prepared:
        client.submit(request)
    server.poll_once()
    both_entered.wait(timeout=3)
    release.set()
    for request in prepared:
        assert store.wait_response(request["response_uri"])["status"] == "succeeded"
    for worker in workers:
        worker.join(3)
        assert not worker.is_alive()


@pytest.mark.parametrize("target_visible", [False, True])
def test_cancel_is_processed_before_target_and_can_be_pending(make_server, target_visible):
    store = MemoryStore()
    calls = []
    server = make_server(store, {"work": lambda context: calls.append(context.request_id)})
    client = ProtocolClient(store, ROOT)
    target = client.prepare_request("work", {"anything": True})
    if target_visible:
        client.submit(target)
    cancellation = client.cancel(target["request_id"], reason="user_cancelled")
    server.poll_once()
    response = store.wait_response(cancellation["response_uri"])
    assert response["status"] == "succeeded"
    assert response["result"]["pending"] is True
    if not target_visible:
        client.submit(target)
        server.poll_once()
    assert store.wait_response(target["response_uri"])["status"] == "cancelled"
    assert calls == []


def test_running_handler_can_observe_cancellation(make_server):
    store = MemoryStore()
    entered = threading.Event()
    workers = []

    def work(context):
        workers.append(threading.current_thread())
        entered.set()
        assert context.wait(10)
        assert context.is_cancelled()
        context.publish("cancelled")

    server = make_server(store, {"work": work})
    client = ProtocolClient(store, ROOT)
    target = client.prepare_request("work", {})
    client.submit(target)
    server.poll_once()
    assert entered.wait(3)
    cancellation = client.cancel(target["request_id"])
    server.poll_once()
    assert store.wait_response(cancellation["response_uri"])["result"]["cancel_requested"] is True
    assert store.wait_response(target["response_uri"])["status"] == "cancelled"
    join_worker(workers)


@pytest.mark.parametrize("kind", ["exception", "unknown_type", "invalid_version"])
def test_failures_are_reported_as_responses(make_server, kind):
    store = MemoryStore()

    def fail(context):
        raise RuntimeError("invalid input image")

    server = make_server(store, {"work": fail})
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("missing" if kind == "unknown_type" else "work", {})
    if kind == "invalid_version":
        prepared["payload"]["protocol_version"] = "999"
    client.submit(prepared)
    server.poll_once()
    response = store.wait_response(prepared["response_uri"])
    assert response["status"] == "failed"
    assert response["error"]["code"] == ("internal_error" if kind == "exception" else "validation_error")
    if kind == "exception":
        assert "invalid input image" in response["error"]["message"]


@pytest.mark.parametrize("skip_historical", [False, True])
def test_historical_request_policy_is_configurable(make_server, skip_historical):
    store = MemoryStore()
    server = make_server(store, {"echo": lambda context: context.data}, skip_historical=skip_historical)
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("echo", {"value": 3})
    prepared["payload"]["created_at"] = "2000-01-01T00:00:00Z"
    client.submit(prepared)
    server.poll_once()
    response = store.wait_response(prepared["response_uri"])
    assert response["status"] == ("skipped" if skip_historical else "succeeded")
    if skip_historical:
        assert response["result"]["skip_reason"] == "server_started_after_request_created"


@pytest.mark.parametrize("restart", [False, True])
def test_terminal_publish_is_retried_without_rerunning_handler(make_server, tmp_path, restart):
    store = MemoryStore()
    store.failures["succeeded"] = 1
    workers = []
    calls = []

    def work(context):
        workers.append(threading.current_thread())
        calls.append(context.request_id)
        return {"value": 9}

    state_path = tmp_path / "processed.json"
    server = make_server(store, {"work": work}, state_path=state_path)
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("work", {})
    client.submit(prepared)
    server.poll_once()
    store.wait_failed_publish()
    join_worker(workers)
    state = json.loads(state_path.read_text())
    assert state[prepared["request_id"]]["status"] == "publish_failed"
    if restart:
        server.shutdown()
        server = make_server(store, {"work": work}, state_path=state_path)
    server.poll_once()
    response = store.wait_response(prepared["response_uri"])
    server.poll_once()
    assert response["status"] == "succeeded"
    assert response["result"] == {"value": 9}
    assert calls == [prepared["request_id"]]


def test_terminal_result_survives_late_progress_and_cancellation(make_server):
    store = MemoryStore()
    workers = []
    publish_results = []

    def work(context):
        workers.append(threading.current_thread())
        publish_results.append(context.publish("succeeded", result={"value": 9}))
        publish_results.append(context.publish("running", progress={"percent": 99}))

    server = make_server(store, {"work": work})
    client = ProtocolClient(store, ROOT)
    target = client.prepare_request("work", {})
    client.submit(target)
    server.poll_once()
    store.wait_response(target["response_uri"])
    join_worker(workers)
    cancellation = client.cancel(target["request_id"])
    server.poll_once()
    assert store.wait_response(cancellation["response_uri"])["result"]["already_terminal"] is True
    assert store.read_json(target["response_uri"])["status"] == "succeeded"
    assert publish_results == [True, False]


def test_shutdown_marks_active_request_skipped_and_rejects_late_worker_publish(make_server):
    store = MemoryStore()
    entered = threading.Event()
    workers = []
    late_publish = []

    def work(context):
        workers.append(threading.current_thread())
        entered.set()
        assert context.wait(10)
        late_publish.append(context.publish("succeeded", result={"late": True}))
        return {"late": True}

    server = make_server(store, {"work": work})
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("work", {})
    client.submit(prepared)
    server.poll_once()
    assert entered.wait(3)
    server.stop_accepting()
    server.shutdown(reason="maintenance")
    join_worker(workers)
    response = store.wait_response(prepared["response_uri"])
    assert response["status"] == "skipped"
    assert response["result"]["skip_reason"] == "maintenance"
    assert late_publish == [False]
    assert not any(payload.get("status") == "succeeded" for uri, payload in store.writes if uri == prepared["response_uri"])


def test_callback_store_and_missing_response_do_not_issue_get():
    backing = MemoryStore()
    store = CallbackObjectStore(list_keys=backing.list_keys, read_json=backing.read_json, put_json=backing.put_json)
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("echo", {})
    assert client.read_response(prepared["response_uri"]) is None
    assert backing.reads == []
    client.submit(prepared)
    assert backing.read_json(prepared["request_uri"])["request_type"] == "echo"




@pytest.mark.parametrize("field,value", [("request_id", "replacement"), ("status", "succeeded"), ("pending_response", {}),
                                        ("response", {}), ("request_sha256", "fake"), ("request_uris", []), ("response_uris", [])])
def test_business_metadata_cannot_overwrite_protocol_fields(make_server, field, value):
    store = MemoryStore()
    calls = []
    server = make_server(store, {"work": lambda context: calls.append(context.request_id)}, prepare_request=lambda request_type, data: {field: value})
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("work", {})
    client.submit(prepared)
    server.poll_once()
    response = store.wait_response(prepared["response_uri"])
    assert response["request_id"] == prepared["request_id"]
    assert response["status"] == "failed"
    assert response["error"]["code"] == "validation_error"
    assert calls == []


@pytest.mark.parametrize("custom_state", [False, True])
def test_completed_request_is_deduplicated_after_restart(make_server, tmp_path, custom_state):
    store = MemoryStore()
    calls = []
    workers = []

    def work(context):
        calls.append(context.request_id)
        workers.append(threading.current_thread())
        return {"value": 1}

    class MemoryState:
        def __init__(self):
            self.records = {}

        def protocol_states(self):
            return deepcopy(self.records)

        def update_protocol(self, key, changes):
            self.records.setdefault(key, {}).update(deepcopy(changes))

    persistence = ({"state_path": None, "state_store": MemoryState()} if custom_state
                   else {"state_path": tmp_path / "persisted.json"})
    first = make_server(store, {"work": work}, skip_historical=False, **persistence)
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("work", {})
    client.submit(prepared)
    first.poll_once()
    original = store.wait_response(prepared["response_uri"])
    join_worker(workers)
    first.shutdown()
    restarted = make_server(store, {"work": work}, skip_historical=False, **persistence)
    restarted.poll_once()
    assert calls == [prepared["request_id"]]
    assert store.read_json(prepared["response_uri"]) == original


def test_client_wait_reports_progress_and_returns_failed_terminal(monkeypatch):
    from oss_connect import client as client_module

    store = MemoryStore()
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("work", {})
    uri = prepared["response_uri"]
    progress = []
    store.put_json(uri, {"status": "running", "progress": {"percent": 25}})

    def on_progress(response):
        progress.append(response["progress"])
        store.put_json(uri, {"status": "failed", "error": {"code": "business_error"}})

    monkeypatch.setattr(client_module.time, "sleep", lambda seconds: None)
    response = client.wait_response(uri, timeout=1, poll_interval=0.0001, on_progress=on_progress)
    assert progress == [{"percent": 25}]
    assert response == {"status": "failed", "error": {"code": "business_error"}}


def test_client_wait_timeout_and_local_cancel_do_not_submit_remote_cancel():
    store = MemoryStore()
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("work", {})
    with pytest.raises(TimeoutError):
        client.wait_response(prepared["response_uri"], timeout=0)
    with pytest.raises(InterruptedError):
        client.wait_response(prepared["response_uri"], cancel_check=lambda: True)
    assert store.writes == []
    assert store.reads == []


def test_shutdown_preserves_journaled_terminal_when_inflight_publish_fails(make_server):
    store = MemoryStore()
    terminal_started = threading.Event()
    release_failure = threading.Event()
    workers = []
    original_put = store.put_json

    def put_json(uri, payload):
        if payload.get("status") == "succeeded":
            terminal_started.set()
            assert release_failure.wait(3)
            raise OSError("publication failed while shutdown began")
        original_put(uri, payload)

    store.put_json = put_json

    def work(context):
        workers.append(threading.current_thread())
        return {"value": 9}

    server = make_server(store, {"work": work})
    client = ProtocolClient(store, ROOT)
    prepared = client.prepare_request("work", {})
    client.submit(prepared)
    server.poll_once()
    assert terminal_started.wait(3)
    server.stop_accepting()
    release_failure.set()
    join_worker(workers)
    server.shutdown(reason="maintenance")
    assert server._load_protocol_processed_state()[prepared["request_id"]]["pending_response"]["status"] == "succeeded"
    store.put_json = original_put
    server.shutdown(reason="maintenance")
    response = store.read_json(prepared["response_uri"])
    assert response["status"] == "succeeded" and response["result"] == {"value": 9}
