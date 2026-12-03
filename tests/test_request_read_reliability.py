"""Fault injection through poll_once: transport errors never own a response."""
import threading
import json
from copy import deepcopy

import pytest

from test_oss_connect import MemoryStore, ProtocolClient, ROOT, join_worker, make_server


class ReadOnceStore(MemoryStore):
    def __init__(self):
        super().__init__()
        self.read_error = None
        self.error_uri = None

    def read_json(self, uri):
        if uri == self.error_uri and self.read_error is not None:
            error, self.read_error = self.read_error, None
            raise error
        return super().read_json(uri)


@pytest.mark.parametrize("status", ["succeeded", "failed", "cancelled", "skipped"])
def test_terminal_survives_request_read_oserror_after_restart(make_server, tmp_path, status):
    store, workers, calls = ReadOnceStore(), [], []
    def work(context):
        calls.append(context.request_id)
        workers.append(threading.current_thread())
        context.publish(status, result={"done": True})
    path = tmp_path / "durable.json"
    first = make_server(store, {"work": work}, state_path=path, skip_historical=False)
    client = ProtocolClient(store, ROOT)
    prepared = client.submit(client.prepare_request("work", {}))
    first.poll_once()
    original = store.wait_response(prepared["response_uri"], status)
    join_worker(workers)
    first.shutdown()
    restarted = make_server(store, {"work": work}, state_path=path, skip_historical=False)
    store.error_uri, store.read_error = prepared["request_uri"], OSError("temporary AOSS read failure")
    restarted.poll_once()
    assert store.objects[prepared["response_uri"]] == original
    restarted.poll_once()
    assert store.objects[prepared["response_uri"]] == original
    assert calls == [prepared["request_id"]]


@pytest.mark.parametrize("error", [OSError, TimeoutError, FileNotFoundError, RuntimeError, ValueError])
def test_new_request_transport_error_does_not_publish_validation_failure(make_server, error):
    store, calls = ReadOnceStore(), []
    server = make_server(store, {"work": lambda context: calls.append(context.request_id)}, skip_historical=False)
    prepared = ProtocolClient(store, ROOT).submit(ProtocolClient(store, ROOT).prepare_request("work", {}))
    store.error_uri, store.read_error = prepared["request_uri"], error("temporary AOSS read failure")
    server.poll_once()
    assert prepared["response_uri"] not in store.objects
    assert calls == []
    server.poll_once()
    assert store.wait_response(prepared["response_uri"], "succeeded")["status"] == "succeeded"


@pytest.mark.parametrize("error", [json.JSONDecodeError("invalid JSON", "{", 1), UnicodeDecodeError("utf8", b"\xff", 0, 1, "invalid")])
def test_decode_errors_are_validation_failures_and_pending_delivery_never_rereads_request(make_server, tmp_path, error):
    store, calls = ReadOnceStore(), []
    path = tmp_path / "invalid.json"
    first = make_server(store, {"work": lambda context: calls.append(context.request_id)}, state_path=path)
    prepared = ProtocolClient(store, ROOT).submit(ProtocolClient(store, ROOT).prepare_request("work", {}))
    store.error_uri, store.read_error = prepared["request_uri"], error
    store.failures["failed"] = 1
    first.poll_once()
    assert prepared["response_uri"] not in store.objects
    restarted = make_server(store, {"work": lambda context: calls.append(context.request_id)}, state_path=path)
    store.read_error = AssertionError("A durable terminal outbox must not read the request")
    restarted.poll_once()
    assert store.wait_response(prepared["response_uri"], "failed")["error"]["code"] == "validation_error"
    assert calls == []


def test_lost_terminal_ack_and_crash_before_local_commit_replay_exact_payload(make_server, tmp_path, monkeypatch):
    store, workers, calls = ReadOnceStore(), [], []
    def work(context):
        calls.append(context.request_id)
        workers.append(threading.current_thread())
        return {"value": 12}
    path = tmp_path / "lost-ack.json"
    first = make_server(store, {"work": work}, state_path=path, skip_historical=False)
    prepared = ProtocolClient(store, ROOT).submit(ProtocolClient(store, ROOT).prepare_request("work", {}))
    commit = first._commit_response
    def crash(record, payload):
        if payload["status"] == "succeeded":
            raise OSError("process exited after OSS ACK, before local commit")
        return commit(record, payload)
    monkeypatch.setattr(first, "_commit_response", crash)
    first.poll_once()
    original = store.wait_response(prepared["response_uri"], "succeeded")
    join_worker(workers)
    pending = first._load_protocol_processed_state()[prepared["request_id"]]["pending_response"]
    assert pending == original
    monkeypatch.setattr(first, "_commit_response", commit)
    first.stop_accepting()
    restarted = make_server(store, {"work": work}, state_path=path, skip_historical=False)
    store.error_uri, store.read_error = prepared["request_uri"], OSError("request unreadable after restart")
    restarted.poll_once()
    assert store.objects[prepared["response_uri"]] == original and calls == [prepared["request_id"]]


def test_terminal_ack_owns_outcome_when_shutdown_starts_inside_put(make_server):
    store, workers = ReadOnceStore(), []
    def work(context):
        workers.append(threading.current_thread())
        return {"value": 9}
    server = make_server(store, {"work": work}, skip_historical=False)
    put = store.put_json
    def ack_then_stop(uri, payload):
        put(uri, payload)
        if payload.get("status") == "succeeded":
            server.stop_accepting()
    store.put_json = ack_then_stop
    prepared = ProtocolClient(store, ROOT).submit(ProtocolClient(store, ROOT).prepare_request("work", {}))
    server.poll_once()
    original = store.wait_response(prepared["response_uri"], "succeeded")
    join_worker(workers)
    server.shutdown()
    assert store.objects[prepared["response_uri"]] == original


def test_malformed_request_and_aliases_cannot_overwrite_terminal_or_reexecute(make_server, tmp_path):
    store, workers, calls = ReadOnceStore(), [], []
    def work(context):
        workers.append(threading.current_thread())
        calls.append(context.request_id)
        return {"done": True}
    path = tmp_path / "aliases.json"
    first = make_server(store, {"work": work}, state_path=path, skip_historical=False)
    client = ProtocolClient(store, ROOT)
    prepared = client.submit(client.prepare_request("work", {}, request_id="test job"))
    first.poll_once()
    original = store.wait_response(prepared["response_uri"], "succeeded")
    join_worker(workers)
    first.shutdown()
    restarted = make_server(store, {"work": work}, state_path=path, skip_historical=False)
    store.error_uri, store.read_error = prepared["request_uri"], json.JSONDecodeError("changed", "{", 1)
    alias = client.prepare_request("not_registered", {})
    alias["payload"]["response_uri"] = prepared["response_uri"]
    client.submit(alias)
    restarted.poll_once()
    assert store.objects[prepared["response_uri"]] == original
    replay = client.prepare_request("work", {}, request_id="test job")
    replay["request_uri"] = ROOT + "/requests/new-alias.request.json"
    replay["payload"]["response_uri"] = ROOT + "/responses/new-alias.response.json"
    client.submit(replay)
    restarted.poll_once()
    assert store.objects[replay["payload"]["response_uri"]] == original
    thief = client.prepare_request("work", {})
    thief["payload"]["response_uri"] = replay["payload"]["response_uri"]
    client.submit(thief)
    restarted.poll_once()
    assert store.objects[replay["payload"]["response_uri"]] == original
    assert calls == [prepared["request_id"]]


def test_prepare_io_error_is_retried_instead_of_becoming_validation_error(make_server):
    store, attempts = ReadOnceStore(), []
    def prepare(kind, data):
        attempts.append(kind)
        if len(attempts) == 1:
            raise OSError("temporary application state unavailable")
        return {}
    server = make_server(store, {"work": lambda context: {"ok": True}}, prepare_request=prepare, skip_historical=False)
    prepared = ProtocolClient(store, ROOT).submit(ProtocolClient(store, ROOT).prepare_request("work", {}))
    server.poll_once()
    assert prepared["response_uri"] not in store.objects
    server.poll_once()
    assert store.wait_response(prepared["response_uri"], "succeeded")["result"] == {"ok": True}


def test_response_fallback_preserves_requests_component_in_namespace(make_server):
    server = make_server(ReadOnceStore(), {"work": lambda context: None})
    server._protocol_root_uri = "s3://test/project/requests/rpc/v1"
    server._protocol_requests_uri = server._protocol_root_uri + "/requests"
    uri = server._protocol_requests_uri + "/20261124/example.request.json"
    assert server._protocol_response_uri_from_request_uri(uri) == server._protocol_root_uri + "/responses/20261124/example.response.json"
