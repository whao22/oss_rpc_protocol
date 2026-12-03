"""Exercise response retries that overlap cooperative server shutdown."""

from copy import deepcopy
from pathlib import Path
import sys
import threading

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from oss_connect import CallbackObjectStore, OssProtocolServer, ProtocolClient


@pytest.mark.parametrize("pending_status", ["running", "succeeded"])
def test_shutdown_during_response_retry_preserves_terminal_ownership(tmp_path, pending_status):
    objects = {}
    entered = threading.Event()
    release = threading.Event()
    phase = "fail"

    def put_json(uri, payload):
        if phase == "fail":
            raise OSError("temporary storage failure")
        if phase == "retry":
            entered.set()
            assert release.wait(3)
        objects[uri] = deepcopy(payload)

    store = CallbackObjectStore(
        list_keys=lambda prefix: [],
        read_json=lambda uri: deepcopy(objects[uri]),
        put_json=put_json,
    )
    server = OssProtocolServer(
        root_uri="s3://test/protocol",
        store=store,
        state_path=tmp_path / "processed.json",
        handlers={"work": lambda context: {}},
    )
    prepared = ProtocolClient(store, "s3://test/protocol").prepare_request("work", {})
    # Set up a failed response without starting an application worker, so the
    # publication/retry interleaving is deterministic.
    record = server._protocol_record_from_payload(prepared["request_uri"], prepared["payload"])
    server._protocol_records[prepared["request_id"]] = record
    assert not server._publish_protocol_response(record, pending_status, result={"value": 4})
    phase = "retry"
    outcomes = []
    retry = threading.Thread(target=lambda: outcomes.append(server._retry_pending_protocol_response(record)))
    try:
        retry.start()
        assert entered.wait(3)
        server.stop_accepting()
        release.set()
        retry.join(3)
        assert not retry.is_alive()
        # An existing pending terminal result already owns completion. A pending
        # progress response must yield ownership to shutdown even if its network
        # write succeeds after cancellation was signalled.
        assert outcomes == [pending_status == "succeeded"]
        phase = "finish"
        server.shutdown(reason="maintenance")
        response = objects[prepared["response_uri"]]
        assert response["status"] == ("succeeded" if pending_status == "succeeded" else "skipped")
        if pending_status == "succeeded":
            assert response["result"] == {"value": 4}
        else:
            assert response["result"]["skip_reason"] == "maintenance"
            assert response["result"]["server_stopped_at"]
    finally:
        release.set()
        retry.join(3)
        phase = "finish"
        server.shutdown()
