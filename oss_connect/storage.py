"""Small storage boundary; applications supply their own SDK and credentials."""

from __future__ import annotations

from typing import Any, Callable, Dict, Iterable, Protocol


class ObjectStore(Protocol):
    """Operations required by the protocol, independent of a particular SDK.

    ``list_keys`` returns bucket-relative keys or complete S3 URIs under the
    supplied URI prefix. ``read_json`` returns a JSON object and should raise
    ``FileNotFoundError`` for missing objects. Other storage failures propagate.
    ``put_json`` atomically replaces an object's JSON contents.
    """

    def list_keys(self, prefix_uri: str) -> Iterable[str]: ...

    def read_json(self, uri: str) -> Dict[str, Any]: ...

    def put_json(self, uri: str, payload: Dict[str, Any]) -> None: ...


class ProtocolStateStore(Protocol):
    """Persist protocol records for one server process.

    Return a snapshot when loading records. Merge each update atomically with
    any existing record, and propagate failures so delivery can be retried.
    """

    def protocol_states(self) -> dict[str, Any]: ...

    def update_protocol(self, key: str, changes: dict[str, Any]) -> None: ...


class CallbackObjectStore:
    """Adapt existing storage functions without coupling the protocol to an SDK."""

    def __init__(
        self,
        *,
        list_keys: Callable[[str], Iterable[str]],
        read_json: Callable[[str], Dict[str, Any]],
        put_json: Callable[[str, Dict[str, Any]], None],
    ) -> None:
        self._list_keys = list_keys
        self._read_json = read_json
        self._put_json = put_json

    def list_keys(self, prefix_uri: str) -> Iterable[str]:
        return self._list_keys(prefix_uri)

    def read_json(self, uri: str) -> Dict[str, Any]:
        return self._read_json(uri)

    def put_json(self, uri: str, payload: Dict[str, Any]) -> None:
        self._put_json(uri, payload)
