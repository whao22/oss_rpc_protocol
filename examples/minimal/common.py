import json
from pathlib import Path
import uuid

from oss_connect import CallbackObjectStore, parse_s3_uri

ROOT = "s3://demo/add-example/oss_connect/protocol/v1"
BASE = Path("/tmp/oss-connect-demo")


def local_path(uri):
    bucket, key = parse_s3_uri(uri)
    return BASE / bucket / key


def list_keys(prefix):
    return [
        "s3://" + path.relative_to(BASE).as_posix()
        for path in local_path(prefix).rglob("*.json")
        if path.is_file()
    ]


def read_json(uri):
    return json.loads(local_path(uri).read_text(encoding="utf-8"))


def put_json(uri, payload):
    path = local_path(uri)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + f".{uuid.uuid4().hex}.tmp")
    try:
        temporary.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
        temporary.replace(path)
    finally:
        temporary.unlink(missing_ok=True)


store = CallbackObjectStore(list_keys=list_keys, read_json=read_json, put_json=put_json)
