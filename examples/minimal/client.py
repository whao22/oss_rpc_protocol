from oss_connect import ProtocolClient
from common import ROOT, store

client = ProtocolClient(store, ROOT, source="demo-client")
request = client.prepare_request("add", {"a": 2, "b": 3})
client.submit(request)
response = client.wait_response(request["response_uri"], timeout=10, poll_interval=0.2)
if response["status"] != "succeeded":
    raise RuntimeError(response["error"] or response["status"])
print(response["result"])
