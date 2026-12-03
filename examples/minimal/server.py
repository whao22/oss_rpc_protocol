import threading

from oss_connect import OssProtocolServer
from common import ROOT, store


def add(context):
    context.publish("running", progress={"message": "正在相加"})
    return {"sum": context.data["a"] + context.data["b"]}


server = OssProtocolServer(
    root_uri=ROOT,
    store=store,
    state_path="/tmp/oss-connect-demo-server/.processed.json",
    handlers={"add": add},
    poll_interval_s=0.5,
    skip_historical=False,
)
server.start()
print("Server ready; Ctrl+C to stop", flush=True)
try:
    threading.Event().wait()
except KeyboardInterrupt:
    pass
finally:
    server.shutdown()
