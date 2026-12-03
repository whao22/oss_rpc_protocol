# oss_connect

基于对象存储的异步请求／响应模块，支持 Python 3.10 及以上版本，仅依赖标准库。客户端写请求，服务端轮询并执行处理器，客户端读取进度和结果。v1 协议路径、JSON 字段和状态定义保持兼容。

模块职责：

- `oss_connect/protocol.py`：请求信封、对象路径、时间和状态。
- `oss_connect/storage.py`：存储接口与已有函数的回调适配器。
- `oss_connect/client.py`：请求提交、取消、响应读取和等待。
- `oss_connect/server.py`：处理器分发、并发控制、资源互斥、去重、取消、响应重试和停机。

## 接入

将本目录加入项目，或在本目录运行 `python -m pip install -e .`。协议模块不绑定存储 SDK 或凭据配置。项目可以自行实现 `ObjectStore`，也可用三个回调包装已有读写函数：

```python
from oss_connect import CallbackObjectStore, OssProtocolServer, ProtocolClient

store = CallbackObjectStore(
    list_keys=my_list_keys,
    read_json=my_read_json,
    put_json=my_put_json,
)
root = "s3://my-bucket/my-jobs/oss_connect/protocol/v1"


def add_numbers(context):
    context.publish("running", progress={"stage": "adding", "percent": 0})
    if context.is_cancelled():
        context.publish("cancelled")
        return
    return {"sum": sum(context.data["numbers"])}


server = OssProtocolServer(
    root_uri=root,
    store=store,
    state_path="var/oss-connect/.processed.json",
    handlers={"add_numbers": add_numbers},
)
server.start()
try:
    client = ProtocolClient(store, root, source="my-app")
    request = client.prepare_request("add_numbers", {"numbers": [2, 3, 5]})
    # 如果 data 引用了附件，应先上传附件，再提交请求。
    client.submit(request)
    response = client.wait_response(request["response_uri"], timeout=60)
    if response["status"] == "succeeded":
        print(response["result"])
    else:
        print(response["status"], response["error"])
finally:
    server.shutdown()
```

调用方提供示例中的 `my_list_keys`、`my_read_json`、`my_put_json`：

- `list_keys(prefix_uri)`：递归列举指定 URI 前缀，返回 bucket-relative key 或完整 `s3://` URI。
- `read_json(uri)`：下载并返回 JSON 对象；缺失对象抛出 `FileNotFoundError`，其他错误继续抛出。
- `put_json(uri, payload)`：完整覆盖写一个 JSON 对象，失败抛出异常。

`data`、`result`、`progress` 和 `error.details` 应包含可 JSON 序列化的数据。客户端 `read_response()` 先通过 LIST 检查对象是否存在，避免预期中的缺失响应进入存储 SDK 的 GET 重试流程。

处理器可以返回字典作为成功结果，也可以通过 `context.publish()` 自行发布终态。`context.wait(seconds)` 在取消或停机时返回 `True`，可用于中断业务等待。取消远端请求使用 `client.cancel(request["request_id"], reason="user_cancelled")`。`wait_response()` 返回任意终态响应，由调用方根据 `status` 解释结果。

业务参数校验和资源互斥可通过 `prepare_request(request_type, data)` 回调接入；返回的元数据可以包含 `target_keys`。资源键按元组前缀判断冲突，例如 `("tenant-a",)` 与 `("tenant-a", "item-1")` 互斥，不同 item 可以并发。

## 运行约定

默认通过 `state_path` 将协议状态保存到 JSON 文件。应用也可传入实现 `ProtocolStateStore` 的 `state_store`。`protocol_states()` 返回状态快照，`update_protocol(key, changes)` 原子合并并持久保存单条记录。每个服务实例使用独占的状态后端。

构造服务端不会自动启动线程。使用 `start()` 启动后台轮询，或由现有调度器调用 `poll_once()`。应用关闭时可以先调用 `stop_accepting()`，再清理自己的子进程，最后调用 `shutdown()` 写入停机状态。

请求读取的网络/存储异常仅重试，不产生 validation_error；明确的 JSON、Unicode 和信封格式错误才发布验证失败。
已经确认或待重发的终态受持久状态保护，请求内容改变、别名或暂时不可读不会改写它们。
终态在 PUT 前写入本地发送记录；ACK 丢失、提交后崩溃和重启均重发同一份结果，不重新执行处理器。
因此已经持久决定的终态也优先于停机，包含网络发送仍需重试的情况。

通用服务对尚未完成的任务默认发布终态 skipped。持久任务应用可覆盖 `_publish_shutdown_response`，
调用 `_publish_protocol_response(..., _shutdown=True)` 发布 queued，以表示重启后继续。
停机之后旧处理器的进度和完成回写被拒绝。服务仍是单进程调度，不提供跨实例的分布式租约。

默认 `skip_historical=True` 会跳过创建时间早于本次服务启动的请求；需要处理启动前积压请求时设置为 `False`。

去重文件与资源锁属于单个服务进程，不提供分布式消费者抢占或严格的 exactly-once 保证。业务副作用应按 `request_id` 保证幂等。尚未接收目标请求时的 pending cancel 仅保存在当前进程内，重启后需要重新发送取消请求。不同项目应使用独立协议根目录和状态文件。

## 测试

安装 pytest 后，在本目录执行：

```bash
python -m pytest -q tests
```

测试使用内存存储，无需 OSS 凭据或 GPU。如果环境的自动加载插件受沙箱限制，可使用：

```bash
PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 python -m pytest -q -p no:cacheprovider tests
```

## 双进程最小示例

`examples/minimal/` 提供客户端和服务端示例，以本地目录模拟对象存储，无需 OSS 凭据。在项目根目录安装模块：

```bash
python -m pip install -e .
```

第一个终端启动服务端：

```bash
python examples/minimal/server.py
```

第二个终端运行客户端：

```bash
python examples/minimal/client.py
```

客户端输出 `{'sum': 5}`。服务端按 Ctrl+C 退出。两端共用 `/tmp/oss-connect-demo`；连接真实 OSS 时，将 `common.py` 中的三个存储函数替换为项目自己的 SDK 调用，并配置相同的协议根 URI。
