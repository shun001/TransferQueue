# NIXL bootstrap：步骤 1 实现与验收

## 当前实现

下文保留第一阶段的设计和验收记录。当前 [NixlPayloadTransfer](../transfer_queue/storage/payload_transfer/nixl/nixl_transfer.py) 在 `listen()` 中创建握手服务，退役会话时清理对应记录，在停止 I/O 线程前等待已接收的握手完成。StorageUnit 经管理端口调用 `PayloadTransfer.handle_bootstrap()`，已移除早期的 `payload_bootstrap=` 构造参数。默认 ZMQ 后端拒绝该 RPC。

## 范围

从 main 创建 `nixl-transfer`。本步骤实现现有 ZMQ 管理通道的握手基础设施，不启用 NIXL 数据后端，不实现 READY、notification 业务控制或 READ。默认 ZMQ 的数据协议与 PayloadTransfer 公共接口不变。

## 调用路径

```text
NIXL 客户端（后续步骤）
  -> exchange_payload_bootstrap(existing_pool, admin_peer, ...)
  -> 现有 StorageUnit ROUTER / PAYLOAD_BOOTSTRAP
  -> SimpleStorageUnit._handle_payload_bootstrap
  -> PayloadBootstrapServer.exchange
  -> submit(blob) -> backend I/O thread Future
  -> PAYLOAD_BOOTSTRAP_RESPONSE / PAYLOAD_BOOTSTRAP_ERROR
```

`bootstrap_rpc.py` 不导入 NIXL。握手 envelope 包含 backend、version、generation、handshake_id、opaque bytes；拒绝额外业务字段、未知协议、空 metadata 和超过 4 MiB 的 blob。generation、handshake_id 长度有界。opaque blob 内部的 agent 身份、连接 metadata 与能力协商由后续 NIXL 回调负责校验。

服务端通过构造时 `payload_bootstrap=` 注入；未注入时明确拒绝握手，不影响 worker 后续服务。该参数是本阶段内部接线入口；后续后端构造工厂负责在 StorageUnit 进程中创建 agent 和回调，不应把活跃 native agent/executor 从 Ray 调用方传入。

## 并发与关闭

- 同一 generation + handshake_id 复用同一 Future，包括 RPC 超时后的重试；相同 id 携带不同 metadata 被拒绝。
- 默认最多保存 128 个握手记录；预算满后拒绝新握手，不淘汰仍可能使用的 metadata。本阶段不回收会话记录，后续与会话退休、native quiescence 一起实现。
- submit 必须只入队并立即返回 concurrent Future，不能在管理线程调用 native。握手等待不持有 storage lock，也不持有 admission lock；I/O 线程不能反向等待管理线程。
- 管理端等待超时不取消 Future；客户端超时/取消退出池租约，不能把旧响应留给下一次请求。
- shutdown 先停止握手准入并等待已准入 Future，再关闭 payload backend，最后关闭管理 worker。submit 的 owner 必须最终完成或失败所有已准入 Future；不以超时为由强行销毁 agent。
- metadata 回调不得捕获 StorageUnit 强引用，否则 finalizer 可能间接持有其 owner。

## 本地验收

2026-12-01，Windows / Python 3.12 本地环境：

- `compileall -q transfer_queue tutorial tests`：通过。
- Ruff 对本次改动文件检查：通过；`git diff --check`：通过。
- 新增 6 项 bootstrap 测试及现有 19 项 ZMQ PayloadTransfer 测试：**25 passed**。
- 覆盖真实本地 ZMQ 管理端口、并发重复握手只执行一次 metadata 回调、binary/OmegaConf、默认 ZMQ 拒绝、非法 envelope、预算、服务端等待超时、客户端超时、关闭时 drain 和后端拥有线程执行。

针对性测试使用仅作用于启动进程的 Windows 兼容设置：先导入 ThreadPoolExecutor，再临时提供 `os.register_at_fork` no-op（本组无 fork），并设置 WindowsSelectorEventLoopPolicy 以支持 ZMQ；未将兼容设置写入生产代码。

标准 `python -m pytest -q` 已尝试，因 main 现有 `kv_lock.py` 使用 Windows 不支持的 `os.register_at_fork`，在收集阶段出现 19 项错误、1 项跳过。不能将上述针对性通过视为标准全量测试通过。

## 后续步骤边界

后续 NIXL 后端构造时注入真实 owner 队列和 metadata 处理函数，客户端传入 Manager 的现有 storage_rpc_pool；再实现 READY/READY_ACK 与共享会话。当前未验证真实 NIXL metadata 导入，也未新增可选择但不能收发数据的 `nixl` 配置。native 资源回收及异常断连验收仍保留为后续独立门槛。
