# Using NIXL with SimpleStorage

SimpleStorage uses ZMQ by default. Set `backend.SimpleStorage.payload_backend` to
`nixl` to transfer field data between clients and storage units through NIXL's
UCX plugin. The public TransferQueue APIs, storage placement and controller
configuration stay the same. ZMQ still carries bootstrap and management traffic.

Use this backend for CPU payloads on hosts with a compatible UCX installation.
UCX chooses the network transport. Verify the selected path before drawing
conclusions about RDMA performance. The implementation stages data in host
memory and does not provide GPUDirect RDMA.

## Prepare the environment

1. Follow the [TransferQueue installation instructions](../README.md#quick-start).
   Install the same TransferQueue revision on the driver and Ray workers.
2. Install [NIXL](https://github.com/ai-dynamo/nixl) with Python bindings and the
   UCX plugin in every environment that creates a client or storage unit.
   NIXL 1.5.0 was used for development. The default ZMQ backend can run without NIXL.
3. For RDMA, check that the selected device and port are available to worker
   processes, including inside containers. Check the locked-memory limit and
   ensure the hosts can reach each other's management endpoints.

Run this check in each participating Python environment. It initializes the
same native agent used by the backend and releases it immediately.

```bash
python - <<'PY'
from transfer_queue.storage.payload_transfer.nixl.native import NixlNative

agent = NixlNative()
agent.close()
print("NIXL agent initialized and closed")
PY
```

This check covers local initialization. Peer discovery and remote reads require
a running TransferQueue instance.

## Enable NIXL

Save the following override as `nixl.yaml`. One unit is sufficient for the
smoke test. The [default configuration](../transfer_queue/config.yaml) uses two.

```yaml
backend:
  storage_backend: SimpleStorage
  SimpleStorage:
    payload_backend: nixl
    num_data_storage_units: 1
```

Pass the override to the **first** `tq.init()` that creates the controller.
TransferQueue merges it with the defaults and populates `zmq_info` and
`payload_peers` automatically. Clients attaching to an existing controller
inherit its configuration. Any override passed when attaching is ignored.

To switch back, stop dependent clients, let the owner call `tq.close()`, then
create a fresh instance with `payload_backend: zmq`. A NIXL initialization or
transfer failure does not trigger an automatic switch to ZMQ.

## Run a PUT, UPDATE and GET

Save this as `smoke_nixl.py` next to `nixl.yaml` and run `python smoke_nixl.py`
from that directory in a fresh Ray namespace.

```python
import operator

import ray
import torch
from omegaconf import OmegaConf

import transfer_queue as tq

ray.init(namespace="tq-nixl-smoke")
try:
    tq.init(OmegaConf.load("nixl.yaml"))
    try:
        transport = tq.get_client().storage_manager.payload_transfer
        print("Payload backend", type(transport).__name__)
        assert type(transport).__name__ == "NixlPayloadTransfer"

        key, partition = "sample-0", "smoke"
        x = torch.arange(1024, dtype=torch.float32)
        tq.kv_put(key=key, partition_id=partition, fields={"x": x})
        tq.kv_update(
            key=key,
            partition_id=partition,
            fields={"x": torch.ones_like(x)},
            merge_fn=operator.add,
        )
        batch = tq.kv_batch_get(keys=[key], partition_id=partition, select_fields="x")
        torch.testing.assert_close(batch["x"][0], x + 1)
        print("PUT, UPDATE and GET passed")
    finally:
        tq.close()
finally:
    ray.shutdown()
```

The transport class check is a diagnostic that uses an internal attribute.
Applications can use the [standard KV API](../tutorial/02_kv_interface.py)
without inspecting the transport. In a multi-client job, keep the owner alive
until all clients finish. Only the owner tears down the shared instance.

## Verify a cross-node RDMA transfer

1. On each node, inspect `ucx_info -d`, `ibv_devinfo` and `ulimit -l`. For RoCE,
   identify the GID index that matches the intended network interface.
2. Set UCX variables in the driver and worker environments before starting Ray.
   The following example uses one RoCE port and a TCP interface. Replace the
   device names, GID index and transport list with values supported on each host.

   ```bash
   export UCX_NET_DEVICES=rocep189s0f0:1,enp189s0f0
   export UCX_IB_GID_INDEX=3
   export UCX_TLS=rc_verbs,tcp,sm,self
   export UCX_LOG_LEVEL=info
   ```

3. Connect the driver to the cluster with `ray.init(address="auto", namespace="tq-nixl-smoke")`.
   To force remote placement, advertise a custom Ray resource such as
   `storage_node` only on the remote node and add `required_node_resource: storage_node`
   under `backend.SimpleStorage` in the YAML. Confirm the unit's node in Ray.
4. Run the example with a larger tensor, for example `torch.arange(2**22, dtype=torch.float32)`.
   Inspect UCX endpoint logs on both hosts. An RMA lane such as
   `rma(rc_verbs/...)` indicates RDMA. A TCP keepalive lane such as `ka(tcp/...)`
   can coexist with it. Check RDMA port counters during repeated transfers if
   the logs are inconclusive. Restore normal logging after verification.

A successful local run verifies data correctness. On a single host UCX can use
shared memory. For performance comparisons, keep placement, payload size and
concurrency fixed, warm up both backends and measure latency and throughput
separately. Packing and registration costs can outweigh network savings.

## How a transfer works

Each client has a storage manager that routes requests to the units owning the
samples. A unit exposes its management endpoint during initialization. When
establishing a session, the manager exchanges NIXL connection metadata with
the unit through the `PAYLOAD_BOOTSTRAP` RPC over ZMQ. The NIXL backend handles
the handshake and confirms readiness before exchanging payloads.

The **receiver initiates a NIXL READ** in both directions. Control messages
describe the registered source region and signal completion.

| Operation | Source | Receiver | Completion |
| --- | --- | --- | --- |
| PUT / UPDATE | Manager packs the fields and offers the region. | Unit reads the fields and invokes the storage handler. | Unit returns the operation result. Manager acknowledges it. |
| GET | Unit invokes the handler, packs the result and offers the region. | Manager reads the result. | Manager sends a release after the read. Unit acknowledges it. |

An I/O thread drives the native agent. A unit serializes storage handler calls.
The manager allows up to four plain GETs in flight per peer. Writes and GETs
with a parser run exclusively for that peer. These limits do not coordinate
writers across clients. Use one writer per key or coordinate writers explicitly.

### Buffer ownership and limits

- **Source.** The sender packs frames into a private registered CPU buffer.
  Once the peer has finished reading, the sender can reuse the registration
  for the same peer and packed size. Idle regions can be evicted under pressure.
  Packing still copies data, even for contiguous CPU tensors.
- **Destination.** Each READ gets a fresh registered buffer. After completion,
  the receiver can deregister it. Decoded tensors can share its memory through
  `torch.frombuffer`. A stored field or returned tensor can therefore keep the
  whole allocation alive until the last view is released. Reusing that buffer
  immediately could overwrite live data.
- **Capacity.** Each agent has a 2 GiB registration budget shared by active
  reads, offered sources and idle registrations. Two concurrent 1 GiB payloads
  can exceed it once framing is included. The budget does not cap process RSS.
  `total_storage_size` limits sample count independently.
- **Failure.** If a timeout leaves a READ in doubt, the backend retains memory
  until it can establish completion. Unsafe teardown can quarantine resources
  until process exit. Restart the affected process before creating a new agent.

### UPDATE and retries

Return a new value from `merge_fn(old, new)` and avoid modifying stored inputs
in place. A timeout can occur after the unit applied a merge but before the
client received the result. The backend does not automatically replay an
ambiguous UPDATE. Check the stored state or reconcile with an application
operation ID before retrying a non-idempotent merge such as append or addition.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| The example prints `ZmqPayloadTransfer` | Check the YAML nesting and whether the driver attached to an existing controller. |
| Agent initialization fails | Run the local agent check in the failing worker environment. Check NIXL bindings, UCX plugin loading and library paths. |
| Bootstrap or READ times out | Check management connectivity, peer versions, Ray placement, UCX devices and RoCE GID selection. Inspect both peers before retrying a write. |
| `NIXL payload exceeds registered memory budget` | Split a single oversized request into smaller batches. |
| `NIXL registered memory budget exhausted` | Reduce simultaneous requests or batch size. Account for both directions on the same agent. |
| Native memory registration fails below the budget | Check locked-memory limits, container permissions and device resources on the failing host. |
| RSS remains high after a GET | Check retained tensor views and cached source registrations. Clearing a key cannot release a buffer still referenced by a client. |

## Implementation and tests

- [Backend selection](../transfer_queue/storage/payload_transfer/__init__.py)
  and [manager routing](../transfer_queue/storage/managers/simple_storage_manager.py)
- [Bootstrap RPC](../transfer_queue/storage/payload_transfer/nixl/bootstrap_rpc.py)
  and [control protocol](../transfer_queue/storage/payload_transfer/nixl/protocol.py)
- [Session and request handling](../transfer_queue/storage/payload_transfer/nixl/nixl_transfer.py)
  and [native memory management](../transfer_queue/storage/payload_transfer/nixl/native.py)

Run the focused tests from the repository root with the test dependencies installed.

```bash
python -m pytest -q tests/test_payload_bootstrap.py tests/test_nixl_payload_transfer.py tests/test_zmq_payload_transfer.py
```

The simulated transport tests cover protocol behavior. Use the cross-node
procedure above to validate the native plugin and network path on your cluster.
