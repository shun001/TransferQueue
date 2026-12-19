# Copyright 2025 Huawei Technologies Co., Ltd. All Rights Reserved.
# Copyright 2025 The TransferQueue Team
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

"""Exercise NIXL RPC framing and lifecycle without requiring RDMA hardware."""

import asyncio
from collections import defaultdict
from contextlib import asynccontextmanager
from threading import Lock, get_ident
from uuid import uuid4

import pytest
import torch
import zmq.asyncio

from transfer_queue.storage.payload_transfer import Operation, PayloadReply, RequestHeader, StorageRejected
from transfer_queue.storage.payload_transfer.nixl import NixlPayloadTransfer
from transfer_queue.storage.payload_transfer.nixl.bootstrap_rpc import PayloadBootstrapServer
from transfer_queue.storage.payload_transfer.nixl.native import NixlNative, ReadStopped, Region
from transfer_queue.storage.payload_transfer.nixl.protocol import pack_message, unpack_message
from transfer_queue.storage.simple_storage import SimpleStorageUnit
from transfer_queue.utils.zmq_utils import STORAGE_MANAGER_IDENTITY_PREFIX, ZMQSocketPool


class FakeNative:
    def __init__(self, fabric):
        self.name = uuid4().hex
        self.owner = get_ident()
        self.agent = self
        self.fabric = fabric
        self.regions = {}

    def connection_metadata(self):
        assert get_ident() == self.owner
        return self.name.encode()

    def load(self, metadata):
        assert get_ident() == self.owner
        return metadata.decode()

    def send_notif(self, peer, message):
        assert get_ident() == self.owner
        lock, mailboxes, _ = self.fabric
        with lock:
            mailboxes[peer][self.name].append(message)

    def get_new_notifs(self, *, backends):
        assert get_ident() == self.owner
        lock, mailboxes, _ = self.fabric
        with lock:
            return mailboxes.pop(self.name, {})

    def offer(self, peer, data):
        assert get_ident() == self.owner
        address = uuid4().int
        buffer = pack_message(data, 10**7)
        region = Region(buffer, address, None)
        lock, _, memory = self.fabric
        with lock:
            self.regions[address] = region
            memory[address] = buffer
        return region, (str(address), len(buffer), b"")

    async def read(self, peer, offer, *, timeout, lease=None):
        assert get_ident() == self.owner
        lock, _, memory = self.fabric
        with lock:
            buffer = bytearray(memory[int(offer[0])])
        return unpack_message(buffer), len(buffer)

    def release_offer(self, region):
        lock, _, memory = self.fabric
        with lock:
            del self.regions[region.address], memory[region.address]

    def check_remote_metadata(self, peer):
        assert get_ident() == self.owner
        return False

    def retire_peer(self, peer):
        assert get_ident() == self.owner

    def reap_reads(self):
        assert get_ident() == self.owner

    def close(self):
        assert not self.regions


@asynccontextmanager
async def running(monkeypatch):
    fabric = Lock(), defaultdict(lambda: defaultdict(list)), {}
    from transfer_queue.storage import simple_storage

    def create(config, *, owner_id):
        return NixlPayloadTransfer(owner_id=owner_id, native_factory=lambda: FakeNative(fabric))

    monkeypatch.setattr(simple_storage, "create_payload_transfer", create)
    monkeypatch.setattr(simple_storage, "get_node_ip_address", lambda: "127.0.0.1")
    unit = SimpleStorageUnit.__ray_metadata__.modified_class({"payload_backend": "nixl"})
    context = zmq.asyncio.Context()
    owner = STORAGE_MANAGER_IDENTITY_PREFIX + uuid4().hex
    pool = ZMQSocketPool(context, owner, "put_get_socket", timeout=2)
    client = NixlPayloadTransfer(owner_id=owner, pool=pool, native_factory=lambda: FakeNative(fabric))
    peer = unit.payload_peer_info
    try:
        yield client, unit, peer, fabric
    finally:
        client.shutdown()
        unit.shutdown()
        pool.close()
        context.destroy(linger=0)


@pytest.mark.asyncio
async def test_nixl_reuses_bootstrap_for_fragmented_control_and_storage_requests(monkeypatch):
    from transfer_queue.storage.payload_transfer.nixl import nixl_transfer as nixl

    caller_loop = asyncio.get_running_loop()
    exchange_rpc = nixl.exchange_payload_bootstrap

    async def exchange_on_caller(*args, **kwargs):
        assert asyncio.get_running_loop() is caller_loop
        return await exchange_rpc(*args, **kwargs)

    monkeypatch.setattr(nixl, "exchange_payload_bootstrap", exchange_on_caller)
    bootstraps = []
    original_exchange = PayloadBootstrapServer.exchange

    def exchange(bootstrap, body):
        bootstraps.append(body)
        return original_exchange(bootstrap, body)

    monkeypatch.setattr(PayloadBootstrapServer, "exchange", exchange)
    async with running(monkeypatch) as (client, unit, peer, fabric):
        get_header = RequestHeader(Operation.GET, {"global_indexes": [0], "fields": ["x"]})
        await client.request(peer, RequestHeader(Operation.PUT, {"global_indexes": [0]}), send={"x": [torch.arange(7)]})
        with pytest.raises(StorageRejected) as error:
            await client.request(peer, RequestHeader(Operation.GET, {"global_indexes": [1], "fields": ["x"]}))
        assert error.value.missing_key
        update = RequestHeader(
            Operation.UPDATE,
            {
                "global_indexes": [0],
                "merge_fn": lambda old, new: old + new,
                "merge_plan": {"x": {"held": [True], "dtype": torch.int64, "is_non_tensor": False}},
            },
        )
        reply = await client.request(peer, update, send={"x": [torch.ones(7, dtype=torch.int64)]})
        assert reply.meta["stored_shapes"]["x"]["shapes"] == [[7]]
        parsed = RequestHeader(
            Operation.GET,
            dict(get_header.params, data_parser=lambda data, *_: data, parser_args=b"x" * 100_000),
        )
        results = await asyncio.gather(*(client.request(peer, parsed) for _ in range(3)))
        for result in results:
            assert isinstance(result, PayloadReply)
            torch.testing.assert_close(result.payload["x"][0], torch.arange(7) + 1)
        assert len(bootstraps) == 1
        assert set(bootstraps[0]) == {"backend", "version", "generation", "handshake_id", "blob"}
        assert not fabric[2]


def test_timed_out_read_is_not_released_until_done():
    handle = object()
    actions = []

    class Agent:
        state = "PROC"

        def check_xfer_state(self, current):
            assert current is handle
            return self.state

        def release_xfer_handle(self, current):
            assert current is handle
            actions.append("release")

        def deregister_memory(self, registration, *, backends):
            assert registration == "registration"
            actions.append("deregister")

    native = NixlNative.__new__(NixlNative)
    native.idle_direct = {}
    native.agent = Agent()
    region = Region(bytearray(16), 1, "registration", handle)
    native.regions = {1: region}
    native.pending_reads = {1: region}
    native.bytes = 16
    native.reap_reads()
    assert native.regions == {1: region}
    assert actions == []
    native.agent.state = "DONE"
    region.lease = (b"session", 3)
    region.reader_peer = "source"
    assert native.reap_reads() == [("source", b"session", 3)]
    assert actions == ["release", "deregister"]
    assert not native.regions
    assert not native.pending_reads
    assert native.bytes == 0


@pytest.mark.asyncio
async def test_unused_offer_and_get_rejection_keep_session_healthy(monkeypatch):
    async def refuse(*args, **kwargs):
        raise ReadStopped("no receive memory")

    put = RequestHeader(Operation.PUT, {"global_indexes": [0]})
    get = RequestHeader(Operation.GET, {"global_indexes": [0], "fields": ["x"]})
    async with running(monkeypatch) as (client, unit, peer, fabric):
        with monkeypatch.context() as patch:
            patch.setattr(unit.payload_transfer._native, "read", refuse)
            with pytest.raises(ReadStopped):
                await client.request(peer, put, send={"x": [1]})
        assert not fabric[2]
        await client.request(peer, put, send={"x": [2]})
        with monkeypatch.context() as patch:
            patch.setattr(client._native, "read", refuse)
            with pytest.raises(ReadStopped):
                await client.request(peer, get)
        assert not fabric[2]
        assert (await client.request(peer, get)).payload["x"] == [2]
        assert len(client._sessions) == 1


@pytest.mark.asyncio
async def test_lost_notifications_do_not_repeat_update(monkeypatch):
    from transfer_queue.storage.payload_transfer.nixl import nixl_transfer as wire

    async with running(monkeypatch) as (client, unit, peer, fabric):
        await client.request(peer, RequestHeader(Operation.PUT, {"global_indexes": [0]}), send={"x": [torch.ones(1)]})
        dropped = {"result", "offer", wire._RELEASE, wire._ACK}
        original = FakeNative.send_notif

        def lose_once(self, peer, raw):
            _, _, kind, _, _, body = wire.parse_packet(raw)
            if kind in dropped:
                dropped.remove(kind)
                return
            if kind == wire._SMALL:
                _, cmd = unpack_message(body)
                if cmd[0] in dropped:
                    dropped.remove(cmd[0])
                    return
            original(self, peer, raw)

        monkeypatch.setattr(FakeNative, "send_notif", lose_once)
        update = RequestHeader(
            Operation.UPDATE,
            {
                "global_indexes": [0],
                "merge_fn": lambda a, b: a + b,
                "merge_plan": {"x": {"held": [True], "dtype": torch.float32, "is_non_tensor": False}},
            },
        )
        await client.request(peer, update, send={"x": [torch.ones(1)]})
        get = RequestHeader(Operation.GET, {"global_indexes": [0], "fields": ["x"]})
        assert (await client.request(peer, get)).payload["x"][0].item() == 2
        assert not dropped and not fabric[2]


@pytest.mark.asyncio
async def test_only_listener_owns_bootstrap_and_closes_it_before_native(monkeypatch):
    async with running(monkeypatch) as (client, unit, peer, fabric):
        assert client._bootstrap is None
        listener = unit.payload_transfer
        closed = []
        original = listener._native.close

        def close():
            assert listener._bootstrap._closed
            closed.append(True)
            original()

        monkeypatch.setattr(listener._native, "close", close)
    assert closed == [True]


@pytest.mark.asyncio
async def test_reconnect_beyond_session_budget(monkeypatch):
    async with running(monkeypatch) as (client, unit, peer, fabric):

        async def retire():
            client._fail(client._clients[peer.address.id, 0])

        for _ in range(130):
            await client.request(peer, RequestHeader(Operation.PUT, {"global_indexes": [0]}), send={"x": [1]})
            await asyncio.wrap_future(client._submit(retire()))
        assert not client._sessions
        assert len(unit.payload_transfer._bootstrap._sessions) <= 1
        assert not fabric[2]


@pytest.mark.asyncio
@pytest.mark.parametrize("direct", [False, True])
async def test_cancel_after_publish_protects_source(monkeypatch, direct):
    from threading import Event

    from transfer_queue.storage.payload_transfer import TransferError

    started, resume = Event(), Event()
    async with running(monkeypatch) as (client, unit, peer, fabric):
        read = unit.payload_transfer._native.read

        async def delayed(*args, **kwargs):
            started.set()
            while not resume.is_set():
                await asyncio.sleep(0.001)
            return await read(*args, **kwargs)

        monkeypatch.setattr(unit.payload_transfer._native, "read", delayed)
        if direct:
            offer = client._native.offer

            def borrow(*args):
                region, descriptor = offer(*args)
                region.buffer = (memoryview(region.buffer),)
                return region, descriptor

            monkeypatch.setattr(client._native, "offer", borrow)
        x = torch.arange(8)
        put = RequestHeader(Operation.PUT, {"global_indexes": [0]})
        task = asyncio.create_task(client.request(peer, put, send={"x": [x]}))
        try:
            assert await asyncio.to_thread(started.wait, 5)
            task.cancel()
            if direct:
                await asyncio.sleep(0.01)
                assert not task.done()
                resume.set()
            with pytest.raises(asyncio.CancelledError):
                await task
            x.zero_()
            assert len(client._leases) == (0 if direct else 1)
        finally:
            resume.set()
        await asyncio.wait_for(asyncio.to_thread(client.shutdown), 5)
        assert not client._leases and not fabric[2]
        torch.testing.assert_close(unit.storage_data.field_data["x"][0], torch.arange(8))
        with pytest.raises(TransferError, match="closing"):
            await client.request(peer, put, send={"x": [x]})


@pytest.mark.asyncio
async def test_idle_worker_drops_parser_output(monkeypatch):
    import weakref

    refs = []
    async with running(monkeypatch) as (client, unit, peer, fabric):
        handler = unit.payload_transfer._handler

        def capture(header, data):
            reply = handler(header, data)
            if reply.payload:
                refs.append(weakref.ref(reply.payload["x"][0]))
            return reply

        monkeypatch.setattr(unit.payload_transfer, "_handler", capture)
        await client.request(peer, RequestHeader(Operation.PUT, {"global_indexes": [0]}), send={"x": [torch.ones(8)]})
        get = RequestHeader(
            Operation.GET,
            {"global_indexes": [0], "fields": ["x"], "data_parser": lambda d, *_: {"x": [d["x"][0].clone()]}},
        )
        await client.request(peer, get)
        for _ in range(100):
            if refs[0]() is None:
                break
            await asyncio.sleep(0.01)
        assert refs[0]() is None


def test_registration_pressure_evicts_idle_not_active(monkeypatch):
    from transfer_queue.storage.payload_transfer.nixl import native as api

    class Agent:
        def deregister_memory(self, registration, *, backends):
            assert registration == "idle"

    native = NixlNative.__new__(NixlNative)
    native.idle_direct = {}
    native.agent = Agent()
    active = Region(bytearray(4), 1, "active")
    idle = Region(bytearray(6), 2, "idle", source_key=("peer", 6))
    native.regions = {1: active, 2: idle}
    native.idle_sources = {}
    native.bytes = 10
    native.release_offer(idle)
    monkeypatch.setattr(api, "_MAX_NATIVE_BYTES", 10)
    native._reserve(6)
    assert native.bytes == 4 and native.regions == {1: active}
    with pytest.raises(api.TransferError):
        native._reserve(7)
    assert native.regions == {1: active}


@pytest.mark.asyncio
async def test_plain_get_and_parser_borrow_stored_values(monkeypatch):
    async with running(monkeypatch) as (client, unit, peer, fabric):
        await client.request(peer, RequestHeader(Operation.PUT, {"global_indexes": [0]}), send={"x": [torch.arange(4)]})
        params = {"global_indexes": [0], "fields": ["x"]}
        stored = unit.storage_data.field_data["x"][0]
        inputs = []
        original = unit.payload_transfer._native.offer

        def observe(peer, data):
            inputs.append(data["x"][0] is stored)
            return original(peer, data)

        monkeypatch.setattr(unit.payload_transfer._native, "offer", observe)
        plain = await client.request(peer, RequestHeader(Operation.GET, params))

        def parse(data, *_):
            data["x"][0] = torch.zeros_like(data["x"][0])
            return data

        await client.request(peer, RequestHeader(Operation.GET, dict(params, data_parser=lambda d, *_: d)))
        parsed = await client.request(peer, RequestHeader(Operation.GET, dict(params, data_parser=parse)))
        assert inputs == [True, True, False]
        assert not parsed.payload["x"][0].any()
        plain.payload["x"][0].zero_()
        torch.testing.assert_close(stored, torch.arange(4))


@pytest.mark.asyncio
async def test_parallel_gets_drain_before_update_and_later_reads(monkeypatch):
    from threading import Event

    async with running(monkeypatch) as (client, unit, peer, fabric):
        params = {"global_indexes": [0]}
        await client.request(peer, RequestHeader(Operation.PUT, params), send={"x": [torch.ones(1)]})
        get = RequestHeader(Operation.GET, dict(params, fields=["x"]))
        update = RequestHeader(
            Operation.UPDATE,
            dict(
                params,
                merge_fn=lambda a, b: a + b,
                merge_plan={"x": {"held": [True], "dtype": torch.float32, "is_non_tensor": False}},
            ),
        )
        ready, resume = Event(), Event()
        original = client._native.read
        active = 0

        async def delayed(*args, **kwargs):
            nonlocal active
            active += 1
            assert active <= 4
            if active == 4:
                ready.set()
            try:
                while not resume.is_set():
                    await asyncio.sleep(0.001)
                return await original(*args, **kwargs)
            finally:
                active -= 1

        monkeypatch.setattr(client._native, "read", delayed)
        readers = asyncio.gather(*(client.request(peer, get) for _ in range(4)))
        try:
            assert await asyncio.to_thread(ready.wait, 5)
            write = asyncio.create_task(client.request(peer, update, send={"x": [torch.ones(1)]}))
            last = asyncio.create_task(client.request(peer, get))
            await asyncio.sleep(0.02)
            assert not write.done() and not last.done()
        finally:
            resume.set()
        assert all(r.payload["x"][0].item() == 1 for r in await readers)
        await write
        assert (await last).payload["x"][0].item() == 2
        assert not fabric[2]


def test_direct_offer_shares_registration_and_falls_back_on_gaps():
    class Agent:
        def register_memory(self, descriptors, kind, *, backends):
            return descriptors

        def get_partial_agent_metadata(self, registration, *, backends):
            return b"key"

        def deregister_memory(self, registration, *, backends):
            released.append(registration)

    released = []
    native = NixlNative.__new__(NixlNative)
    native.idle_direct = {}
    native.agent = Agent()
    native.regions, native.idle_sources, native.bytes = {}, {}, 0
    x = torch.arange(24).reshape(3, 8)
    rows = {"x": list(x)}
    first, offer = native.offer("peer", rows)
    assert first.direct and offer[:2] == (x.data_ptr(), x.nbytes)
    second, other = native.offer("peer", {"x": [x]})
    assert first is second and offer[3] == other[3]
    assert native.bytes == x.nbytes
    native.release_offer(first)
    assert not released
    native.release_offer(second)
    again, cached = native.offer("peer", rows)
    assert again is first and cached[3] == offer[3]
    native.release_offer(again)
    again.expires = 0
    native.pending_reads = {}
    native.reap_reads()
    assert len(released) == 1 and native.bytes == 0
    direct, _ = native.offer("peer", rows)
    native.release_offer(direct)
    native._reserve(2 * 1024**3)
    assert not native.idle_direct and native.bytes == 0
    packed, _ = native.offer("peer", {"x": [x[0], x[2]]})
    assert not packed.direct
    native.release_offer(packed)
    native.close()


@pytest.mark.asyncio
async def test_small_rpc_control_packets(monkeypatch):
    from transfer_queue.storage.payload_transfer.nixl import nixl_transfer as wire

    async with running(monkeypatch) as (client, unit, peer, fabric):
        sent = []
        original = FakeNative.send_notif

        def record(self, peer, raw):
            kind = wire.parse_packet(raw)[2]
            if kind not in (wire._READY, wire._READY_ACK, wire._HEARTBEAT):
                sent.append(kind)
            original(self, peer, raw)

        monkeypatch.setattr(FakeNative, "send_notif", record)
        await client.request(peer, RequestHeader(Operation.PUT, {"global_indexes": [0]}), send={"x": [1]})
        assert sent == [wire._SMALL, wire._SMALL, wire._ACK]
        sent.clear()
        get = RequestHeader(Operation.GET, {"global_indexes": [0], "fields": ["x"]})
        assert (await client.request(peer, get)).payload["x"] == [1]
        assert sent == [wire._SMALL, wire._SMALL, wire._ACK, wire._RELEASE, wire._ACK]
        assert not fabric[2]
