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

"""Management bootstrap routing, deduplication and lifecycle contracts."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from threading import Event, get_ident
from uuid import uuid4

import pytest
import zmq.asyncio
from omegaconf import OmegaConf

from transfer_queue.storage.payload_transfer import PayloadPeerInfo, TransferError
from transfer_queue.storage.payload_transfer.nixl.bootstrap_rpc import (
    PayloadBootstrapServer,
    exchange_payload_bootstrap,
)
from transfer_queue.storage.simple_storage import SimpleStorageUnit
from transfer_queue.utils.zmq_utils import STORAGE_MANAGER_IDENTITY_PREFIX, ZMQSocketPool


def envelope(blob=b"client-${unclosed}\x00"):
    return dict(backend="nixl", version=1, generation="client-generation", handshake_id="one", blob=blob)


@asynccontextmanager
async def running(monkeypatch, server=None):
    monkeypatch.setattr("transfer_queue.storage.simple_storage.get_node_ip_address", lambda: "127.0.0.1")
    unit = SimpleStorageUnit.__ray_metadata__.modified_class({})
    if server is not None:
        monkeypatch.setattr(unit.payload_transfer, "handle_bootstrap", server.exchange)
    context = zmq.asyncio.Context()
    pool = ZMQSocketPool(context, STORAGE_MANAGER_IDENTITY_PREFIX + uuid4().hex, "put_get_socket", timeout=2)
    try:
        yield unit, pool
    finally:
        pool.close()
        context.destroy(linger=0)
        if server is not None:
            server.shutdown()
        unit.shutdown()


async def call(unit, pool, **kwargs):
    return await exchange_payload_bootstrap(
        pool,
        unit.zmq_server_info,
        owner_id="manager",
        generation="client-generation",
        handshake_id="one",
        blob=b"client-${unclosed}\x00",
        **kwargs,
    )


@pytest.mark.asyncio
async def test_real_management_route_deduplicates_and_preserves_binary_metadata(monkeypatch):
    calls = []
    with ThreadPoolExecutor(max_workers=1) as owner:

        def import_metadata(blob):
            calls.append((blob, get_ident()))
            return b"server-${unclosed}\x00"

        server = PayloadBootstrapServer(lambda blob: owner.submit(import_metadata, blob))
        async with running(monkeypatch, server) as (unit, pool):
            results = await asyncio.gather(*(call(unit, pool) for _ in range(8)), return_exceptions=True)
            assert results == [b"server-${unclosed}\x00"] * 8
            assert len(calls) == 1
            assert calls[0][1] not in (get_ident(), unit.worker_thread.ident)
            peer = PayloadPeerInfo("nixl", results[0])
            config = OmegaConf.create({"peer": peer}, flags={"allow_objects": True})
            assert config.peer.address == results[0]
            assert "${" not in repr(peer)


@pytest.mark.asyncio
async def test_zmq_default_rejects_bootstrap_without_killing_worker(monkeypatch):
    async with running(monkeypatch) as (unit, pool):
        for _ in range(2):
            with pytest.raises(TransferError, match="does not support") as error:
                await call(unit, pool)
            assert not error.value.transient
        assert unit.worker_thread.is_alive()


@pytest.mark.asyncio
async def test_timeout_retains_admitted_metadata_for_same_id_retry(monkeypatch):
    entered, release = Event(), Event()
    calls = []
    with ThreadPoolExecutor(max_workers=1) as owner:

        def import_metadata(blob):
            calls.append(blob)
            entered.set()
            assert release.wait(5)
            return b"server"

        server = PayloadBootstrapServer(lambda blob: owner.submit(import_metadata, blob), timeout=0.05)
        async with running(monkeypatch, server) as (unit, pool):
            try:
                with pytest.raises(TransferError) as error:
                    await call(unit, pool)
                assert error.value.transient
                assert entered.is_set()
            finally:
                release.set()
            assert await call(unit, pool) == b"server"
            assert len(calls) == 1


def test_validation_conflicting_ids_and_budget_do_not_import_again():
    with ThreadPoolExecutor(max_workers=1) as owner:
        server = PayloadBootstrapServer(lambda blob: owner.submit(lambda: b"server"), max_sessions=1)
        assert server.exchange(envelope()) == b"server"
        with pytest.raises(ValueError, match="different metadata"):
            server.exchange(envelope(b"different"))
        with pytest.raises(ValueError, match="budget"):
            server.exchange(dict(envelope(), handshake_id="two"))
        for body in (
            dict(envelope(), version=2),
            dict(envelope(), backend="ucx"),
            dict(envelope(), blob=b""),
            dict(envelope(), fields=["data"]),
        ):
            with pytest.raises(ValueError):
                server.exchange(body)
        server.shutdown()
        with pytest.raises(ValueError, match="shutting down"):
            server.exchange(envelope())


def test_shutdown_drains_owner_work_without_holding_admission_lock(monkeypatch):
    entered, release, draining = Event(), Event(), Event()
    from concurrent.futures import wait

    def observe_drain(futures):
        draining.set()
        return wait(futures)

    monkeypatch.setattr("transfer_queue.storage.payload_transfer.nixl.bootstrap_rpc.wait", observe_drain)
    with ThreadPoolExecutor(max_workers=1) as owner, ThreadPoolExecutor(max_workers=2) as callers:

        def import_metadata(blob):
            entered.set()
            assert release.wait(5)
            return b"server"

        server = PayloadBootstrapServer(lambda blob: owner.submit(import_metadata, blob), timeout=0.01)
        try:
            with pytest.raises(TimeoutError):
                server.exchange(envelope())
            assert entered.is_set()
            closing = callers.submit(server.shutdown)
            assert draining.wait(2)
            assert not closing.done()
            with pytest.raises(ValueError, match="shutting down"):
                server.exchange(envelope())
        finally:
            release.set()
        closing.result(timeout=2)


@pytest.mark.asyncio
async def test_client_timeout_does_not_cancel_owner_operation(monkeypatch):
    from transfer_queue.storage.payload_transfer import TransferTimeout

    entered, release = Event(), Event()
    with ThreadPoolExecutor(max_workers=1) as owner:

        def import_metadata(blob):
            entered.set()
            assert release.wait(5)
            return b"server"

        server = PayloadBootstrapServer(lambda blob: owner.submit(import_metadata, blob))
        async with running(monkeypatch, server) as (unit, pool):
            try:
                with pytest.raises(TransferTimeout):
                    await call(unit, pool, timeout=0.1)
                assert entered.is_set()
            finally:
                release.set()
            assert await call(unit, pool) == b"server"


def test_retire_exact_handshake_and_release_failed_admission():
    from concurrent.futures import Future

    replies = iter([ValueError("bad metadata"), b"first", b"second", b"third"])

    def submit(blob):
        future = Future()
        reply = next(replies)
        if isinstance(reply, Exception):
            future.set_exception(reply)
        else:
            future.set_result(reply)
        return future

    server = PayloadBootstrapServer(submit, max_sessions=2)
    with pytest.raises(ValueError, match="bad metadata"):
        server.exchange(dict(envelope(), handshake_id="bad"))
    assert server.exchange(envelope()) == b"first"
    assert server.exchange(dict(envelope(), handshake_id="two")) == b"second"
    server.retire(b"second")
    assert server.exchange(envelope()) == b"first"
    assert server.exchange(dict(envelope(), handshake_id="three")) == b"third"
