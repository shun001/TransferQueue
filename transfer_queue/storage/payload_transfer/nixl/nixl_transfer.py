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

"""SimpleStorage payload RPCs over NIXL notifications and receiver-initiated READ."""

import asyncio
import logging
from concurrent.futures import Future, ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from threading import Event, Lock, Thread
from time import monotonic, sleep
from uuid import uuid4

import msgpack

from transfer_queue.storage.payload_transfer.base import (
    Operation,
    PayloadPeerInfo,
    PayloadReply,
    PayloadTransfer,
    RequestHeader,
)
from transfer_queue.storage.payload_transfer.errors import StorageRejected, TransferError, TransferTimeout
from transfer_queue.storage.payload_transfer.nixl.bootstrap_rpc import (
    PayloadBootstrapServer,
    exchange_payload_bootstrap,
)
from transfer_queue.storage.payload_transfer.nixl.native import NixlNative, ReadStopped, agent_name
from transfer_queue.storage.payload_transfer.nixl.protocol import (
    CHUNK_BYTES,
    MAX_CONTROL_BYTES,
    Assembly,
    pack_message,
    packet,
    parse_packet,
    unpack_message,
)
from transfer_queue.utils.zmq_utils import ZMQServerInfo

logger = logging.getLogger(__name__)

_READY, _READY_ACK, _SMALL, _START, _CHUNK, _ACK, _HEARTBEAT, _ABORT, _LATE_DONE, _RELEASE = range(10)
_FAST_POLL_SECONDS = 0.002
_TIMEOUT = 30
_MAX_SESSIONS = 128
_MAX_ASSEMBLY_BYTES = 32 * 1024 * 1024
_DELIVERED = 2**32 - 1
_RELEASED = _DELIVERED - 1


@dataclass
class Session:
    """Track a peer session's request sequence, notifications and pending replies."""

    peer: str
    id: bytes
    ready: asyncio.Event = field(default_factory=asyncio.Event)
    inbox: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=8))
    ack: asyncio.Queue = field(default_factory=lambda: asyncio.Queue(maxsize=8))
    next_message: int = 0
    received: int = 0
    assembly: Assembly | None = None
    worker: asyncio.Task | None = None
    failed: bool = False
    bootstrap_response: bytes | None = None
    last_seen: float = field(default_factory=monotonic)
    processing: bool = False
    request_id: int = 0
    waiting_ack: tuple | None = None


_MAX_PARALLEL_GETS = 4


class _PeerRequests:
    """Concurrent plain GETs, with ordered barriers for writes and user callbacks."""

    def __init__(self):
        self.queue = asyncio.Lock()
        self.changed = asyncio.Event()
        self.active = set()
        self.exclusive = False

    @asynccontextmanager
    async def acquire(self, parallel):
        # Only the queue head waits for slots. A queued UPDATE therefore
        # cannot be overtaken by later GETs while earlier READs drain.
        async with self.queue:
            while self.active and (not parallel or self.exclusive or len(self.active) >= _MAX_PARALLEL_GETS):
                self.changed.clear()
                await self.changed.wait()
            self.exclusive = not parallel
            slot = next(i for i in range(_MAX_PARALLEL_GETS) if i not in self.active)
            self.active.add(slot)
        try:
            yield slot
        finally:
            self.active.remove(slot)
            self.changed.set()


class NixlPayloadTransfer(PayloadTransfer):
    """Exchange SimpleStorage payloads through NIXL notifications and receiver-initiated READs."""

    def __init__(self, *, owner_id, pool=None, native_factory=NixlNative):
        self.owner_id = owner_id
        self.pool = pool
        self._closing = Event()
        self._admission = Lock()
        self._started = Future()
        self._stopped = Future()
        self._native_factory = native_factory
        self._handler = None
        self._bootstrap: PayloadBootstrapServer | None = None
        self._executor = None
        self._sessions = {}
        self._leases = {}
        self._clients = {}
        self._requests = {}
        self._tasks = set()
        self._thread = Thread(target=self._run, name="tq-nixl-io", daemon=True)
        self._thread.start()
        self._started.result()

    def _run(self):
        try:
            asyncio.run(self._run_loop())
            self._stopped.set_result(None)
        except Exception as exc:
            if not self._started.done():
                self._started.set_exception(exc)
            else:
                self._stopped.set_exception(exc)

    async def _run_loop(self):
        self._loop = asyncio.get_running_loop()
        self._stop = asyncio.Event()
        self._fast_until = 0.0
        self._native = self._native_factory()
        self._started.set_result(None)
        next_check = monotonic() + 5
        try:
            while not self._stop.is_set():
                for peer, sid, request_id in self._native.reap_reads() or ():
                    try:
                        self._native.agent.send_notif(peer, packet(sid, request_id, _LATE_DONE))
                        self._retire_unused_peer(peer)
                    except Exception:
                        logger.warning("Unable to report late NIXL READ completion", exc_info=True)
                if monotonic() >= next_check:
                    self._check_sessions()
                    next_check = monotonic() + 5
                try:
                    notifications = self._native.agent.get_new_notifs(backends=["UCX"])
                except Exception:
                    logger.exception("NIXL notification poll failed")
                    await asyncio.sleep(0.1)
                    continue
                for raw_peer, messages in notifications.items():
                    for raw in messages:
                        self._receive_packet(agent_name(raw_peer), raw)
                # Linux asyncio rounds short timers up to a millisecond. Only
                # this dedicated I/O thread takes a short nap between bursts.
                if notifications:
                    self._fast_until = monotonic() + _FAST_POLL_SECONDS
                if monotonic() < self._fast_until:
                    await asyncio.sleep(0)
                    if not notifications:
                        sleep(0.00005)
                else:
                    await asyncio.sleep(0.001)
        finally:
            tasks = list(self._tasks)
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)
            if self._executor is not None:
                self._executor.shutdown(wait=True, cancel_futures=True)
            self._native.close()

    def _check_sessions(self):
        now = monotonic()
        for session in list(self._sessions.values()):
            if session.failed or now - session.last_seen > 3 * _TIMEOUT:
                self._fail(session)
            elif session.ready.is_set():
                try:
                    self._notify(session, 0, _HEARTBEAT)
                except Exception:
                    self._fail(session)

    def _fail(self, session):
        if session.id not in self._sessions:
            return
        session.failed = True
        session.assembly = None
        try:
            self._notify(session, 0, _ABORT)
        except Exception:
            logger.debug("NIXL peer unavailable during retirement", exc_info=True)
        self._retire(session)

    def _submit(self, coroutine):
        with self._admission:
            if self._closing.is_set():
                coroutine.close()
                raise TransferError("NIXL payload transfer is closing")
            return asyncio.run_coroutine_threadsafe(self._track(coroutine), self._loop)

    async def _track(self, coroutine):
        task = asyncio.current_task()
        self._tasks.add(task)
        try:
            return await coroutine
        finally:
            self._tasks.discard(task)

    def listen(self, *, handle, address=None):
        """Start the unit's serialized storage handler and bootstrap service."""
        self._handler = handle
        self._executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="tq-nixl-storage")
        self._bootstrap = PayloadBootstrapServer(self._submit_bootstrap)
        return PayloadPeerInfo("nixl", address)

    def handle_bootstrap(self, body):
        """Exchange peer metadata through the unit's management endpoint."""
        if self._bootstrap is None:
            raise ValueError("NIXL payload listener is not initialized")
        return self._bootstrap.exchange(body)

    def _submit_bootstrap(self, blob):
        return self._submit(self._accept_bootstrap(blob))

    async def _accept_bootstrap(self, blob):
        if len(self._sessions) >= _MAX_SESSIONS:
            raise TransferError("NIXL session limit reached")
        version, name, metadata = msgpack.unpackb(blob)
        if version != 3:
            raise TransferError("unsupported NIXL payload protocol")
        if not isinstance(name, str) or not isinstance(metadata, bytes):
            raise ValueError("invalid NIXL connection metadata")
        self._load_connection(name, metadata)
        session = Session(name, uuid4().bytes)
        self._sessions[session.id] = session
        session.bootstrap_response = msgpack.packb(
            (self._native.name, session.id, self._native.connection_metadata()), use_bin_type=True
        )
        return session.bootstrap_response

    def _load_connection(self, name, metadata):
        # A new logical session can share a still-live native endpoint. Loading
        # it again could invalidate metadata still referenced by a retired READ.
        if self._native.agent.check_remote_metadata(name):
            return
        if self._native.load(metadata) != name:
            raise TransferError("NIXL bootstrap agent identity mismatch")

    async def _connect(self, address, caller_loop, key):
        if len(self._sessions) >= _MAX_SESSIONS:
            raise TransferError("NIXL session limit reached")
        metadata = self._native.connection_metadata()
        request = msgpack.packb((3, self._native.name, metadata), use_bin_type=True)
        handshake_id = uuid4().hex
        for attempt in range(2):
            try:
                exchange = exchange_payload_bootstrap(
                    self.pool,
                    address,
                    owner_id=self.owner_id,
                    generation=self._native.name,
                    handshake_id=handshake_id,
                    blob=request,
                    timeout=5,
                )
                # The management pool is shared with RPCs on the client's loop.
                try:
                    exchange_future = asyncio.run_coroutine_threadsafe(exchange, caller_loop)
                except RuntimeError:
                    exchange.close()
                    raise
                response = await asyncio.wait_for(asyncio.wrap_future(exchange_future), timeout=6)
                break
            except (TransferTimeout, asyncio.TimeoutError) as exc:
                if attempt:
                    raise TransferTimeout("NIXL management bootstrap timed out") from exc
        name, session_id, remote_md = msgpack.unpackb(response)
        if not isinstance(name, str) or not isinstance(session_id, bytes) or len(session_id) != 16:
            raise TransferError("invalid NIXL bootstrap response")
        self._load_connection(name, remote_md)
        session = Session(name, session_id)
        self._sessions[session.id] = session
        self._clients[key] = session
        for attempt in range(3):
            try:
                self._notify(session, 0, _READY)
                await asyncio.wait_for(session.ready.wait(), timeout=2)
                return session
            except asyncio.TimeoutError as exc:
                if attempt == 2:
                    self._fail(session)
                    raise TransferTimeout("NIXL READY handshake timed out") from exc
            except Exception:
                self._fail(session)
                raise

    def _notify(self, session, message, kind, offset=0, size=0, payload=b""):
        self._fast_until = monotonic() + _FAST_POLL_SECONDS
        self._native.agent.send_notif(session.peer, packet(session.id, message, kind, offset, size, payload))

    async def _send(self, session, body):
        await self._send_buffer(session, pack_message((session.request_id, body), MAX_CONTROL_BYTES))

    async def _send_buffer(self, session, buffer):
        session.next_message += 1
        message = session.next_message
        size = len(buffer)
        if size <= CHUNK_BYTES:
            await self._deliver(session, message, _SMALL, 0, size, bytes(buffer))
            return
        try:
            await self._deliver(session, message, _START, 0, size, b"")
        except Exception:
            # START contains only the length. No descriptor has left this process.
            if (session.peer, session.id, session.request_id) in self._leases:
                self._unpublish(session)
            raise
        for offset in range(0, size, CHUNK_BYTES):
            await self._deliver(session, message, _CHUNK, offset, size, bytes(buffer[offset : offset + CHUNK_BYTES]))

    async def _deliver(self, session, message, kind, offset, size, payload):
        # The encoded fragment is the retransmission cache. Keep the same
        # message ID so a lost RESULT or ACK never re-enters the handler.
        token = {_SMALL: _DELIVERED, _RELEASE: _RELEASED, _START: size}.get(kind, offset)
        session.waiting_ack = (message, token)
        deadline = monotonic() + _TIMEOUT
        try:
            while not session.failed:
                self._notify(session, message, kind, offset, size, payload)
                try:
                    await asyncio.wait_for(session.ack.get(), min(0.5, _TIMEOUT / 3))
                    if session.failed:
                        break
                    return
                except asyncio.TimeoutError:
                    if monotonic() >= deadline:
                        raise
            raise TransferError("NIXL session retired during delivery")
        finally:
            session.waiting_ack = None

    def _receive_packet(self, peer, raw):
        session = None
        try:
            sid, message, kind, offset, size, body = parse_packet(raw)
            if kind == _LATE_DONE:
                region = self._leases.pop((peer, sid, message), None)
                if region is not None:
                    self._native.release_offer(region)
                    self._retire_unused_peer(peer)
                return
            session = self._sessions.get(sid)
            if session is None or session.peer != peer or session.failed:
                return
            if kind == _ABORT:
                session.failed = True
                self._retire(session)
                return
            if kind != _HEARTBEAT or (session.ready.is_set() and session.assembly is None):
                session.last_seen = monotonic()
            if kind == _HEARTBEAT:
                return
            if kind == _READY and self._handler is not None:
                session.ready.set()
                self._notify(session, 0, _READY_ACK)
                return
            if kind == _READY_ACK and self._handler is None:
                session.ready.set()
                return
            if not session.ready.is_set():
                return
            if kind == _RELEASE and self._handler is not None:
                # The READ is complete. Duplicate releases must only ACK the
                # original lease, even if a later GET reuses its address.
                if (peer, sid, message) in self._leases:
                    region = self._leases.pop((peer, sid, message))
                    self._native.release_offer(region)
                self._notify(session, message, _ACK, offset=_RELEASED)
                return
            if kind == _ACK:
                if session.waiting_ack == (message, offset) and session.ack.empty():
                    session.waiting_ack = None
                    session.ack.put_nowait(True)
                return
            if message <= session.received:
                if message == session.received and kind in (_SMALL, _CHUNK):
                    self._notify(session, message, _ACK, offset=_DELIVERED if kind == _SMALL else offset)
                return
            if message != session.received + 1:
                raise TransferError("out of sequence NIXL control message")
            if kind == _START:
                if session.assembly is not None and session.assembly.size == size:
                    self._notify(session, message, _ACK, offset=size)
                    return
                used = sum(s.assembly.size for s in self._sessions.values() if s.assembly is not None)
                if session.assembly is not None or used + size > _MAX_ASSEMBLY_BYTES:
                    raise TransferError("NIXL reassembly budget exhausted")
                session.assembly = Assembly(size)
                self._notify(session, message, _ACK, offset=size)
                return
            if kind == _CHUNK:
                assembly = session.assembly
                if assembly is None or assembly.size != size:
                    raise TransferError("NIXL fragment has no matching offer")
                complete = assembly.add(offset, body)
                self._notify(session, message, _ACK, offset=offset)
                if not complete:
                    return
                body = assembly.buffer
                session.assembly = None
            elif kind != _SMALL or len(body) != size or session.assembly is not None:
                raise TransferError("invalid NIXL control packet")
            session.received = message
            session.inbox.put_nowait(body)
            # One outstanding RPC per session. Its next response also
            # confirms delivery of a small request. Retries still get ACKs.
            if self._handler is None:
                if session.waiting_ack == (session.next_message, _DELIVERED):
                    session.waiting_ack = None
                    session.ack.put_nowait(True)
                if kind == _SMALL:
                    self._notify(session, message, _ACK, offset=_DELIVERED)
            if self._handler is not None and session.worker is None and not self._closing.is_set():
                session.worker = asyncio.create_task(self._track(self._serve(session)))
        except Exception:
            if session is not None and session.peer == peer:
                self._fail(session)
            logger.exception("invalid NIXL notification from %s", peer)

    @staticmethod
    async def _receive(session):
        raw = await asyncio.wait_for(session.inbox.get(), _TIMEOUT)
        if raw is None:
            raise TransferError("NIXL session retired while awaiting response")
        request_id, body = unpack_message(raw)
        if request_id != session.request_id:
            raise TransferError("NIXL response belongs to another request")
        return body

    async def _serve(self, session):
        try:
            while not self._closing.is_set():
                request_id, command = unpack_message(await session.inbox.get())
                if request_id <= session.request_id:
                    continue
                session.request_id = request_id
                session.processing = True
                if tuple(command) == ("close",):
                    await self._send(session, ("closed",))
                    self._retire(session)
                    return
                await self._serve_one(session, command)
                del command
                session.processing = False
        except asyncio.CancelledError:
            raise
        except Exception:
            self._fail(session)
            logger.exception("NIXL storage session failed")

    def _publish(self, session, region):
        # Exactly one side exports one buffer per RPC. A late completion
        # must never release a later use of the same virtual address.
        self._leases[session.peer, session.id, session.request_id] = region

    def _unpublish(self, session):
        region = self._leases.pop((session.peer, session.id, session.request_id))
        self._native.release_offer(region)

    async def _serve_one(self, session, command):
        # Do not retain snapshots and input buffers in an idle session worker.
        operation, params, offer = command
        header = RequestHeader(Operation(operation), params)
        data = None
        if header.operation != Operation.GET:
            try:
                data, _ = await self._native.read(
                    session.peer, offer, timeout=_TIMEOUT, lease=(session.id, session.request_id)
                )
            except ReadStopped as exc:
                await self._send(session, ("read_stopped", str(exc)))
                return
        # As with ZMQ, parsers and merges replace values. The reply owns
        # references to the old buffers even if another request replaces them.
        try:
            reply = await self._loop.run_in_executor(self._executor, self._handler, header, data)
            if header.operation == Operation.GET:
                region, offer = self._native.offer(session.peer, reply.payload)
        except StorageRejected as exc:
            await self._send(session, ("rejected", str(exc), exc.missing_key))
            return
        except Exception as exc:
            if header.operation != Operation.GET:
                raise
            await self._send(session, ("offer_failed", str(exc)))
            return
        if header.operation == Operation.GET:
            try:
                buffer = pack_message((session.request_id, ("offer", reply.meta, offer)), MAX_CONTROL_BYTES)
            except Exception:
                self._native.release_offer(region)
                raise
            self._publish(session, region)
            await self._send_buffer(session, buffer)
        else:
            # A terminal result (including rejection) proves READ completion.
            await self._send(session, ("result", reply.meta))

    async def request(self, peer_info, header, *, send=None):
        """Submit a storage request while keeping exported buffers alive across caller cancellation."""
        if self.pool is None or peer_info.backend != "nixl" or not isinstance(peer_info.address, ZMQServerInfo):
            raise TransferError("invalid NIXL payload peer")
        if (header.operation == Operation.GET) != (send is None):
            raise ValueError("GET takes no send data and PUT/UPDATE require send data")
        staging_lock = Lock()
        cancelled = Event()
        caller_loop = asyncio.get_running_loop()
        future = self._submit(self._request(peer_info.address, header, send, staging_lock, cancelled, caller_loop))
        wrapped = asyncio.wrap_future(future)
        # Caller cancellation cannot revoke an exported buffer or cancel a shared handshake.
        wrapped.add_done_callback(lambda done: None if done.cancelled() else done.exception())
        try:
            return await asyncio.shield(wrapped)
        except asyncio.CancelledError:
            # Wait only for local staging to finish. No native call may read caller
            # memory once cancellation returns to the caller.
            with staging_lock:
                cancelled.set()
            raise

    async def _request(self, address, header, data, staging_lock, cancelled, caller_loop):
        requests = self._requests.setdefault(address.id, _PeerRequests())
        parallel = header.operation == Operation.GET and header.params.get("data_parser") is None
        async with requests.acquire(parallel) as slot:
            key = (address.id, slot)
            if cancelled.is_set():
                return None
            if self._closing.is_set():
                raise TransferError("NIXL payload transfer is closing")
            session = self._clients.get(key)
            if session is None or session.failed:
                session = await self._connect(address, caller_loop, key)
            with staging_lock:
                if cancelled.is_set():
                    return None
                if self._closing.is_set():
                    raise TransferError("NIXL payload transfer is closing")
                region, offer = self._native.offer(session.peer, data) if data is not None else (None, None)
                try:
                    session.request_id += 1
                    request_buffer = pack_message(
                        (session.request_id, (header.operation.value, header.params, offer)), MAX_CONTROL_BYTES
                    )
                except Exception:
                    if region is not None:
                        self._native.release_offer(region)
                    raise
            try:
                if region is not None:
                    self._publish(session, region)
                await self._send_buffer(session, request_buffer)
                result = await self._receive(session)
                size = 0
                if region is not None:
                    if result[0] == "read_stopped":
                        self._unpublish(session)
                        raise ReadStopped(result[1])
                    if result[0] not in ("result", "rejected"):
                        raise TransferError("expected NIXL PUT/UPDATE READ completion")
                    size = offer[1]
                    self._unpublish(session)
                kind, *fields = result
                if kind == "rejected":
                    raise StorageRejected(fields[0], missing_key=fields[1])
                if kind == "offer" and header.operation == Operation.GET:
                    meta, remote_offer = fields
                    try:
                        payload, size = await self._native.read(
                            session.peer, remote_offer, timeout=_TIMEOUT, lease=(session.id, session.request_id)
                        )
                    except ReadStopped:
                        await self._release_remote(session)
                        raise
                    await self._release_remote(session)
                    return PayloadReply(meta=meta, payload=payload, wire_bytes=size)
                if kind == "offer_failed":
                    raise ReadStopped(fields[0])
                if kind == "result" and header.operation != Operation.GET:
                    return PayloadReply(meta=fields[0], wire_bytes=size)
                raise TransferError("invalid NIXL storage response")
            except (StorageRejected, ReadStopped):
                raise
            except asyncio.TimeoutError as exc:
                self._fail(session)
                if header.operation == Operation.UPDATE:
                    raise TransferError(f"NIXL UPDATE {session.request_id} outcome unknown after timeout") from exc
                raise TransferTimeout("NIXL payload request timed out") from exc
            except Exception as exc:
                self._fail(session)
                if header.operation == Operation.UPDATE:
                    raise TransferError(f"NIXL UPDATE {session.request_id} outcome unknown: {exc}") from exc
                raise TransferError(f"NIXL payload request {session.request_id} failed: {exc}") from exc

    async def _release_remote(self, session):
        await self._deliver(session, session.request_id, _RELEASE, 0, 0, b"")

    def _retire(self, session):
        if self._sessions.pop(session.id, None) is None:
            return
        if session.failed:
            if session.ack.empty():
                session.ack.put_nowait(False)
            if session.inbox.empty():
                session.inbox.put_nowait(None)
        if session.worker and session.worker is not asyncio.current_task():
            session.worker.cancel()
        if session.bootstrap_response is not None and self._bootstrap is not None:
            self._bootstrap.retire(session.bootstrap_response)
        self._retire_unused_peer(session.peer)

    def _retire_unused_peer(self, peer):
        if not any(other.peer == peer for other in self._sessions.values()):
            try:
                self._native.retire_peer(peer)
            except Exception:
                logger.exception("Could not retire NIXL peer %s", peer)

    async def _close_session(self, session):
        if session.failed or not session.ready.is_set():
            return
        try:
            session.request_id += 1
            await self._send(session, ("close",))
            if tuple(await self._receive(session)) == ("closed",):
                self._retire(session)
        except Exception:
            logger.warning("NIXL session close handshake did not finish", exc_info=True)

    async def _drain(self):
        deadline = self._loop.time() + _TIMEOUT
        while (
            self._native.regions
            or any(requests.active for requests in self._requests.values())
            or any(session.processing for session in self._sessions.values())
        ):
            if self._loop.time() >= deadline:
                break
            await asyncio.sleep(0.01)
        if (
            self.pool is not None
            and not self._native.regions
            and not any(requests.active for requests in self._requests.values())
        ):
            try:
                await asyncio.wait_for(
                    asyncio.gather(*(self._close_session(session) for session in self._clients.values())), 2
                )
            except asyncio.TimeoutError:
                logger.warning("NIXL close acknowledgement timed out")
        self._stop.set()

    def shutdown(self):
        """Stop accepting handshakes and drain the I/O loop before releasing resources."""
        # Handshakes submit work under _admission and need the I/O loop to finish.
        if self._bootstrap is not None:
            self._bootstrap.shutdown()
        with self._admission:
            if self._closing.is_set():
                return
            self._closing.set()
            asyncio.run_coroutine_threadsafe(self._drain(), self._loop)
        self._thread.join()
        self._stopped.result()
