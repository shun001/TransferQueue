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

"""NIXL UCX registration and READ, owned by the adapter's I/O thread."""

import asyncio
import ctypes
from dataclasses import dataclass, field
from time import monotonic
from uuid import uuid4

from transfer_queue.storage.payload_transfer.errors import TransferError
from transfer_queue.storage.payload_transfer.nixl.protocol import unpack_message
from transfer_queue.utils.serial_utils import calc_packed_size, decode, encode, pack_into

_BACKENDS = ["UCX"]
# Keep memory and its agent alive if the binding cannot prove native quiescence.
_quarantined = []
_MAX_NATIVE_BYTES = 2 * 1024**3


@dataclass
class Region:
    buffer: bytearray | tuple[memoryview, ...]
    address: int
    registration: object
    handle: object = None
    source_key: tuple | None = None
    metadata: bytes | None = None
    generation: bytes = field(default_factory=lambda: uuid4().bytes)
    reader_peer: str | None = None
    lease: tuple | None = None
    users: int = 0
    expires: float = 0

    @property
    def direct(self):
        return isinstance(self.buffer, tuple)

    @property
    def size(self):
        return sum(frame.nbytes for frame in self.buffer) if self.direct else len(self.buffer)


def agent_name(value):
    return value.decode() if isinstance(value, bytes) else value


class ReadStopped(TransferError):
    """This offer will not be accessed again, even though the read failed."""


class NixlNative:
    def __init__(self):
        try:
            from nixl._api import nixl_agent, nixl_agent_config, nixl_thread_sync_t
        except ImportError as exc:
            raise RuntimeError("the nixl payload backend requires NIXL with the UCX plugin") from exc
        if _quarantined:
            raise TransferError("restart the process before creating another NIXL agent after unsafe teardown")
        self.name = "tq_" + uuid4().hex
        self.agent = nixl_agent(
            self.name,
            nixl_agent_config(
                backends=_BACKENDS,
                enable_listen_thread=False,
                # The owning loop already advances UCX via notifications and
                # READ state checks. A separate progress thread spins when idle.
                enable_prog_thread=False,
                sync_mode=nixl_thread_sync_t.NIXL_THREAD_SYNC_STRICT,
            ),
        )
        # Captured before registration: the 1.5 Python convenience API cannot
        # construct an empty registration descriptor from [].
        self._connection_metadata = self.agent.get_agent_metadata()
        self.regions = {}
        self.pending_reads = {}
        self.idle_sources = {}
        self.idle_direct = {}
        self.remote_sources = {}
        self.connections = {}
        self.bytes = 0

    def connection_metadata(self):
        return self._connection_metadata

    def load(self, metadata):
        name = agent_name(self.agent.add_remote_agent(metadata))
        self.connections.setdefault(name, metadata)
        return name

    def _register(self, buffer, address=None, size=None):
        if address is None:
            size = len(buffer)
            address = ctypes.addressof(ctypes.c_char.from_buffer(buffer))
        if self.bytes + size > _MAX_NATIVE_BYTES:
            raise TransferError("NIXL registered memory budget exhausted")
        registration = self.agent.register_memory([(address, size, 0, "")], "DRAM", backends=_BACKENDS)
        region = Region(buffer, address, registration)
        self.regions[address] = region
        self.bytes += size
        return region

    def free(self, region):
        if region.handle is not None:
            raise RuntimeError("cannot unregister memory held by an active READ")
        self.agent.deregister_memory(region.registration, backends=_BACKENDS)
        del self.regions[region.address]
        self.bytes -= region.size

    def _reserve(self, size):
        if size > _MAX_NATIVE_BYTES:
            raise TransferError("NIXL payload exceeds registered memory budget")
        # Only acknowledged sources are evictable. The reader invalidates
        # obsolete remote keys before importing a replacement registration.
        while self.bytes + size > _MAX_NATIVE_BYTES:
            if self.idle_direct:
                self._drop_direct(next(iter(self.idle_direct)))
                continue
            if not self.idle_sources:
                raise TransferError("NIXL registered memory budget exhausted")
            key = next(iter(self.idle_sources))
            available = self.idle_sources[key]
            region = available.pop()
            if not available:
                del self.idle_sources[key]
            self.regions[region.address] = region
            self.free(region)

    def _register_source(self, peer, buffer, address=None, size=None):
        region = self._register(buffer, address, size)
        region.source_key = peer, region.size
        try:
            region.metadata = self.agent.get_partial_agent_metadata(region.registration, backends=_BACKENDS)
        except Exception:
            self.free(region)
            raise
        return region

    def _direct_offer(self, peer, frames):
        # The codec exposes CPU tensor/array storage as byte views. Only
        # export a gap-free span, retaining every owner until the last READ.
        views = tuple(frames[1:])
        if not views or len(views) > 128 or len(frames[0]) > 4096:
            return None
        size = 0
        for view in views:
            if not isinstance(view, memoryview) or not view.nbytes or view.readonly or not view.c_contiguous:
                return None
            start = ctypes.addressof(ctypes.c_char.from_buffer(view))
            if not size:
                address = start
            elif start != address + size:
                return None
            size += view.nbytes

        cached = self.idle_direct.get(peer)
        if cached is not None and (cached.address != address or cached.size != size):
            self._drop_direct(peer)
            cached = None
        for owner, other in list(self.idle_direct.items()):
            if owner != peer and other.address < address + size and address < other.address + other.size:
                self._drop_direct(owner)
        region = self.regions.get(address)
        if region is not None:
            if not region.direct or region.source_key != (peer, size):
                return None
        elif cached is not None:
            region = self.idle_direct.pop(peer)
            self.regions[address] = region
        else:
            if any(a < address + size and address < a + r.size for a, r in self.regions.items()):
                return None
            self._reserve(size)
            region = self._register_source(peer, views, address, size)
        region.users += 1
        layout = frames[0], [v.nbytes for v in views]
        return region, (address, size, region.metadata, region.generation, layout)

    def offer(self, peer, data):
        frames = encode(data)
        direct = self._direct_offer(peer, frames)
        if direct is not None:
            return direct
        size = calc_packed_size(frames)
        key = peer, size
        available = self.idle_sources.get(key)
        if available:
            region = available.pop()
            if not available:
                del self.idle_sources[key]
            self.regions[region.address] = region
        else:
            self._reserve(size)
            region = self._register_source(peer, bytearray(size))
        try:
            pack_into(region.buffer, frames)
        except Exception:
            self.release_offer(region)
            raise
        return region, (region.address, size, region.metadata, region.generation)

    def _drop_direct(self, peer):
        region = self.idle_direct.pop(peer)
        self.regions[region.address] = region
        self.free(region)

    def release_offer(self, region):
        if region.direct:
            region.users -= 1
            if not region.users:
                # Keep just the most recent span per peer across bursts.
                # Re-registering the same address forces a remote key reload.
                peer = region.source_key[0]
                if peer in self.idle_direct:
                    self._drop_direct(peer)
                del self.regions[region.address]
                region.expires = monotonic() + 1
                self.idle_direct[peer] = region
            return
        self.idle_sources.setdefault(region.source_key, []).append(region)
        del self.regions[region.address]

    def retire_peer(self, peer):
        if self.busy(peer):
            return
        if peer in self.idle_direct:
            self._drop_direct(peer)
        self.agent.remove_remote_agent(peer)
        self.remote_sources.pop(peer, None)
        self.connections.pop(peer, None)
        for key in [key for key in self.idle_sources if key[0] == peer]:
            for region in self.idle_sources.pop(key):
                self.regions[region.address] = region
                self.free(region)

    async def read(self, peer, offer, *, timeout, lease=None):
        try:
            region, size = await self._prepare_read(peer, offer, timeout)
            region.lease = lease
        except Exception as exc:
            raise ReadStopped(str(exc)) from exc
        try:
            await self._transfer(peer, offer[0], region, size, timeout)
            if len(offer) == 4:
                return unpack_message(region.buffer), size
            header, lengths = offer[4]
            if (
                not 0 < len(lengths) <= 128
                or any(type(n) is not int or n <= 0 for n in lengths)
                or sum(lengths) != size
            ):
                raise TransferError("invalid NIXL direct frame layout")
            frames = [header]
            view = memoryview(region.buffer)
            offset = 0
            for length in lengths:
                frames.append(view[offset : offset + length])
                offset += length
            return decode(frames), size
        except Exception as exc:
            if region.handle is None:
                raise ReadStopped(str(exc)) from exc
            raise

    async def _prepare_read(self, peer, offer, timeout):
        address, size, metadata, generation = offer[:4]
        if type(address) is not int or address <= 0 or type(size) is not int or size <= 0:
            raise TransferError("invalid NIXL READ offer")
        known = self.remote_sources.setdefault(peer, {})
        identity = (size, generation)
        if known.get(address) != identity:
            # A recycled virtual address may have a different UCX key. Never
            # invalidate an endpoint while a transfer still depends on it.
            overlap = any(a < address + size and address < a + length for a, (length, _) in known.items())
            if overlap or len(known) >= 128:
                deadline = monotonic() + timeout / 2
                while self.busy(peer):
                    if monotonic() >= deadline:
                        raise TransferError("NIXL peer still has outstanding transfers")
                    await asyncio.sleep(0.001)
                self.agent.remove_remote_agent(peer)
                known.clear()
                if self.load(self.connections[peer]) != peer:
                    raise TransferError("NIXL connection identity mismatch")
            if self.load(metadata) != peer:
                raise TransferError("NIXL READ metadata belongs to a different peer")
            known[address] = identity
        self._reserve(size)
        region = self._register(bytearray(size))
        region.reader_peer = peer
        return region, size

    def busy(self, peer):
        return any(r.reader_peer == peer or (r.source_key and r.source_key[0] == peer) for r in self.regions.values())

    async def _transfer(self, peer, address, region, size, timeout):
        try:
            local = self.agent.get_xfer_descs([(region.address, size, 0)], "DRAM")
            remote = self.agent.get_xfer_descs([(address, size, 0)], "DRAM")
            region.handle = self.agent.initialize_xfer("READ", local, remote, peer, backends=_BACKENDS)
            state = self.agent.transfer(region.handle)
            deadline = monotonic() + timeout
            polls = 0
            while state == "PROC":
                if monotonic() >= deadline:
                    raise asyncio.TimeoutError("NIXL READ still in progress")
                # Let small READs complete within the notification burst.
                await asyncio.sleep(0 if polls < 3 else 0.001)
                polls += 1
                state = self.agent.check_xfer_state(region.handle)
            if state != "DONE":
                raise TransferError(f"NIXL READ entered {state}")
            self.agent.release_xfer_handle(region.handle)
            region.handle = None
        finally:
            if region.handle is None:
                self.free(region)
            else:
                self.pending_reads[region.address] = region

    def reap_reads(self):
        """A timed-out READ retains its destination until NIXL reports DONE."""
        now = monotonic()
        while self.idle_direct:
            peer = next(iter(self.idle_direct))
            if self.idle_direct[peer].expires > now:
                break
            self._drop_direct(peer)
        completed = []
        for address, region in list(self.pending_reads.items()):
            try:
                state = self.agent.check_xfer_state(region.handle)
                if state == "PROC":
                    continue
                if state == "DONE":
                    self.agent.release_xfer_handle(region.handle)
                    region.handle = None
                    self.free(region)
                    if region.lease is not None:
                        completed.append((region.reader_peer, *region.lease))
            except Exception:
                # No safe proof of quiescence; close() retains this region.
                pass
            del self.pending_reads[address]
        return completed

    def close(self):
        if self.regions:
            _quarantined.append(self)
            raise TransferError(f"NIXL teardown retained {self.bytes} bytes pending process exit")
        for peer in list(self.idle_direct):
            self._drop_direct(peer)
        for available in self.idle_sources.values():
            for region in available:
                self.regions[region.address] = region
                self.free(region)
        self.idle_sources.clear()
        self.agent = None
