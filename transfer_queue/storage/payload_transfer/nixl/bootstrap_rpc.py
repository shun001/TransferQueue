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

"""Session bootstrap over the existing management pool, never payload RPCs."""

import asyncio
from concurrent.futures import Future, wait
from threading import Lock
from typing import Callable

import zmq

from transfer_queue.storage.payload_transfer.errors import TransferError, TransferTimeout
from transfer_queue.utils.zmq_utils import ZMQMessage, ZMQRequestType

MAX_BOOTSTRAP_BYTES = 4 * 1024 * 1024


def _validate(body):
    if not isinstance(body, dict) or set(body) != {"backend", "version", "generation", "handshake_id", "blob"}:
        raise ValueError("invalid bootstrap envelope")
    if body["backend"] != "nixl" or type(body["version"]) is not int or body["version"] != 1:
        raise ValueError("unsupported bootstrap backend or version")
    for key in ("generation", "handshake_id"):
        if not isinstance(body[key], str) or not 1 <= len(body[key]) <= 128:
            raise ValueError(f"invalid bootstrap {key}")
    if not isinstance(body["blob"], bytes) or not 0 < len(body["blob"]) <= MAX_BOOTSTRAP_BYTES:
        raise ValueError("invalid bootstrap metadata size or type")


async def exchange_payload_bootstrap(pool, peer, *, owner_id, generation, handshake_id, blob, timeout=10):
    """One exchange; retries must retain the same generation, id and metadata.

    The caller's loop owns the pool lease. Cancellation retires that socket but
    does not cancel server-side metadata work or a shared backend handshake.
    """
    body = dict(backend="nixl", version=1, generation=generation, handshake_id=handshake_id, blob=blob)
    _validate(body)

    async def exchange():
        async with pool.alease(peer) as socket:
            request = ZMQMessage.create(
                request_type=ZMQRequestType.PAYLOAD_BOOTSTRAP,
                sender_id=owner_id,
                receiver_id=peer.id,
                body=body,
            )
            await socket.send_multipart(request.serialize())
            return ZMQMessage.deserialize(await socket.recv_multipart(copy=False))

    try:
        reply = await asyncio.wait_for(exchange(), timeout=timeout)
    except (asyncio.TimeoutError, zmq.Again) as exc:
        raise TransferTimeout("payload bootstrap timed out") from exc
    except zmq.ZMQError as exc:
        raise TransferError("payload bootstrap ZMQ failure", transient=True) from exc
    if reply.request_type == ZMQRequestType.PAYLOAD_BOOTSTRAP_ERROR:
        raise TransferError(
            reply.body.get("message", "bootstrap rejected"), transient=reply.body.get("transient") is True
        )
    if reply.request_type != ZMQRequestType.PAYLOAD_BOOTSTRAP_RESPONSE:
        raise TransferError("unexpected payload bootstrap response")
    result = reply.body.get("blob")
    if not isinstance(result, bytes) or not 0 < len(result) <= MAX_BOOTSTRAP_BYTES:
        raise TransferError("invalid bootstrap response metadata")
    return result


class PayloadBootstrapServer:
    """Deduplicate metadata work submitted to the backend's owning I/O thread.

    submit(blob) must enqueue work and return a concurrent Future immediately;
    it must not call native code on the management worker. This object owns no
    agent or executor. Its shutdown must precede destruction of either.
    """

    def __init__(self, submit: Callable[[bytes], Future], *, timeout=10, max_sessions=128):
        if timeout <= 0 or max_sessions <= 0:
            raise ValueError("bootstrap limits must be positive")
        self._submit = submit
        self._timeout = timeout
        self._max_sessions = max_sessions
        self._lock = Lock()
        self._closed = False
        self._sessions: dict[tuple[str, str], tuple[bytes, Future]] = {}

    def exchange(self, body):
        """Share one handshake result across retries with the same identity and metadata."""
        _validate(body)
        key = (body["generation"], body["handshake_id"])
        blob = body["blob"]
        with self._lock:
            if self._closed:
                raise ValueError("payload bootstrap is shutting down")
            previous = self._sessions.get(key)
            if previous is not None:
                original, future = previous
                if original != blob:
                    raise ValueError("bootstrap id reused with different metadata")
            else:
                # Do not evict live sessions or reimport metadata on a lost reply.
                if len(self._sessions) >= self._max_sessions:
                    raise ValueError("payload bootstrap session budget exhausted")
                future = self._submit(blob)
                self._sessions[key] = (blob, future)
        if previous is None:
            # A late failure must also free admission after the waiter timed out.
            future.add_done_callback(lambda done: self._forget_failure(key, done))
        result = future.result(timeout=self._timeout)
        if not isinstance(result, bytes) or not 0 < len(result) <= MAX_BOOTSTRAP_BYTES:
            raise ValueError("invalid bootstrap response metadata")
        return result

    def _forget_failure(self, key, future):
        if not future.cancelled() and future.exception() is None:
            result = future.result()
            if isinstance(result, bytes) and 0 < len(result) <= MAX_BOOTSTRAP_BYTES:
                return
        with self._lock:
            entry = self._sessions.get(key)
            if entry is not None and entry[1] is future:
                del self._sessions[key]

    def retire(self, response: bytes):
        """The reply contains a unique session ID, unlike the reusable client blob."""
        with self._lock:
            for key, (_, future) in self._sessions.items():
                if future.done() and not future.cancelled() and not future.exception() and future.result() == response:
                    del self._sessions[key]
                    break

    def shutdown(self):
        """Reject admission and drain accepted metadata operations before agent teardown."""
        with self._lock:
            self._closed = True
            futures = [future for _, future in self._sessions.values()]
        wait(futures)
