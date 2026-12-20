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

"""SimpleStorage payload transport contracts and backend implementations."""

from .base import (
    Operation,
    PayloadPeerInfo,
    PayloadReply,
    PayloadTransfer,
    RequestHeader,
    StorageHandler,
)
from .errors import (
    StorageRejected,
    TransferError,
    TransferTimeout,
)
from .zmq import ZmqPayloadTransfer

__all__ = [
    "Operation",
    "PayloadPeerInfo",
    "PayloadReply",
    "PayloadTransfer",
    "RequestHeader",
    "StorageHandler",
    "StorageRejected",
    "TransferError",
    "TransferTimeout",
    "ZmqPayloadTransfer",
]


def create_payload_transfer(config, *, owner_id, pool=None):
    """Create the configured transport, importing NIXL only when selected."""
    backend = config.get("payload_backend", "zmq")
    if backend == "zmq":
        return ZmqPayloadTransfer(owner_id=owner_id, pool=pool)
    if backend == "nixl":
        from transfer_queue.storage.payload_transfer.nixl import NixlPayloadTransfer

        return NixlPayloadTransfer(owner_id=owner_id, pool=pool)
    raise ValueError(f"unsupported SimpleStorage payload backend: {backend!r}")
