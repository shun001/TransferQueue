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

"""Bounded framing for notification control messages."""

from dataclasses import dataclass, field
from struct import Struct

from transfer_queue.utils.serial_utils import calc_packed_size, decode, encode, pack_into, unpack_from

# Keep below the notification sizes verified on the supported NIXL deployment.
CHUNK_BYTES = 8192
MAX_CONTROL_BYTES = 16 * 1024 * 1024
_HEADER = Struct("!16sQBII")


def pack_message(value, limit):
    """Encode a message into a contiguous buffer within the given byte limit."""
    frames = encode(value)
    size = calc_packed_size(frames)
    if not 0 < size <= limit:
        raise ValueError(f"encoded message is {size} bytes, limit is {limit}")
    buffer = bytearray(size)
    pack_into(buffer, frames)
    return buffer


def unpack_message(buffer):
    """Decode the frames in a packed message buffer."""
    return decode(unpack_from(buffer))


def packet(session, message, kind, offset=0, size=0, payload=b""):
    """Build a NIXL notification from a fixed header and optional fragment."""
    return _HEADER.pack(session, message, kind, offset, size) + payload


def parse_packet(raw):
    """Validate the notification length and split the header fields from the payload."""
    if not _HEADER.size <= len(raw) <= _HEADER.size + CHUNK_BYTES:
        raise ValueError("invalid NIXL notification size")
    return (*_HEADER.unpack_from(raw), raw[_HEADER.size :])


@dataclass
class Assembly:
    """Collect control message fragments by offset, tolerating retries and out-of-order delivery."""

    size: int
    buffer: bytearray = field(init=False)
    offsets: set[int] = field(default_factory=set)
    received: int = 0

    def __post_init__(self):
        if not 0 < self.size <= MAX_CONTROL_BYTES:
            raise ValueError("invalid NIXL control message size")
        self.buffer = bytearray(self.size)

    def add(self, offset, payload):
        """Validate and store a fragment once, returning whether the message is complete."""
        if not 0 <= offset < self.size or offset % CHUNK_BYTES:
            raise ValueError("invalid NIXL fragment offset")
        if len(payload) != min(CHUNK_BYTES, self.size - offset):
            raise ValueError("invalid NIXL fragment length")
        if offset not in self.offsets:
            self.offsets.add(offset)
            self.buffer[offset : offset + len(payload)] = payload
            self.received += len(payload)
        return self.received == self.size
