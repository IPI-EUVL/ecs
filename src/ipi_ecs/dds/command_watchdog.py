"""Receipt-time watchdog for an activity owner's protected command heartbeat.

This helper never commands hardware. Providers accept heartbeats from protected
request contexts, poll ``needs_stop()``, and acknowledge that request only after
their local output has stopped. Permission becoming true never enables output;
an ordinary explicit command must still do that.
"""
from __future__ import annotations

from dataclasses import dataclass
import math
import threading
import time
import uuid

import segment_bytes

from ipi_ecs.dds.resources import CLAIM_ACTIVE, RESOURCE_ACTIVITY, ResourceCommandContext, decode_segments


@dataclass(frozen=True)
class CommandHeartbeat:
    session_id: uuid.UUID
    sequence: int
    allowed: bool = True

    def __post_init__(self):
        if not isinstance(self.session_id, uuid.UUID):
            raise TypeError("Heartbeat session_id must be a UUID.")
        if type(self.sequence) is not int or not 0 <= self.sequence < 2 ** 64:
            raise ValueError("Heartbeat sequence must be an unsigned 64-bit integer.")
        if type(self.allowed) is not bool:
            raise TypeError("Heartbeat allowed must be a boolean.")

    def get_session_id(self): return self.session_id
    def get_sequence(self): return self.sequence
    def get_allowed(self): return self.allowed

    def encode(self):
        return segment_bytes.encode([b"\x01", self.session_id.bytes,
                                     self.sequence.to_bytes(8, "big"), bytes([self.allowed])])

    @classmethod
    def decode(cls, payload):
        if not isinstance(payload, bytes):
            raise TypeError("Heartbeat payload must be bytes.")
        fields = decode_segments(payload)
        if len(fields) != 4 or fields[0] != b"\x01":
            raise ValueError("Unsupported heartbeat version or field count.")
        _, session, sequence, allowed = fields
        if len(session) != 16 or len(sequence) != 8 or allowed not in (b"\x00", b"\x01"):
            raise ValueError("Malformed heartbeat fields.")
        return cls(uuid.UUID(bytes=session), int.from_bytes(sequence, "big"), allowed == b"\x01")


@dataclass(frozen=True)
class CommandBinding:
    """Installed owner identity; no finished command context is retained."""
    server_epoch: uuid.UUID
    provider_uuid: uuid.UUID
    provider_epoch: uuid.UUID
    requester_uuid: uuid.UUID
    connection_id: uuid.UUID
    claim_id: uuid.UUID
    resource_name: bytes
    session_id: uuid.UUID

    def get_server_epoch(self): return self.server_epoch
    def get_provider_uuid(self): return self.provider_uuid
    def get_provider_epoch(self): return self.provider_epoch
    def get_requester_uuid(self): return self.requester_uuid
    def get_connection_id(self): return self.connection_id
    def get_claim_id(self): return self.claim_id
    def get_resource_name(self): return self.resource_name
    def get_session_id(self): return self.session_id


class CommandWatchdog:
    def __init__(self, timeout_seconds=1.0, *, clock=time.monotonic, resource_name=b"control"):
        if isinstance(timeout_seconds, bool) or not math.isfinite(timeout_seconds) or timeout_seconds <= 0:
            raise ValueError("Watchdog timeout must be positive and finite.")
        if not isinstance(resource_name, bytes) or not resource_name:
            raise ValueError("Watchdog resource_name must be nonempty bytes.")
        self.__timeout = float(timeout_seconds)
        self.__clock = clock
        self.__resource_name = resource_name
        self.__lock = threading.RLock()
        self.__binding = None
        self.__sequence = None
        self.__received = None
        self.__allowed = False
        self.__stop_required = False
        self.__retired = set()

    def __now(self):
        now = self.__clock()
        if not math.isfinite(now):
            raise ValueError("Watchdog clock must return a finite monotonic time.")
        return now

    def __expire(self, now):
        if self.__binding is not None and self.__binding not in self.__retired:
            elapsed = now - self.__received
            if elapsed < 0 or elapsed >= self.__timeout:
                self.__retired.add(self.__binding)
                self.__allowed = False
                self.__stop_required = True

    def accept(self, context, payload):
        """Accept bytes under the SDK's active protected request context.

        Exactly one claim for this watchdog's resource must be present, and it
        must be an activity claim. Operator claims cannot refresh that owner's
        lease. Call ``invalidate`` from resource release/recovery callbacks.
        """
        heartbeat = CommandHeartbeat.decode(payload)
        if not callable(getattr(context, "check_active", None)) or not callable(getattr(context, "get_wire", None)):
            raise TypeError("Heartbeat requires an active protected command context.")
        wire = context.get_wire()
        if not isinstance(wire, ResourceCommandContext):
            raise TypeError("Heartbeat requires an SDK resource command context.")
        claims = [claim for claim in wire.get_claims() if claim.get_resource_name() == self.__resource_name]
        if len(claims) != 1 or claims[0].get_mode() != RESOURCE_ACTIVITY or claims[0].get_state() != CLAIM_ACTIVE:
            raise ValueError("Heartbeat requires exactly one active activity claim for its resource.")
        claim = claims[0]
        binding = CommandBinding(claim.get_server_epoch(), claim.get_provider_uuid(), claim.get_provider_epoch(),
                                 claim.get_requester_uuid(), claim.get_connection_id(), claim.get_uuid(),
                                 claim.get_resource_name(), heartbeat.session_id)
        with self.__lock:
            context.check_active()
            now = self.__now()
            self.__expire(now)
            if binding in self.__retired:
                raise ValueError("Heartbeat session expired or was invalidated; use a fresh session or claim.")
            previous = self.__binding
            if binding == previous and heartbeat.sequence <= self.__sequence:
                raise ValueError("Heartbeat sequence must increase; duplicate or stale heartbeat rejected.")
            if previous is not None and binding != previous:
                # Installing a replacement explicitly retires the old session,
                # so an earlier delayed packet cannot switch ownership back.
                self.__retired.add(previous)
            if not heartbeat.allowed and (binding != previous or self.__allowed):
                self.__stop_required = True
            self.__binding = binding
            self.__sequence = heartbeat.sequence
            self.__received = now
            self.__allowed = heartbeat.allowed
            return binding

    def is_permitted(self):
        with self.__lock:
            self.__expire(self.__now())
            return (self.__binding is not None and self.__binding not in self.__retired
                    and self.__allowed and not self.__stop_required)

    def needs_stop(self):
        with self.__lock:
            self.__expire(self.__now())
            return self.__stop_required

    def acknowledge_stop(self):
        """Clear a pending OFF request after the provider has disabled output.

        This does not revive an expired session, renew a heartbeat, or enable
        hardware. A newer allowed heartbeat may permit a later explicit ON.
        """
        with self.__lock:
            self.__expire(self.__now())
            requested = self.__stop_required
            self.__stop_required = False
            return requested

    def invalidate(self, claim_id=None):
        """Retire matching ownership on release, recovery, or connection loss."""
        if claim_id is not None and not isinstance(claim_id, uuid.UUID):
            raise TypeError("Watchdog claim_id must be a UUID or None.")
        with self.__lock:
            if self.__binding is None or (claim_id is not None and claim_id != self.__binding.claim_id):
                return False
            if self.__binding not in self.__retired:
                self.__retired.add(self.__binding)
                self.__allowed = False
                self.__stop_required = True
            return True

    def get_binding(self):
        with self.__lock:
            return self.__binding

    def get_last_sequence(self):
        with self.__lock:
            return self.__sequence

    def get_last_received_at(self):
        with self.__lock:
            return self.__received

    def get_remaining_seconds(self):
        with self.__lock:
            now = self.__now()
            self.__expire(now)
            if self.__binding is None or self.__binding in self.__retired:
                return 0.0
            return max(0.0, self.__timeout - (now - self.__received))
