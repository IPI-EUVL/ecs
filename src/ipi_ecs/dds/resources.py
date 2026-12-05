"""Versioned resource descriptors and immutable DDS control records.

Resource names and modes follow DDS's byte-name convention.  The wire format
uses segment_bytes; its framing is checked here because the legacy decoder is
deliberately permissive about truncated input.
"""

from dataclasses import dataclass, field
import uuid

import segment_bytes


RESOURCE_PROTOCOL_VERSION = 1
RESOURCE_EXCLUSIVE = b"exclusive"
RESOURCE_SHARED = b"shared"
RESOURCE_ACTIVITY = b"activity"
RESOURCE_OPERATOR = b"operator"
RESOURCE_RECOVERING = b"recovering"
RESOURCE_READY = b"ready"
RESOURCE_OFFLINE = b"offline"
RESOURCE_FAILED = b"failed"
CLAIM_ACQUIRING = b"acquiring"
CLAIM_ACTIVE = b"active"
CLAIM_RELEASING = b"releasing"
CLAIM_CLEANUP_FAILED = b"cleanup_failed"
CLAIM_RELEASED = b"released"
RESOURCE_OPERATION_KINDS = (b"kv_read", b"kv_write", b"event")
_CLAIM_STATES = (CLAIM_ACQUIRING, CLAIM_ACTIVE, CLAIM_RELEASING,
                 CLAIM_CLEANUP_FAILED, CLAIM_RELEASED)
_RESOURCE_STATES = (RESOURCE_RECOVERING, RESOURCE_READY, RESOURCE_OFFLINE, RESOURCE_FAILED)
_VERSION = RESOURCE_PROTOCOL_VERSION.to_bytes(1, "big")


class ResourceError(ValueError):
    """An operation rejected by the resource authority."""

    def __init__(self, code: bytes, reason: bytes | str):
        self.code = code
        self.reason = reason.encode("utf-8") if isinstance(reason, str) else reason
        super().__init__(self.reason.decode("utf-8", errors="replace"))

    def get_code(self):
        return self.code

    def get_reason(self):
        return self.reason


E_RESOURCE_NOT_FOUND = b"resource_not_found"
E_RESOURCE_NOT_READY = b"resource_not_ready"
E_RESOURCE_CONFLICT = b"resource_conflict"
E_RESOURCE_INVALID = b"resource_invalid"
E_RESOURCE_STALE = b"resource_stale"
E_RESOURCE_NOT_OWNER = b"resource_not_owner"
E_RESOURCE_REQUEST_CONFLICT = b"resource_request_conflict"
E_RESOURCE_CLAIM_REQUIRED = b"resource_claim_required"


def _name(value, label="name"):
    if not isinstance(value, bytes) or not 1 <= len(value) <= 256:
        raise ValueError(f"Resource {label} must be 1-256 bytes.")
    text = value.decode("utf-8")
    if text != text.strip() or any(ord(c) < 32 for c in text):
        raise ValueError(f"Resource {label} must be trimmed UTF-8 text without control characters.")
    return value


def _id(value, label="ID"):
    if not isinstance(value, uuid.UUID):
        raise ValueError(f"Resource {label} must be a UUID.")
    return value


def _bytes(value, label="value", maximum=16384):
    if not isinstance(value, bytes) or len(value) > maximum:
        raise ValueError(f"Resource {label} must contain at most {maximum} bytes.")
    return value


def _mode(value):
    if not isinstance(value, bytes) or value not in (
            RESOURCE_SHARED, RESOURCE_EXCLUSIVE, RESOURCE_ACTIVITY, RESOURCE_OPERATOR):
        raise ValueError("Unsupported resource mode.")
    return value


def _owner_name(value):
    if not isinstance(value, str) or len(value.encode("utf-8")) > 512 or value != value.strip():
        raise ValueError("Resource owner name must be trimmed text of at most 512 UTF-8 bytes.")
    return value


def decode_segments(payload: bytes, count: int | None = None):
    """Decode a fully framed segment list; reject short headers and bodies."""
    if not isinstance(payload, bytes) or len(payload) > 65535:
        raise ValueError("Resource record must contain at most 65535 bytes.")
    index = 0
    while index < len(payload):
        if len(payload) - index < 2:
            raise ValueError("Truncated resource segment header.")
        size = int.from_bytes(payload[index:index + 2], "big")
        index += 2 + size
        if index > len(payload):
            raise ValueError("Truncated resource segment body.")
    parts = segment_bytes.decode(payload)
    if count is not None and len(parts) != count:
        raise ValueError("Unexpected resource record field count.")
    return parts


def _record(payload, count):
    parts = decode_segments(payload, count + 1)
    if parts[0] != _VERSION:
        raise ValueError("Unsupported resource record version.")
    return parts[1:]


def _encode(parts):
    payload = segment_bytes.encode([_VERSION, *parts])
    if len(payload) > 65535:
        raise ValueError("Resource record exceeds the wire size limit.")
    return payload


@dataclass(frozen=True)
class ExclusiveResourcePolicy:
    def get_name(self):
        return b"exclusive"

    def get_modes(self):
        return (RESOURCE_EXCLUSIVE,)

    def encode(self):
        return self.get_name()

    def compatible(self, requested_mode, requested_binding, held_mode, held_binding):
        return False

    def compatible_while_releasing(self, requested_mode, requested_binding, held_mode, held_binding):
        return False


@dataclass(frozen=True)
class SharedExclusiveResourcePolicy:
    def get_name(self):
        return b"shared_exclusive"

    def get_modes(self):
        return (RESOURCE_SHARED, RESOURCE_EXCLUSIVE)

    def encode(self):
        return self.get_name()

    def compatible(self, requested_mode, requested_binding, held_mode, held_binding):
        return (requested_mode == held_mode == RESOURCE_SHARED
                and requested_binding == held_binding)

    def compatible_while_releasing(self, requested_mode, requested_binding, held_mode, held_binding):
        return False


@dataclass(frozen=True)
class ActivityResourcePolicy:
    """One managed activity alongside any number of operator claims.

    Bindings describe individual sessions rather than shared configuration.
    Compatible callers may join during another claim's cleanup, but a retiring
    activity retains its reservation until the provider confirms cleanup.
    """

    def get_name(self):
        return b"activity"

    def get_modes(self):
        return (RESOURCE_ACTIVITY, RESOURCE_OPERATOR)

    def encode(self):
        return self.get_name()

    def compatible(self, requested_mode, requested_binding, held_mode, held_binding):
        return (requested_mode in self.get_modes() and held_mode in self.get_modes()
                and not requested_mode == held_mode == RESOURCE_ACTIVITY)

    def compatible_while_releasing(self, requested_mode, requested_binding, held_mode, held_binding):
        return self.compatible(requested_mode, requested_binding, held_mode, held_binding)


def decode_policy(payload):
    if payload == b"exclusive":
        return ExclusiveResourcePolicy()
    if payload == b"shared_exclusive":
        return SharedExclusiveResourcePolicy()
    if payload == b"activity":
        return ActivityResourcePolicy()
    raise ValueError("Unsupported resource policy.")


@dataclass(frozen=True)
class ResourceDescriptor:
    name: bytes
    policy: ExclusiveResourcePolicy | SharedExclusiveResourcePolicy | ActivityResourcePolicy = field(default_factory=ExclusiveResourcePolicy)

    def __post_init__(self):
        _name(self.name)
        if type(self.policy) not in (ExclusiveResourcePolicy, SharedExclusiveResourcePolicy, ActivityResourcePolicy):
            raise ValueError("Unsupported resource policy.")

    def get_name(self):
        return self.name

    def get_policy(self):
        return self.policy

    def encode(self):
        return _encode([self.name, self.policy.encode()])

    @classmethod
    def decode(cls, payload):
        name, policy = _record(payload, 2)
        return cls(name, decode_policy(policy))

    def to_dict(self):
        return {"name": self.name.decode(), "policy": self.policy.get_name().decode()}

    @classmethod
    def from_dict(cls, value):
        return cls(value["name"].encode(), decode_policy(value["policy"].encode()))


@dataclass(frozen=True)
class ResourceRequirement:
    name: bytes
    modes: tuple[bytes, ...] = (RESOURCE_EXCLUSIVE,)

    def __post_init__(self):
        _name(self.name)
        object.__setattr__(self, "modes", tuple(self.modes))
        for mode in self.modes:
            _mode(mode)
        if not self.modes or len(set(self.modes)) != len(self.modes):
            raise ValueError("A resource requirement needs distinct supported modes.")

    def get_name(self):
        return self.name

    def get_modes(self):
        return self.modes

    def encode(self):
        return _encode([self.name, segment_bytes.encode(list(self.modes))])

    @classmethod
    def decode(cls, payload):
        name, modes = _record(payload, 2)
        return cls(name, tuple(decode_segments(modes)))

    def to_dict(self):
        return {"name": self.name.decode(), "modes": [mode.decode() for mode in self.modes]}

    @classmethod
    def from_dict(cls, value):
        return cls(value["name"].encode(), tuple(mode.encode() for mode in value["modes"]))


@dataclass(frozen=True)
class ResourceClaimInfo:
    claim_id: uuid.UUID
    request_id: uuid.UUID
    server_epoch: uuid.UUID
    provider_uuid: uuid.UUID
    resource_name: bytes
    provider_epoch: uuid.UUID
    requester_uuid: uuid.UUID
    connection_id: uuid.UUID
    owner_name: str = ""
    mode: bytes = RESOURCE_EXCLUSIVE
    state: bytes = CLAIM_ACQUIRING
    reason: bytes = b""
    binding: bytes = b""

    def __post_init__(self):
        for key in ("claim_id", "request_id", "server_epoch", "provider_uuid", "provider_epoch", "requester_uuid", "connection_id"):
            _id(getattr(self, key), key)
        _name(self.resource_name)
        _owner_name(self.owner_name)
        _mode(self.mode)
        if self.state not in _CLAIM_STATES:
            raise ValueError("Unsupported resource claim state.")
        _bytes(self.reason, "reason")
        _bytes(self.binding, "binding")

    def get_uuid(self): return self.claim_id
    def get_claim_id(self): return self.claim_id
    def get_request_id(self): return self.request_id
    def get_server_epoch(self): return self.server_epoch
    def get_provider_uuid(self): return self.provider_uuid
    def get_name(self): return self.resource_name
    def get_resource_name(self): return self.resource_name
    def get_resource(self): return (self.provider_uuid, self.resource_name)
    def get_provider_epoch(self): return self.provider_epoch
    def get_requester(self): return self.requester_uuid
    def get_requester_uuid(self): return self.requester_uuid
    def get_connection_id(self): return self.connection_id
    def get_owner_name(self): return self.owner_name
    def get_mode(self): return self.mode
    def get_state(self): return self.state
    def get_reason(self): return self.reason
    def get_binding(self): return self.binding

    def encode(self):
        return _encode([self.claim_id.bytes, self.request_id.bytes, self.server_epoch.bytes,
                        self.provider_uuid.bytes, self.resource_name, self.provider_epoch.bytes,
                        self.requester_uuid.bytes, self.connection_id.bytes, self.owner_name.encode(),
                        self.mode, self.state, self.reason, self.binding])

    @classmethod
    def decode(cls, payload):
        parts = _record(payload, 13)
        for index in (0, 1, 2, 3, 5, 6, 7):
            parts[index] = uuid.UUID(bytes=parts[index])
        parts[8] = parts[8].decode("utf-8")
        return cls(*parts)

    def to_dict(self):
        return {"claim_id": str(self.claim_id), "request_id": str(self.request_id),
                "server_epoch": str(self.server_epoch), "provider_uuid": str(self.provider_uuid),
                "resource_name": self.resource_name.decode(), "provider_epoch": str(self.provider_epoch),
                "requester_uuid": str(self.requester_uuid), "connection_id": str(self.connection_id),
                "owner_name": self.owner_name, "mode": self.mode.decode(), "state": self.state.decode(),
                "reason": self.reason.hex(), "binding": self.binding.hex()}

    @classmethod
    def from_dict(cls, value):
        data = dict(value)
        for key in ("claim_id", "request_id", "server_epoch", "provider_uuid", "provider_epoch", "requester_uuid", "connection_id"):
            data[key] = uuid.UUID(data[key])
        for key in ("resource_name", "mode", "state"):
            data[key] = data[key].encode()
        for key in ("reason", "binding"):
            data[key] = bytes.fromhex(data[key])
        return cls(**data)


@dataclass(frozen=True)
class ResourceStatus:
    provider_uuid: uuid.UUID
    descriptor: ResourceDescriptor
    server_epoch: uuid.UUID
    provider_epoch: uuid.UUID
    state: bytes
    reason: bytes = b""
    claims: tuple[ResourceClaimInfo, ...] = ()
    revision: int = 0

    def __post_init__(self):
        for item in (self.provider_uuid, self.server_epoch, self.provider_epoch):
            _id(item)
        if not isinstance(self.descriptor, ResourceDescriptor) or self.state not in _RESOURCE_STATES:
            raise ValueError("Invalid resource status.")
        _bytes(self.reason, "reason")
        if type(self.revision) is not int or not 0 <= self.revision < 2 ** 64:
            raise ValueError("Resource revision must be an unsigned 64-bit integer.")
        object.__setattr__(self, "claims", tuple(self.claims))
        for claim in self.claims:
            if (not isinstance(claim, ResourceClaimInfo) or claim.provider_uuid != self.provider_uuid
                    or claim.resource_name != self.descriptor.name or claim.server_epoch != self.server_epoch):
                raise ValueError("Claim belongs to another resource.")
            if claim.mode not in self.descriptor.policy.get_modes():
                raise ValueError("Claim mode is not supported by its resource policy.")

    @property
    def resource_name(self): return self.descriptor.name
    def get_name(self): return self.descriptor.name
    def get_resource_name(self): return self.descriptor.name
    def get_provider_uuid(self): return self.provider_uuid
    def get_descriptor(self): return self.descriptor
    def get_server_epoch(self): return self.server_epoch
    def get_provider_epoch(self): return self.provider_epoch
    def get_state(self): return self.state
    def get_reason(self): return self.reason
    def get_claims(self): return self.claims
    def get_revision(self): return self.revision

    def encode(self):
        return _encode([self.provider_uuid.bytes, self.descriptor.encode(), self.server_epoch.bytes,
                        self.provider_epoch.bytes, self.state, self.reason,
                        segment_bytes.encode([claim.encode() for claim in self.claims]),
                        self.revision.to_bytes(8, "big")])

    @classmethod
    def decode(cls, payload):
        provider, descriptor, server_epoch, epoch, state, reason, claims, revision = _record(payload, 8)
        if len(revision) != 8:
            raise ValueError("Invalid resource status revision.")
        return cls(uuid.UUID(bytes=provider), ResourceDescriptor.decode(descriptor), uuid.UUID(bytes=server_epoch),
                   uuid.UUID(bytes=epoch), state, reason,
                   tuple(ResourceClaimInfo.decode(claim) for claim in decode_segments(claims)), int.from_bytes(revision, "big"))

    def to_dict(self):
        return {"provider_uuid": str(self.provider_uuid), "descriptor": self.descriptor.to_dict(),
                "server_epoch": str(self.server_epoch), "provider_epoch": str(self.provider_epoch),
                "state": self.state.decode(), "reason": self.reason.hex(),
                "claims": [claim.to_dict() for claim in self.claims], "revision": self.revision}

    @classmethod
    def from_dict(cls, value):
        return cls(uuid.UUID(value["provider_uuid"]), ResourceDescriptor.from_dict(value["descriptor"]),
                   uuid.UUID(value["server_epoch"]), uuid.UUID(value["provider_epoch"]), value["state"].encode(),
                   bytes.fromhex(value["reason"]), tuple(ResourceClaimInfo.from_dict(item) for item in value["claims"]),
                   value["revision"])


@dataclass(frozen=True)
class ResourceAction:
    kind: bytes
    provider_uuid: uuid.UUID
    provider_epoch: uuid.UUID
    resource_name: bytes
    claim: ResourceClaimInfo | None = None
    reason: bytes = b""
    operation_id: uuid.UUID = field(default_factory=uuid.uuid4)
    server_epoch: uuid.UUID | None = None

    def __post_init__(self):
        if self.kind not in (b"recover", b"acquire", b"release"):
            raise ValueError("Unsupported resource action.")
        for item in (self.provider_uuid, self.provider_epoch, self.operation_id): _id(item)
        _name(self.resource_name)
        _bytes(self.reason, "reason")
        if self.kind != b"recover" and self.claim is None:
            raise ValueError("Claim action needs a claim.")
        if self.claim is not None and (self.claim.provider_uuid != self.provider_uuid
                                      or self.claim.provider_epoch != self.provider_epoch
                                      or self.claim.resource_name != self.resource_name):
            raise ValueError("Action and claim resource identities differ.")
        if self.server_epoch is None and self.claim is not None:
            object.__setattr__(self, "server_epoch", self.claim.server_epoch)
        _id(self.server_epoch, "server epoch")
        if self.claim is not None and self.claim.server_epoch != self.server_epoch:
            raise ValueError("Action and claim authority epochs differ.")

    @property
    def claim_id(self): return None if self.claim is None else self.claim.claim_id
    def get_kind(self): return self.kind
    def get_provider_uuid(self): return self.provider_uuid
    def get_provider_epoch(self): return self.provider_epoch
    def get_server_epoch(self): return self.server_epoch
    def get_claim(self): return self.claim
    def get_claim_id(self): return self.claim_id
    def get_name(self): return self.resource_name
    def get_resource_name(self): return self.resource_name
    def get_reason(self): return self.reason
    def get_operation_id(self): return self.operation_id

    def encode(self):
        return _encode([self.kind, self.provider_uuid.bytes, self.provider_epoch.bytes, self.resource_name,
                        b"" if self.claim is None else self.claim.encode(), self.reason, self.operation_id.bytes,
                        self.server_epoch.bytes])

    @classmethod
    def decode(cls, payload):
        kind, provider, epoch, name, claim, reason, operation, server = _record(payload, 8)
        return cls(kind, uuid.UUID(bytes=provider), uuid.UUID(bytes=epoch), name,
                   None if not claim else ResourceClaimInfo.decode(claim), reason, uuid.UUID(bytes=operation), uuid.UUID(bytes=server))

    def to_dict(self):
        return {"kind": self.kind.decode(), "provider_uuid": str(self.provider_uuid),
                "provider_epoch": str(self.provider_epoch), "resource_name": self.resource_name.decode(),
                "claim": None if self.claim is None else self.claim.to_dict(), "reason": self.reason.hex(),
                "operation_id": str(self.operation_id), "server_epoch": str(self.server_epoch)}

    @classmethod
    def from_dict(cls, value):
        return cls(value["kind"].encode(), uuid.UUID(value["provider_uuid"]), uuid.UUID(value["provider_epoch"]),
                   value["resource_name"].encode(), None if value["claim"] is None else ResourceClaimInfo.from_dict(value["claim"]),
                   bytes.fromhex(value["reason"]), uuid.UUID(value["operation_id"]), uuid.UUID(value["server_epoch"]))


@dataclass(frozen=True)
class ResourceCommandContext:
    server_epoch: uuid.UUID
    provider_epoch: uuid.UUID
    operation_id: uuid.UUID
    requester_uuid: uuid.UUID
    claims: tuple[ResourceClaimInfo, ...]
    kind: bytes
    endpoint: bytes

    def __post_init__(self):
        for item in (self.server_epoch, self.provider_epoch, self.operation_id, self.requester_uuid): _id(item)
        if self.kind not in RESOURCE_OPERATION_KINDS:
            raise ValueError("Unsupported protected operation kind.")
        _name(self.endpoint, "endpoint")
        object.__setattr__(self, "claims", tuple(self.claims))
        if not self.claims or len({claim.claim_id for claim in self.claims}) != len(self.claims):
            raise ValueError("A protected command needs distinct claims.")
        for claim in self.claims:
            if (claim.server_epoch != self.server_epoch or claim.provider_epoch != self.provider_epoch
                    or claim.requester_uuid != self.requester_uuid or claim.state != CLAIM_ACTIVE):
                raise ValueError("Protected command claim context is inconsistent.")
        if len({claim.provider_uuid for claim in self.claims}) != 1:
            raise ValueError("Protected command claims must belong to one provider.")

    def get_server_epoch(self): return self.server_epoch
    def get_provider_epoch(self): return self.provider_epoch
    def get_operation_id(self): return self.operation_id
    def get_requester(self): return self.requester_uuid
    def get_requester_uuid(self): return self.requester_uuid
    def get_claims(self): return self.claims
    def get_claim_ids(self): return tuple(claim.claim_id for claim in self.claims)
    def get_kind(self): return self.kind
    def get_endpoint(self): return self.endpoint
    def get_provider_uuid(self): return self.claims[0].provider_uuid
    def get_operation_uuid(self): return self.operation_id

    def encode(self):
        return _encode([self.server_epoch.bytes, self.provider_epoch.bytes, self.operation_id.bytes,
                        self.requester_uuid.bytes, segment_bytes.encode([claim.encode() for claim in self.claims]),
                        self.kind, self.endpoint])

    @classmethod
    def decode(cls, payload):
        server, provider, operation, requester, claims, kind, endpoint = _record(payload, 7)
        return cls(uuid.UUID(bytes=server), uuid.UUID(bytes=provider), uuid.UUID(bytes=operation),
                   uuid.UUID(bytes=requester), tuple(ResourceClaimInfo.decode(item) for item in decode_segments(claims)), kind, endpoint)

    def to_dict(self):
        return {"server_epoch": str(self.server_epoch), "provider_epoch": str(self.provider_epoch),
                "operation_id": str(self.operation_id), "requester_uuid": str(self.requester_uuid),
                "claims": [claim.to_dict() for claim in self.claims], "kind": self.kind.decode(), "endpoint": self.endpoint.decode()}

    @classmethod
    def from_dict(cls, value):
        return cls(uuid.UUID(value["server_epoch"]), uuid.UUID(value["provider_epoch"]),
                   uuid.UUID(value["operation_id"]), uuid.UUID(value["requester_uuid"]),
                   tuple(ResourceClaimInfo.from_dict(item) for item in value["claims"]), value["kind"].encode(), value["endpoint"].encode())
