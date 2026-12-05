"""Single-authority resource ownership, independent of experiments and I/O.

The DDS adapter binds subsystem identities to connections. This registry binds
claims to those connection incarnations, serializes admission, and returns
actions for the adapter to deliver *after* leaving the registry lock.
"""

from dataclasses import dataclass, field, replace
from functools import wraps
import hashlib
import math
import threading
import time
import uuid

from ipi_ecs.dds.resources import (
    CLAIM_ACQUIRING, CLAIM_ACTIVE, CLAIM_CLEANUP_FAILED, CLAIM_RELEASED, CLAIM_RELEASING,
    E_RESOURCE_CLAIM_REQUIRED, E_RESOURCE_CONFLICT, E_RESOURCE_INVALID,
    E_RESOURCE_NOT_FOUND, E_RESOURCE_NOT_OWNER, E_RESOURCE_NOT_READY,
    E_RESOURCE_REQUEST_CONFLICT, E_RESOURCE_STALE,
    RESOURCE_FAILED, RESOURCE_OFFLINE, RESOURCE_OPERATION_KINDS, RESOURCE_READY,
    RESOURCE_RECOVERING,
    ResourceAction, ResourceClaimInfo, ResourceCommandContext, ResourceDescriptor,
    ResourceError, ResourceRequirement, ResourceStatus, _bytes, _id, _mode, _name, _owner_name,
)


_REASON_BUDGET = 1024


def _bounded_reason(reason):
    """Keep terminal snapshots representable even when providers return long diagnostics."""
    if not isinstance(reason, bytes):
        raise ValueError("Resource reason must be bytes.")
    if len(reason) <= _REASON_BUDGET:
        return reason
    suffix = b"... [truncated]"
    return reason[:_REASON_BUDGET - len(suffix)] + suffix


@dataclass(frozen=True)
class RegistryResult:
    value: object = None
    actions: tuple[ResourceAction, ...] = ()


@dataclass
class _Resource:
    descriptor: ResourceDescriptor
    state: bytes = RESOURCE_RECOVERING
    reason: bytes = b"Provider recovery has not been acknowledged."
    revision: int = 0
    recovery_id: uuid.UUID | None = None
    recovery_deadline: float | None = None


@dataclass
class _Provider:
    connection_id: uuid.UUID
    epoch: uuid.UUID = field(default_factory=uuid.uuid4)
    connected: bool = True
    resources: dict[bytes, _Resource] = field(default_factory=dict)
    requirements: dict[tuple[bytes, bytes], tuple[ResourceRequirement, ...]] = field(default_factory=dict)


def _serialized(fn):
    @wraps(fn)
    def wrapped(self, *args, **kwargs):
        with self._lock:
            return fn(self, *args, **kwargs)
    return wrapped


class ResourceRegistry:
    """In-memory authority. A restart requires a new epoch and provider recovery.

    Request outcomes and released-claim tombstones last for the authority epoch;
    silently evicting them would permit a retried request to execute twice.
    Expiration revokes authority and requests cleanup. It never frees equipment.
    """

    def __init__(self, server_epoch=None, clock=time.monotonic, *, lease_seconds=30.0,
                 operation_timeout=30.0):
        self.server_epoch = uuid.uuid4() if server_epoch is None else _id(server_epoch)
        if not callable(clock):
            raise ValueError("Resource clock must be callable.")
        for duration in (lease_seconds, operation_timeout):
            if not math.isfinite(duration) or duration <= 0:
                raise ValueError("Resource deadlines must be finite and positive.")
        self._clock = clock
        self.lease_seconds = float(lease_seconds)
        self.operation_timeout = float(operation_timeout)
        self._lock = threading.RLock()
        self._providers: dict[uuid.UUID, _Provider] = {}
        self._claims: dict[uuid.UUID, ResourceClaimInfo] = {}
        self._deadlines: dict[uuid.UUID, float] = {}
        self._requests: dict[tuple[uuid.UUID, uuid.UUID], tuple[tuple, object]] = {}

    def get_server_epoch(self):
        return self.server_epoch

    def _provider(self, provider_uuid):
        try:
            return self._providers[provider_uuid]
        except KeyError:
            raise ResourceError(E_RESOURCE_NOT_FOUND, "Resource provider is not registered.") from None

    def _resource(self, provider_uuid, name):
        provider = self._provider(provider_uuid)
        try:
            return provider, provider.resources[name]
        except KeyError:
            raise ResourceError(E_RESOURCE_NOT_FOUND, "Resource is not registered.") from None

    def _verify_provider(self, provider_uuid, connection_id, provider_epoch=None):
        provider = self._provider(provider_uuid)
        if (not provider.connected or provider.connection_id != connection_id
                or (provider_epoch is not None and provider.epoch != provider_epoch)):
            raise ResourceError(E_RESOURCE_STALE, "Resource provider incarnation is no longer current.")
        return provider

    def _claim(self, claim_id):
        try:
            return self._claims[claim_id]
        except KeyError:
            raise ResourceError(E_RESOURCE_NOT_FOUND, "Resource claim does not exist in this authority epoch.") from None

    def _owned_claim(self, requester_uuid, connection_id, claim_id):
        claim = self._claim(claim_id)
        if claim.requester_uuid != requester_uuid or claim.connection_id != connection_id:
            raise ResourceError(E_RESOURCE_NOT_OWNER, "Resource claim belongs to another requester or connection.")
        return claim

    def _claims_for(self, provider_uuid, name, *, include_released=False):
        return tuple(claim for claim in self._claims.values()
                     if claim.provider_uuid == provider_uuid and claim.resource_name == name
                     and (include_released or claim.state != CLAIM_RELEASED))

    def _snapshot(self, provider_uuid, name):
        provider, resource = self._resource(provider_uuid, name)
        return ResourceStatus(provider_uuid, resource.descriptor, self.server_epoch, provider.epoch,
                              resource.state, resource.reason, self._claims_for(provider_uuid, name), resource.revision)

    def _change_claim(self, claim, state, reason=b""):
        updated = replace(claim, state=state, reason=_bounded_reason(reason))
        self._claims[claim.claim_id] = updated
        self._providers[claim.provider_uuid].resources[claim.resource_name].revision += 1
        return updated

    def _action(self, kind, provider_uuid, name, claim=None, reason=b"", operation_id=None):
        return ResourceAction(kind, provider_uuid, self._providers[provider_uuid].epoch, name,
                              claim, reason, uuid.uuid4() if operation_id is None else operation_id,
                              self.server_epoch)

    def _recovery_action(self, provider_uuid, name, resource):
        resource.state = RESOURCE_RECOVERING
        resource.reason = b"Provider recovery has not been acknowledged."
        resource.revision += 1
        resource.recovery_id = uuid.uuid4()
        resource.recovery_deadline = self._clock() + self.operation_timeout
        return self._action(b"recover", provider_uuid, name, operation_id=resource.recovery_id)

    @staticmethod
    def _requirements(requirements, descriptors):
        normalized = {}
        for endpoint, value in requirements.items():
            if not isinstance(endpoint, tuple) or len(endpoint) != 2:
                raise ValueError("Protected endpoint identity must be (kind, name).")
            kind, name = endpoint
            if kind not in RESOURCE_OPERATION_KINDS:
                raise ValueError("Unsupported protected endpoint kind.")
            _name(name, "endpoint")
            values = (value,) if isinstance(value, ResourceRequirement) else tuple(value)
            if not values or any(not isinstance(item, ResourceRequirement) for item in values):
                raise ValueError("Protected endpoint needs typed resource requirements.")
            if len({item.name for item in values}) != len(values):
                raise ValueError("Protected endpoint needs distinct resource requirements.")
            for item in values:
                if not isinstance(item, ResourceRequirement) or item.name not in descriptors:
                    raise ValueError("Protected endpoint references an undeclared resource.")
                if any(mode not in descriptors[item.name].policy.get_modes() for mode in item.modes):
                    raise ValueError("Endpoint mode is not supported by its resource policy.")
            normalized[endpoint] = values
        return normalized

    @_serialized
    def register_provider(self, provider_uuid, connection_id, descriptors, requirements=None):
        _id(provider_uuid); _id(connection_id)
        descriptors = tuple(descriptors)
        if any(not isinstance(item, ResourceDescriptor) for item in descriptors):
            raise ValueError("Expected resource descriptors.")
        declared = {item.name: item for item in descriptors}
        if len(declared) != len(descriptors):
            raise ValueError("Duplicate resource declarations.")
        previous = self._providers.get(provider_uuid)
        if previous is not None and previous.connected and previous.connection_id != connection_id:
            raise ResourceError(E_RESOURCE_CONFLICT, "Resource provider is bound to another live connection.")
        if previous is not None:
            for name, resource in previous.resources.items():
                if declared.get(name) != resource.descriptor:
                    raise ResourceError(E_RESOURCE_INVALID, "Resource declarations cannot disappear or change policy within an authority epoch.")
        normalized = (dict(previous.requirements) if requirements is None and previous else
                      self._requirements(requirements or {}, declared))
        if previous is not None:
            for endpoint, required in previous.requirements.items():
                if normalized.get(endpoint) != required:
                    raise ResourceError(E_RESOURCE_INVALID, "Protected endpoint requirements cannot be removed or weakened.")
        rebound = previous is not None and not previous.connected
        if previous is None:
            provider = _Provider(connection_id)
            self._providers[provider_uuid] = provider
        else:
            provider = previous
            if rebound:
                provider.connection_id = connection_id
                provider.epoch = uuid.uuid4()
                provider.connected = True
        provider.requirements = normalized
        actions = []
        for name, descriptor in declared.items():
            if name not in provider.resources:
                provider.resources[name] = _Resource(descriptor)
                actions.append(self._recovery_action(provider_uuid, name, provider.resources[name]))
            elif rebound:
                actions.append(self._recovery_action(provider_uuid, name, provider.resources[name]))
        return RegistryResult(tuple(self._snapshot(provider_uuid, name) for name in declared), tuple(actions))

    @_serialized
    def recover(self, provider_uuid, connection_id, name):
        self._verify_provider(provider_uuid, connection_id)
        _, resource = self._resource(provider_uuid, name)
        if resource.state == RESOURCE_RECOVERING:
            raise ResourceError(E_RESOURCE_CONFLICT, "Resource recovery is already in progress.")
        if any(claim.state in (CLAIM_ACQUIRING, CLAIM_ACTIVE, CLAIM_RELEASING)
               for claim in self._claims_for(provider_uuid, name)):
            raise ResourceError(E_RESOURCE_CONFLICT, "Cannot recover a resource with active or draining claims.")
        action = self._recovery_action(provider_uuid, name, resource)
        return RegistryResult(self._snapshot(provider_uuid, name), (action,))

    @_serialized
    def set_unavailable(self, provider_uuid, connection_id, name, reason=b""):
        """Latch a provider-reported fault and revoke all affected claims."""
        self._verify_provider(provider_uuid, connection_id)
        _, resource = self._resource(provider_uuid, name)
        reason = _bounded_reason(reason)
        resource.state = RESOURCE_FAILED
        resource.reason = reason or b"Provider marked the resource unavailable."
        resource.recovery_id = None
        resource.recovery_deadline = None
        resource.revision += 1
        actions = []
        for claim in self._claims_for(provider_uuid, name):
            actions.extend(self._begin_release(claim, resource.reason).actions)
        return RegistryResult(self._snapshot(provider_uuid, name), tuple(actions))

    @_serialized
    def ack_recovery(self, provider_uuid, connection_id, name, provider_epoch,
                     ok=True, reason=b"", *, operation_id=None):
        self._verify_provider(provider_uuid, connection_id, provider_epoch)
        _, resource = self._resource(provider_uuid, name)
        reason = _bounded_reason(reason)
        if resource.state != RESOURCE_RECOVERING or resource.recovery_id is None:
            raise ResourceError(E_RESOURCE_STALE, "Resource is not awaiting recovery.")
        if operation_id != resource.recovery_id:
            raise ResourceError(E_RESOURCE_STALE, "Recovery acknowledgment does not match the pending recovery.")
        if self._clock() >= resource.recovery_deadline:
            resource.state = RESOURCE_FAILED
            resource.reason = b"Provider recovery acknowledgment timed out."
            resource.recovery_deadline = None
            resource.recovery_id = None
            resource.revision += 1
            raise ResourceError(E_RESOURCE_STALE, "Recovery acknowledgment arrived after its deadline.")
        if type(ok) is not bool:
            raise ValueError("Resource acknowledgment outcome must be boolean.")
        resource.state = RESOURCE_READY if ok else RESOURCE_FAILED
        resource.reason = reason
        resource.recovery_deadline = None
        resource.recovery_id = None
        resource.revision += 1
        if ok:
            for claim in self._claims_for(provider_uuid, name):
                if claim.state != CLAIM_CLEANUP_FAILED:
                    raise ResourceError(E_RESOURCE_CONFLICT, "Resource still has active work during recovery.")
                self._change_claim(claim, CLAIM_RELEASED, b"Provider recovery confirmed cleanup.")
                self._deadlines.pop(claim.claim_id, None)
        return RegistryResult(self._snapshot(provider_uuid, name))

    def _request(self, connection_id, request_id, fingerprint):
        key = (_id(connection_id), _id(request_id))
        old = self._requests.get(key)
        if old is None:
            return key, None
        previous, outcome = old
        if previous != fingerprint:
            raise ResourceError(E_RESOURCE_REQUEST_CONFLICT, "Logical resource request ID was reused with different arguments.")
        if isinstance(outcome, ResourceError):
            raise ResourceError(outcome.code, outcome.reason)
        return key, RegistryResult(self._claim(outcome))

    @_serialized
    def reserve(self, requester_uuid, connection_id, provider_uuid, name, mode, request_id,
                owner_name="", binding=b""):
        _id(requester_uuid); _id(provider_uuid); _name(name); _mode(mode)
        _owner_name(owner_name); _bytes(binding, "binding")
        fingerprint = (b"reserve", requester_uuid, provider_uuid, name, mode, owner_name, binding)
        key, replay = self._request(connection_id, request_id, fingerprint)
        if replay is not None:
            return replay
        try:
            provider, resource = self._resource(provider_uuid, name)
            if not provider.connected or resource.state != RESOURCE_READY:
                raise ResourceError(E_RESOURCE_NOT_READY, "Resource provider has not confirmed readiness.")
            if mode not in resource.descriptor.policy.get_modes():
                raise ResourceError(E_RESOURCE_INVALID, "Resource does not support the requested mode.")
            for held in self._claims_for(provider_uuid, name):
                policy = resource.descriptor.policy
                compatible = (policy.compatible_while_releasing if held.state == CLAIM_RELEASING
                              else policy.compatible)
                if (held.state == CLAIM_CLEANUP_FAILED
                        or not compatible(mode, binding, held.mode, held.binding)):
                    raise ResourceError(E_RESOURCE_CONFLICT, "Resource is claimed or cleanup is still pending.")
            claim = ResourceClaimInfo(uuid.uuid4(), request_id, self.server_epoch, provider_uuid, name,
                                      provider.epoch, requester_uuid, connection_id, owner_name, mode,
                                      CLAIM_ACQUIRING, b"", binding)
            # Admission must not create a status that cannot be represented on the wire.
            # A later release/fault may attach a diagnostic to every holder.
            # Reserve that space now; state transitions must always remain
            # publishable, especially before revocation is dispatched.
            reason_budget = b"x" * _REASON_BUDGET
            candidate = replace(
                self._snapshot(provider_uuid, name), reason=reason_budget,
                claims=tuple(replace(item, reason=reason_budget)
                             for item in (*self._claims_for(provider_uuid, name), claim)),
            )
            try:
                candidate.encode()
            except (ValueError, OverflowError) as exc:
                raise ResourceError(E_RESOURCE_INVALID, "Resource claim status exceeds the protocol size limit.") from exc
            self._claims[claim.claim_id] = claim
            self._deadlines[claim.claim_id] = self._clock() + self.operation_timeout
            self._requests[key] = (fingerprint, claim.claim_id)
            resource.revision += 1
            return RegistryResult(claim, (self._action(b"acquire", provider_uuid, name, claim),))
        except ResourceError as exc:
            self._requests[key] = (fingerprint, exc)
            raise

    @_serialized
    def ack_acquire(self, provider_uuid, connection_id, name, provider_epoch, claim_id,
                    ok=True, reason=b""):
        self._verify_provider(provider_uuid, connection_id, provider_epoch)
        claim = self._claim(claim_id)
        if claim.get_resource() != (provider_uuid, name) or claim.provider_epoch != provider_epoch:
            raise ResourceError(E_RESOURCE_STALE, "Claim admission acknowledgment has a stale resource identity.")
        reason = _bounded_reason(reason)
        if claim.state != CLAIM_ACQUIRING:
            return RegistryResult(claim)  # A late admission can never reactivate a revoked claim.
        if self._clock() >= self._deadlines[claim_id]:
            return self._begin_release(claim, b"Claim admission acknowledgment arrived after its deadline.")
        if type(ok) is not bool:
            raise ValueError("Resource acknowledgment outcome must be boolean.")
        if ok:
            claim = self._change_claim(claim, CLAIM_ACTIVE, reason)
            self._deadlines[claim_id] = self._clock() + self.lease_seconds
            return RegistryResult(claim)
        return self._begin_release(claim, reason or b"Provider rejected claim admission.")

    def _begin_release(self, claim, reason):
        reason = _bounded_reason(reason)
        if claim.state in (CLAIM_RELEASED, CLAIM_RELEASING, CLAIM_CLEANUP_FAILED):
            return RegistryResult(claim)
        provider = self._providers[claim.provider_uuid]
        if not provider.connected or provider.epoch != claim.provider_epoch:
            claim = self._change_claim(claim, CLAIM_CLEANUP_FAILED, reason)
            self._deadlines.pop(claim.claim_id, None)
            return RegistryResult(claim)
        claim = self._change_claim(claim, CLAIM_RELEASING, reason)
        self._deadlines[claim.claim_id] = self._clock() + self.operation_timeout
        return RegistryResult(claim, (self._action(b"release", claim.provider_uuid, claim.resource_name, claim, reason),))

    @_serialized
    def release(self, requester_uuid, connection_id, claim_id, request_id, reason=b""):
        _id(requester_uuid); _id(claim_id)
        bounded_reason = _bounded_reason(reason)
        fingerprint = (b"release", requester_uuid, claim_id, hashlib.sha256(reason).digest())
        key, replay = self._request(connection_id, request_id, fingerprint)
        if replay is not None:
            return replay
        try:
            claim = self._owned_claim(requester_uuid, connection_id, claim_id)
            result = self._begin_release(claim, bounded_reason or b"Owner released the resource.")
            self._requests[key] = (fingerprint, claim_id)
            return result
        except ResourceError as exc:
            self._requests[key] = (fingerprint, exc)
            raise

    @_serialized
    def ack_release(self, provider_uuid, connection_id, name, provider_epoch, claim_id,
                    ok=True, reason=b""):
        self._verify_provider(provider_uuid, connection_id, provider_epoch)
        claim = self._claim(claim_id)
        if claim.get_resource() != (provider_uuid, name) or claim.provider_epoch != provider_epoch:
            raise ResourceError(E_RESOURCE_STALE, "Claim release acknowledgment has a stale resource identity.")
        reason = _bounded_reason(reason)
        if claim.state == CLAIM_RELEASED:
            return RegistryResult(claim)
        if claim.state != CLAIM_RELEASING:
            raise ResourceError(E_RESOURCE_STALE, "Claim is not awaiting cleanup.")
        if self._clock() >= self._deadlines[claim_id]:
            self._change_claim(claim, CLAIM_CLEANUP_FAILED, b"Claim cleanup acknowledgment timed out.")
            self._deadlines.pop(claim_id, None)
            raise ResourceError(E_RESOURCE_STALE, "Cleanup acknowledgment arrived after its deadline.")
        if type(ok) is not bool:
            raise ValueError("Resource acknowledgment outcome must be boolean.")
        claim = self._change_claim(claim, CLAIM_RELEASED if ok else CLAIM_CLEANUP_FAILED,
                                   reason or (b"Cleanup confirmed." if ok else b"Provider cleanup failed."))
        self._deadlines.pop(claim_id, None)
        return RegistryResult(claim)

    @_serialized
    def renew(self, requester_uuid, connection_id, claim_id):
        claim = self._owned_claim(requester_uuid, connection_id, claim_id)
        if claim.state != CLAIM_ACTIVE or self._clock() >= self._deadlines.get(claim_id, 0):
            raise ResourceError(E_RESOURCE_STALE, "Claim is not active or its renewal deadline has passed.")
        self._verify_provider(claim.provider_uuid, self._providers[claim.provider_uuid].connection_id, claim.provider_epoch)
        self._deadlines[claim_id] = self._clock() + self.lease_seconds
        return RegistryResult(claim)

    @_serialized
    def authorize(self, requester_uuid, connection_id, provider_uuid, kind, endpoint,
                  claim_ids, server_epoch, operation_id=None):
        if server_epoch != self.server_epoch:
            raise ResourceError(E_RESOURCE_STALE, "Protected command belongs to another authority epoch.")
        if kind not in RESOURCE_OPERATION_KINDS:
            raise ResourceError(E_RESOURCE_INVALID, "Unknown protected endpoint kind.")
        provider = self._provider(provider_uuid)
        if not provider.connected:
            raise ResourceError(E_RESOURCE_NOT_READY, "Resource provider is offline.")
        requirements = provider.requirements.get((kind, endpoint), ())
        if not requirements:
            raise ResourceError(E_RESOURCE_INVALID, "Endpoint has no resource protection declaration.")
        ids = tuple(claim_ids)
        if not ids or len(set(ids)) != len(ids):
            raise ResourceError(E_RESOURCE_CLAIM_REQUIRED, "Protected command requires distinct claims.")
        claims = tuple(self._owned_claim(requester_uuid, connection_id, claim_id) for claim_id in ids)
        now = self._clock()
        for claim in claims:
            if (claim.state != CLAIM_ACTIVE or claim.provider_uuid != provider_uuid
                    or claim.provider_epoch != provider.epoch
                    or now >= self._deadlines.get(claim.claim_id, 0)
                    or provider.resources[claim.resource_name].state != RESOURCE_READY):
                raise ResourceError(E_RESOURCE_STALE, "Protected command claim is no longer active.")
        if any(not any(claim.resource_name == requirement.name and claim.mode in requirement.modes
                       for claim in claims) for requirement in requirements):
            raise ResourceError(E_RESOURCE_CLAIM_REQUIRED, "Claims do not satisfy the endpoint requirements.")
        if any(claim.resource_name not in {requirement.name for requirement in requirements} for claim in claims):
            raise ResourceError(E_RESOURCE_INVALID, "Command carries unrelated resource claims.")
        return ResourceCommandContext(self.server_epoch, provider.epoch,
                                      uuid.uuid4() if operation_id is None else operation_id,
                                      requester_uuid, claims, kind, endpoint)

    @_serialized
    def disconnect(self, connection_id):
        _id(connection_id)
        actions = []
        for provider_uuid, provider in self._providers.items():
            if provider.connected and provider.connection_id == connection_id:
                provider.connected = False
                for resource in provider.resources.values():
                    resource.state = RESOURCE_OFFLINE
                    resource.reason = b"Provider connection was lost; recovery is required."
                    resource.recovery_id = None
                    resource.recovery_deadline = None
                    resource.revision += 1
                for claim in tuple(self._claims.values()):
                    if claim.provider_uuid == provider_uuid and claim.state != CLAIM_RELEASED:
                        self._change_claim(claim, CLAIM_CLEANUP_FAILED, b"Provider disconnected before cleanup was confirmed.")
                        self._deadlines.pop(claim.claim_id, None)
        for claim in tuple(self._claims.values()):
            if claim.connection_id == connection_id and claim.state in (CLAIM_ACQUIRING, CLAIM_ACTIVE):
                actions.extend(self._begin_release(claim, b"Claim owner connection was lost.").actions)
        return RegistryResult(None, tuple(actions))

    @_serialized
    def tick(self):
        now = self._clock()
        actions = []
        for provider in self._providers.values():
            for resource in provider.resources.values():
                if resource.recovery_deadline is not None and now >= resource.recovery_deadline:
                    resource.state = RESOURCE_FAILED
                    resource.reason = b"Provider recovery acknowledgment timed out."
                    resource.recovery_deadline = None
                    resource.recovery_id = None
                    resource.revision += 1
        for claim_id, deadline in tuple(self._deadlines.items()):
            if now < deadline:
                continue
            claim = self._claims[claim_id]
            if claim.state in (CLAIM_ACQUIRING, CLAIM_ACTIVE):
                reason = b"Claim admission timed out." if claim.state == CLAIM_ACQUIRING else b"Claim renewal deadline expired."
                actions.extend(self._begin_release(claim, reason).actions)
            elif claim.state == CLAIM_RELEASING:
                self._change_claim(claim, CLAIM_CLEANUP_FAILED, b"Claim cleanup acknowledgment timed out.")
                self._deadlines.pop(claim_id, None)
        return RegistryResult(None, tuple(actions))

    @_serialized
    def get_status(self, provider_uuid, name):
        return self._snapshot(provider_uuid, name)

    @_serialized
    def list_status(self, provider_uuid=None):
        return tuple(self._snapshot(provider_id, name) for provider_id, provider in self._providers.items()
                     if provider_uuid is None or provider_uuid == provider_id for name in provider.resources)

    @_serialized
    def get_claim(self, claim_id):
        return self._claim(claim_id)

    @_serialized
    def get_descriptors(self, provider_uuid):
        return tuple(resource.descriptor for resource in self._provider(provider_uuid).resources.values())

    @_serialized
    def requirements_for(self, provider_uuid, kind, endpoint):
        provider = self._providers.get(provider_uuid)
        return () if provider is None else provider.requirements.get((kind, endpoint), ())

    def is_protected(self, provider_uuid, kind, endpoint):
        return bool(self.requirements_for(provider_uuid, kind, endpoint))

    acknowledge_recovery = ack_recovery
    acknowledge_acquire = ack_acquire
    acknowledge_release = ack_release
