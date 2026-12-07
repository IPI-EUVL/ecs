# ipi-ecs
**IPI Experiment Control System (ECS)** — a modular toolkit for building distributed control systems.

ipi-ecs provides a compact, DDS-like communications layer for discovery, key/value state, and event distribution, plus a **networked, journal-like logging system** designed for multi-process / multi-machine research setups.

Primarily built to support our in-house EUV source system, but the core pieces have been intentionally kept generic: `ipi-ecs` aims to be a solid foundation that can support a wide-variety of usage scenarios ranging from experiment control systems to electric vehicle firnware (yes, really!)**

<b><sub><sup> *\*\*Arduino compatible embedded client library is under development!*</sup></sub></b>

---

## What’s included

### Distributed coordination (DDS-like)
- **Subsystem registry** for dynamic discovery (with stable identities).
- **Key/Value data surface** for configuration, commands, and telemetry.
- **Push/subscribe updates** for “published” KV entries.
- **Event distribution** for request/response-style control actions.
- **Resources** for optional shared/exclusive ownership, protected commands, and provider-confirmed recovery.

### Journaled logging (built for debugging + replay)
- **Network log ingestion server** (`ipi-ecs logger`) that accepts structured records over TCP.
- **Global line numbers**: Every log entry gets a global incremental line number that will always be unique, allowing systems to store the line numbers for regions of interest to retrieve them later.
- **Append-only NDJSON segments** with rotation (size/time) so logs stay manageable.
- **SQLite index** for fast queries by line range, time, subsystem/UUID, type, severity, etc.
- **Event markers**: begin/end “events” that reference a range of log lines (great for experiments, shots, runs, faults, etc.).
- **CLI tooling**:
  - `log show/query/follow` for scripting + terminal use
  - `log browse` (prompt_toolkit) for a “less-like” interactive viewer
  - `log tui` (Textual) for a richer interactive viewer (filters, details, event-range gutter)
- **JSON payload**: Useful to record system state in a machine-readable format and replay it if desired, when combined with...
- **Replay** services for reproducing past system states and debugging.
- **Log type and origin filtering**: Filter out software-originated / state recording messages to get only the data operators want to see.

### Data recording / indexing
- **Records** to capture experiment-relevant data alongside logs.
- **Data library** to index and retrieve recorded data efficiently.
- **Tags** to annotate recorded data for easy indexing/filtering.
- **SQLite index** for fast querying of recorded data based on time, tags, origin, etc.
- **Data recording** services for capturing relevant streams/state.\*
Intended use case is to record high-rate instrument data that cannot neatly fit into the logging system (i.e. exposure UV intensity over time per pulse)

### Record concurrency and event journals
- **Registry safety:** resource declarations are protected by a per-record cross-process sidecar lock and are published by fsynced same-directory atomic replacement. Readers observe either the prior complete registry or the new complete registry.
- **Metadata safety:** tag, name, description, and distinct-resource registrations merge independently. A resource file still has one logical content writer; concurrent writes to the same resource name are not a supported synchronization mechanism.
- **Run-event journals:** new run records include a durable, fsynced `run_events.ndjson` resource. The experiment controller is the single writer; producers submit immutable, idempotent events over DDS. Journal stream checkpoints make missing or incomplete producer histories visible without interrupting an exposure.
- **Writer-host scope:** the current guarantee is for multiple processes on one dataset writer host. Multi-host writers and unknown network filesystem locking semantics require a future dataset-level writer-host lease and deployment conformance check.

### UI + operator tooling*
- **Terminal-oriented UI** (TUI) options for interactive operation.
- **Tk-based UI** components for GUI apps.

### Lifecycle and reflection
- **Lifecycle management** services for starting/stopping subsystems cleanly, and automatically restarting dead systems to improve availability.
- **Reflection / introspection** hooks to make it easier to build UIs and diagnostics.\*


\* Limited functionality at this moment. This project is still under active development!

---

## Design goals
- **Modularity:** subsystems stay small and composable.
- **Fault tolerance:** failures should be observable and survivable.
- **Observability by default:** structured logs + queryability.
- **Practical ergonomics:** optimized for real research equipment bring-up and long runs.

- **Minimal user interaction** needed to recover from faults.

---

## Installation
### From the Python Package Index
```bash
python -m pip install ipi-ecs
```

### From source as editable install (recommended for development)
```bash
git clone https://github.com/IPI-EUVL/ecs.git
cd ecs
python -m pip install -e.
```

Optional dev tooling:
```bash
python -m pip install -e ".[dev]"
```

Make sure your Python install scripts directory is in PATH to be able to use CLI tools!

---

## Core concepts

### Subsystems
A **subsystem** is a service/process that:
- registers a name + a UUID
- exposes a set of KV items (readable/writable/published)
- exposes a set of events it can handle (and/or consume)

### KV items
**Key-Value** items are the primary way of sharing data between subsystems.
- **read/write** for configuration and commands
- **read-only or write-only** handlers are supported.
- **Dynamic handlers** can handle arbitrary requests that a subsystem receives
- Can be **published** for streaming telemetry/state updates to **subscribers**
- Local and remote **KV providers** can hide the entire DDS stack and expose a regular variable that can be used in normal Python expressions  
- KVs are **typed**, and subsystems can specifically accept/reject values at runtime (i.e. can enforce the validity of a configuration write request.)

### Events
Events are routed control actions:
- Request/response semantics for “do a thing”
- Asynchronous, with state feedback
- Can be used as a query system as well:
    - i.e. Controller subsystem sends global event "can begin exposure"
    - If a subsystem objects, it can reject the event and provide a reason alongside as well if desired.

### Resources

A resource is an optional, named control boundary owned by a subsystem. A GUI,
service, or other subsystem can claim it and pass that claim explicitly to KV
operations and events. Resources do not depend on the experiment controller.
Existing endpoints stay unprotected until their provider declares a requirement.

The API follows the existing DDS conventions: byte names, descriptors, handles,
`on_data()` notifications, and `.then(...).catch(...)` completions. Wire records
use `segment_bytes`. The DDS server is the ownership authority; the provider
acknowledges admission, cleanup, and recovery before transitions complete.

#### Declare resources and protected endpoints

Here `provider` is the handle returned by `DDSClient.register_subsystem(...)`.
The default policy is exclusive. `SharedExclusiveResourcePolicy` also allows
multiple shared holders when their opaque `binding` bytes match exactly.

```python
from ipi_ecs.dds.resources import (
    ResourceRequirement,
    SharedExclusiveResourcePolicy,
)

control = provider.add_resource(b"instrument")
control.set_policy(SharedExclusiveResourcePolicy())

def recover(action, handle):
    # Reconcile the device and establish its known, reusable state.
    # Complete asynchronously if device I/O is needed.
    handle.ret()

def admit(requester, claim, handle):
    # Validate/apply the agreed configuration before accepting this holder.
    handle.ret()

def release(claim, reason, handle):
    # Clean up this holder's work; other shared holders may still exist.
    handle.ret()

control.on_recover(recover)
control.on_claim(admit)
control.on_release(release)

setting = provider.get_kv_property(b"setting")
setting.set_write_resources([ResourceRequirement(b"instrument")])

operate = provider.add_event_handler(b"operate")
operate.set_resources([
    ResourceRequirement(b"instrument", modes=(b"shared", b"exclusive")),
])

def on_operate(requester, value, handle):
    context = handle.get_context()
    context.begin()  # Recheck authority immediately before execution.
    handle.ret(value)

operate.on_called(on_operate)

# Declare all policies, requirements, and callbacks before this barrier.
provider.register_resources().then(on_ready).catch(on_failure)
```

`on_ready` and `on_failure` above are application callbacks. Failure callbacks
receive `state` and `reason` keyword arguments. The lifecycle callbacks in the
example immediately acknowledge a logical resource; device providers must replace
their bodies with actual admission, cleanup, and reconciliation. A missing
lifecycle callback also acknowledges immediately. Never acknowledge hardware
cleanup just because a stop request was queued.

`ResourceRequirement` defaults to exclusive authority. Every declared requirement
must be satisfied; an endpoint can require several resources from its provider.
Write protection does not prevent normal telemetry reads. For protected reads,
use `set_read_resources(...)` on a **non-published** KV handler/property and make
explicit reads with claims. Protected streaming subscriptions are not supported;
published read protection is rejected. The broker also blocks legacy reads,
writes, events, cache access, and subscriptions where they would bypass a declared
requirement. Provider-local property updates remain available for device state.

Policies and endpoint requirements are frozen after `register_resources()`. The
authority retains protected requirements across provider disconnects, so a
reconnecting provider cannot silently remove protection. The registration
completion waits for the initial recovery callbacks; check each resource's
status if any callback fails. Successfully recovered unrelated resources remain
usable.

#### Discover, claim, use, and release

Here `requester` is a registered subsystem handle and `provider_uuid` identifies
the provider. Resource discovery returns descriptors without acquiring authority.

```python
requester.get_resources(provider_uuid).then(show_descriptors).catch(on_failure)

def use_resource(resource):
    claim = resource.claim(
        mode=b"exclusive", purpose="Manual instrument test", binding=b"setup-v1",
    )

    def acquired(active_claim):
        def release_after_write(_result):
            active_claim.release().after().then(on_released).catch(on_failure)

        def release_after_failure(state, reason):
            on_failure(state=state, reason=reason)
            active_claim.release().after().then(on_released).catch(on_failure)

        requester.set_kv(
            provider_uuid, b"setting", b"requested value", claims=[active_claim],
        ).then(release_after_write).catch(release_after_failure)

    claim.after().then(acquired).catch(on_failure)

requester.get_resource(provider_uuid, b"instrument").then(use_resource).catch(on_failure)
```

Claim handles expose `get_uuid()`, `get_state()`, `get_info()`, `is_active()`,
`on_data()`, `refresh()`, `renew()`, `release()`, and `cancel()`. Acquisition and
release handles expose `.after()`; completions retain their terminal result so a
fast reply cannot be missed by a late subscriber. `get_uuid()` is `None` until
the authority returns the claim. `purpose` is an operator-visible label, not the
owner identity: the server binds ownership to the actual subsystem connection.

Protected calls pass `claims=[...]` explicitly:

- `requester.get_kv(..., claims=...)` and `set_kv(..., claims=...)` use callback completion.
- Remote KV handles support `try_get(claims=...)` and `try_set(value, claims=...)`.
- Event providers support `call(value, target=[...], claims=...)`. Multiple explicit
  targets receive only their own claims; results remain available per target with
  the usual `get_state()`, `get_result()`, `get_states()`, and timing accessors.
  A protected event's `.after()` fails if any target fails. Calls across targets
  are independent, not an atomic operation.

Use `get_resource_desc(provider_uuid, name)` for one descriptor, or
`add_remote_resource(provider_uuid, descriptor)` with an already discovered
descriptor. Local and remote resource handles expose `get_status()` for an
explicit query, `get_last_status()` for the latest observed snapshot, and
`on_data()` for change notifications. Status includes resource state, holders,
modes, purpose labels, and reasons. Updates are pushed only to clients that
negotiate the resource protocol; legacy clients keep their existing wire format.

#### Cancellation, loss of ownership, and recovery

Releasing a claim immediately stops its further command authority. The provider
receives cancellation for work using that claim, and release completes only when
the provider has acknowledged cleanup **and** accepted work has drained. Releasing
one shared holder leaves the other holders intact. Conflicting claims are rejected;
there is no implicit queue, upgrade, or force-takeover operation.

For queued event work, retain `handle.get_context()` and call `context.begin()`
in the worker, immediately before the first effect. For deferred KV writes, use
`on_set_request(requester, value, handle)` with the same contract. The existing
synchronous KV callbacks are checked automatically before invocation. Long-running
work should observe `context.on_cancelled()` or `context.is_cancelled()`, stop
cooperatively, and call `handle.ret(...)` or `handle.fail(reason)` only when it
has actually finished. Cancellation cannot interrupt a device driver or undo an
effect already performed. Avoid blocking DDS callbacks while waiting for work
that needs DDS to complete.

Lifecycle callbacks follow the same completion contract. Recovery waits for
earlier admission, release, and recovery callbacks for that resource to finish;
release cleanup follows any outstanding admission callback for that claim.
A timed-out callback is still outstanding until it returns. If it is stuck, the
resource remains unavailable; retrying recovery cannot authorize work over it.

Protected events expose `cancel(reason)` (also `abort()`), which sends cancellation
to the provider and waits for the original work to finish. A cancellation request
acknowledgment is not proof that execution stopped. A failed original operation
also fails this completion. Cancelling an acquisition that is still pending
releases it if admission subsequently succeeds. Protected `feedback(...)`
delivers progress text to the original requester and updates the native event
handle's per-target state and last-update time. It does not extend claim leases
or the authority's cancellation and lifecycle deadlines.

Active claims renew automatically. The current defaults are a 30-second authority
lease and lifecycle deadline, 5-second client maintenance, and a 20-second local
authority watchdog. Expiry, disconnection, and failed cleanup revoke command
authority; they do not prove equipment is reusable. Cleanup failure leaves the
resource unavailable until its provider reconciles it. A provider can call
`resource.set_unavailable(reason)` and then, once cleanup can be confirmed,
`resource.recover()`. Reconnection re-registers the manifest and runs recovery;
old claims remain invalid and callers must acquire new claims. A local watchdog
trip requires explicit `register_resources()` to quarantine and reconcile the
provider's resources before resuming.

Status snapshots omit released claims. A handle that previously observed failed
cleanup may need `refresh()` after successful recovery to see its final released
state; it remains unusable in the meantime. `get_last_status()` is an observation,
not an authorization check.

The implementation uses one in-memory authority per DDS server incarnation.
Server, connection, provider, claim, and operation identities fence stale work;
queued workers must still honor their command contexts. Completed request/claim
records remain for that authority epoch to reject replay. Restarting the authority
requires fresh recovery and claims. This is control coordination within the
existing trusted DDS deployment, not authentication or a hardware interlock.
There are no atomic claim bundles, delegated claims, capacity policies, or
protected streaming reads in this version. These can be added independently of
experiment types. Status diagnostics are bounded to 1 KiB per reason, with an
explicit truncation marker; admission reserves wire space for later cleanup and
fault states.

#### Activities and operator control

`ActivityResourcePolicy` supports `RESOURCE_ACTIVITY` (`b"activity"`) and
`RESOURCE_OPERATOR` (`b"operator"`). A resource admits one activity and any number
of operators. Operators may coexist with an activity, and activity claims from
the same requester still conflict with each other. These are policy modes, not
experiment types or special GUI identities. Declare accepted modes explicitly:

```python
from ipi_ecs.dds.resources import (
    ActivityResourcePolicy, ResourceRequirement,
    RESOURCE_ACTIVITY, RESOURCE_OPERATOR,
)

control = provider.add_resource(b"control", ActivityResourcePolicy())
# Supply admission, release, and recovery callbacks before registration.
setting.set_write_resources([
    ResourceRequirement(b"control", (RESOURCE_ACTIVITY, RESOURCE_OPERATOR)),
])
start.set_resources([ResourceRequirement(b"control", (RESOURCE_ACTIVITY,))])
```

Both modes use the same KV setters and event handlers. The policy permits shared
command authority; device validation, serialization, and interlocks remain the
provider's responsibility. Release callbacks must clean up the departing holder's
work without stopping another holder's activity or undoing accepted settings.
Track actual participation where admitting an unused claim requires no physical
cleanup. Compatible claims may join during release; a second activity still
waits for the first activity's confirmed release. Failed cleanup blocks new
admission until recovery; it does not silently remove surviving compatible claims.
Providers should mark the resource unavailable when the failure also invalidates
those holders' ability to operate it.

`ResourceSession` groups claims for one procedure or one operator connection:

```python
from ipi_ecs.dds.resource_session import ResourceSession

session = ResourceSession(
    requester, [(provider_uuid, b"control")],
    mode=RESOURCE_ACTIVITY, purpose="Instrument diagnostic",
)
operation = session.call(start_provider, b"", target=[provider_uuid])
# Keep this session while the diagnostic runs; call other existing endpoints
# through it, then observe cleanup before starting a conflicting procedure.
def diagnostic_finished():
    session.release().then(on_released).catch(on_failure)
```

`acquire()`, `release()`, `close()`, and `reconcile()` return retained completion
handles. `call()` acquires before dispatch and returns the normal event interface;
`set(remote_kv, value)` likewise acquires and returns the KV completion. Only the
target provider's claims accompany each command. Sessions use the caller's
registered subsystem identity. Multi-resource acquisition is sequential in a
stable order, with rollback after failure; it is not an atomic reservation.
Canceling one command does not close its enclosing session. Explicit release or
close does, and release completion waits for provider cleanup.

An operator can retry admission on a later explicit command after confirmed
rollback or recovery. Interrupted activities never restart implicitly, and an
explicitly closed session never reopens. After a failed release, first recover
the affected providers. `session.reconcile()` checks fresh authority status and
only marks the old session released after its resources are ready and its old
claims are gone. It does not perform device recovery or resume an activity.

#### Command heartbeats

`CommandWatchdog` adds a short command timeout independently of the DDS ownership
lease. A provider accepts `CommandHeartbeat(session_id, sequence, allowed=True)`
through a protected request, then checks permission before enabling its output.
Heartbeats use versioned `segment_bytes` encoding, a session UUID, an increasing
unsigned 64-bit sequence, and a boolean permission. Expiry uses the provider's
local monotonic receipt time; no sender clock synchronization is required.

For a provider that has declared an `ActivityResourcePolicy` resource named
`b"control"`, add this endpoint before registering its resource manifest:

```python
from ipi_ecs.dds import types
from ipi_ecs.dds.command_watchdog import CommandHeartbeat, CommandWatchdog
from ipi_ecs.dds.resources import ResourceRequirement, RESOURCE_ACTIVITY

watchdog = CommandWatchdog(timeout_seconds=1.0, resource_name=b"control")

def receive_heartbeat(requester, value, handle):
    try:
        context = handle.get_context()
        context.begin()
        watchdog.accept(context, value)
        handle.ret(b"Heartbeat accepted.")
    except Exception as exc:
        handle.fail(str(exc).encode())

heartbeat = provider.add_kv_handler(b"control_heartbeat")
heartbeat.set_type(types.ByteTypeSpecifier())
heartbeat.set_write_resources([ResourceRequirement(b"control", (RESOURCE_ACTIVITY,))])
heartbeat.on_set_request(receive_heartbeat)
```

The activity owner writes the encoded heartbeat with
`session.set(remote_heartbeat, CommandHeartbeat(session_id, sequence, allowed).encode())`.
Keep the same session UUID and increase the sequence for each renewal. A manual
GUI procedure may own this activity and renew it from its responsive UI loop;
an operator co-claim cannot renew another activity's heartbeat. Operator commands
still use the existing endpoints and their declared permissions.

The provider's worker polls `needs_stop()` and stops its local output when true.
Call `acknowledge_stop()` after that output has stopped, and check `is_permitted()`
at execution of every explicit enable command. The helper performs no device I/O
and never enables output itself. `allowed=False` requests a stop without retiring
the session; a later `True` cannot erase an unacknowledged stop. Expiry or
invalidation retires the session binding, so a delayed heartbeat cannot revive it.
An explicit restart needs a fresh session UUID or claim and an explicit enable.

Call `invalidate(claim.get_uuid())` when that claim is released, and `invalidate()`
on provider recovery or connection loss. A different operator's release does not
invalidate the activity. `accept()` requires the SDK's active protected context;
cached KV values and plain wire records do not authorize commands. The immutable
`get_binding()` records the claim, requester connection, provider and authority
epochs, and session UUID. `get_last_sequence()`, `get_last_received_at()`, and
`get_remaining_seconds()` expose observations for diagnostics. The helper does
not retain a completed request context or alter the resource cleanup contract.

#### Existing experiment lifecycle compatibility

Experiments do not need resources unless they opt in. An existing participant
can use `ExperimentClient._setup_subsystem(handle, resource_name=b"control")`
after declaring its resource and callbacks. This protects all four lifecycle
events, including `can_begin`, with activity authority. Queued device work must
still recheck its context when it executes.

An `ExperimentController` opts in with `add_required_resource(uuid, name)` for
each required participant. It acquires before lifecycle calls, explicitly
targets those participants, and retains claims through finalization and cleanup.
A run's terminal record does not remove the ownership barrier: another run is
rejected until release is confirmed. Aborted stop delivery has a bounded wait;
after that the controller revokes claims and still waits for provider cleanup.

After provider recovery, call `reconcile_resource_ownership()` or the DDS event
`reconcile_<experiment_type>_ownership` to verify and clear a failed run's barrier.
Without procedure cleanup hooks, this operation verifies status only. With a
cleanup hook, it retries that procedure cleanup before releasing participant
claims; it rejects a retry while cleanup is still running. It does not invoke
provider recovery, force takeover, or clear an active run. Existing controllers
without required resources or hooks retain their current lifecycle behavior.

#### Composing lifecycle work

`LifecycleSequence` composes operations with the normal event-handle interface:

```python
from ipi_ecs.subsystems.lifecycle_sequence import LifecycleSequence

operation = LifecycleSequence(
    [prepare_shared_service, start_participants, finish_preparation],
    name="Procedure preparation",
)
operation.after().then(on_ready).catch(on_failure)
```

Each factory takes no arguments and promptly returns a cancellable event handle.
Factories run in order, including when an operation has already completed. A
failed stage prevents later dispatch. The sequence aggregates participant
`get_states()` results and exposes `is_in_progress()`, `get_event_state()`,
`get_reason()`, progress notifications, and timing getters. `cancel(reason)` and
`abort()` prevent later stages and wait for the original current operation to
finish; acknowledgment of its cancellation request alone is not completion.
The sequence supplies no worker thread: implementations must move blocking work
off the calling thread and retain their operation until it drains.

An `ExperimentController` can register procedure hooks before starting runs:

```python
controller.set_lifecycle_hooks(
    before_prepare=procedure.prepare,
    after_start=procedure.start,
    before_stop=procedure.block,
    cleanup=procedure.cleanup,
    continue_run=procedure.check,
    close=procedure.close,
)
controller.set_automation_hooks(
    acquire=procedure.acquire_activity,
    release=procedure.release_activity,
)
```

The `procedure` methods above are application callbacks with these contracts:

| Hook | Arguments and result | When it runs |
| --- | --- | --- |
| `before_prepare` | `RunState` → cancellable event handle | Before participant preinitialization |
| `after_start` | `RunState` → cancellable event handle | After all participant initialization succeeds |
| `before_stop` | `RunState` → cancellable event handle | Before participant stop dispatch |
| `cleanup` | `RunState` → cancellable event handle | Before the run's participant resource claims are released |
| `continue_run` | `RunState` → `(healthy, reason)` | Quick, cached check during the active run |
| `completed_run` | `RunState` → `(finished, reason)` | Requests ordinary stop/cleanup when a healthy finite procedure completes |
| `close` | No arguments → cancellable event handle | Before controller shutdown disconnects DDS |
| Automation `acquire` / `release` | Scheduler owner's UUID → cancellable event handle | When scheduling ownership is acquired or released |

Transition hooks must return promptly and support cancellation. Cleanup must
also tolerate a run that failed before preparation. A failed cleanup retains
the ownership barrier for explicit reconciliation; a terminal run record alone
does not permit a new run. The close hook has a bounded 45-second wait before
disconnect, and unconfirmed cleanup is logged.

Automation hooks can retain a shared service across several runs while keeping
per-run participant resources separate. Use `controller.get_subsystem()` to
create any additional `ResourceSession` under the controller's own registered
identity; scheduler identity is not a delegated resource claim. The scheduling
lease stays held until the release hook confirms cleanup. Failed acquisition
invokes the release hook for rollback. If the scheduler is absent for 10 seconds,
the controller aborts an active run and releases the automation scope after the
run ends. Release failures retain the lease for retry rather than silently
admitting another scheduler.

Use `add_procedure_resource(provider_uuid, resource_name)` for a resource whose
provider does not participate in experiment lifecycle events. It is claimed
before procedure preparation and retained through cleanup, just like required
participant resources. This also supports procedures implemented entirely by
hooks, with no experiment-client participants. Empty participant lists do not
skip acquisition of their declared resource claims. A failed hook is a failed
transition even when there are no participant responses.

`ResourceSession.acquire_event()` exposes acquisition through the ordinary
cancellable event-handle interface for use in `LifecycleSequence`. Cancellation
drains acquisition and claim cleanup; it does not grant permission to proceed.

---
## Services
Core components are provided as standalone services that can run in the background.
For the moment, only Windows services are supported, but Linux systemd services are planned for the future.
`ipi-ecs` and all of its dependencies must be installed on the system (not a user account or venv) for services to work.

### Service installation (Windows, must run from elevated shell):
```bash
# These must be run before service installation to set up dependencies correctly
sc.exe config ipi-ecs-LifecycleManagerService depend=ipi-ecs-DDSServerService 
sc.exe config ipi-ecs-DDSServerService depend=ipi-ecs-LoggerService

ipi-ecs-logger.exe install
ipi-ecs-ddsserver.exe install
```
Services can then be managed using:
```bash
ipi-ecs-ddsserver.exe start     # Start service
ipi-ecs-ddsserver.exe stop      # Stop service
ipi-ecs-ddsserver.exe restart   # Restart service
ipi-ecs-ddsserver.exe debug     # Run service in terminal debug mode (will show service stdout)
```

Services can also be managed using the standard `services.msc` management console ("Services" on Windows).
Service logs are stored in the platform-appropriate log directory (i.e. `%PROGRAMDATA%/ipi-ecs/logs` on Windows).
In addition to these services, a lifecycle manager service template is provided that can be used to build custom lifecycle managers for specific setups.

---

## Contributing
PRs are welcome, HOWEVER, as this is a project undergoing very fast development at the moment, we'd advise you to wait until things have settled down for a bit and most major features have been implemented.

---

## Status
This project is under active development and is primarily driven by real research-system needs.
APIs may evolve; pin versions for production deployments.
Expect lots, and lots of bugs, we'd like if you let us know by opening an issue ticket!
