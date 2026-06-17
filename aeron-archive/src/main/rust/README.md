# aeron-archive (Rust port)

Pure-Rust port of `io.aeron.archive` (the Java module living one directory above
this one). Wire and on-disk formats are byte-for-byte compatible with the
upstream Java implementation, so a Rust archive can be queried/replayed by an
existing Java/C client and vice-versa.

## Layout

- `aeron-archive-codecs/` — hand-written port of the SBE messages defined in
  `aeron-archive/src/main/resources/archive/aeron-archive-codecs.xml` and the
  mark-file codecs from `aeron-archive-mark-codecs.xml`. `#![no_std]`-friendly,
  no dependency on any Aeron crate.
- `aeron-archive/` — the rest of the port:
  - `mark_file` — `ArchiveMarkFile` equivalent.
  - `catalog` — `Catalog`, `CatalogIndex`, `RecordingSummary`, file-format I/O
    matching `io.aeron.archive.Catalog` byte-for-byte.
  - `checksum` — `CRC-32` and `CRC-32C` (matching `org.agrona.checksum`).
  - `client` — port of `io.aeron.archive.client.*` (proxy, pollers,
    `AeronArchive`, `ReplayMerge`, …).
  - `server` — port of `io.aeron.archive.*` (conductor, sessions, recording,
    replay, …).
  - `ffi` — optional shim over the existing C `aeron-client` for transport when
    the pure-Rust client/driver is not available.

## Tests

Each Java test under `aeron-archive/src/test/java/io/aeron/archive/**` has a
corresponding Rust test under `aeron-archive/src/test/rust/**`, plus parallel
`#[cfg(test)]` modules inside the source crates. `cargo test --workspace`
exercises everything.

## Build / run

```
cargo test --workspace
cargo build --release --workspace
```

## Operator guide (production deployment)

This port intentionally diverges from "JVM tolerance" in a few production-
safety dimensions. Read this before deploying.

### Required flags

For a production deployment you typically want:

```
archive-server \
  -Daeron.dir=/var/run/aeron \
  -Daeron.archive.dir=/var/lib/aeron/archive \
  -Daeron.archive.control.channel=aeron:udp?endpoint=0.0.0.0:8010 \
  -Daeron.archive.production.mode=true \
  -Daeron.archive.skip.embedded.driver=true
```

Key flags:

- `aeron.archive.production.mode=true` — refuses to spawn an embedded
  media driver. Production deployments must run an external `aeronmd`.
  Catches the "k8s manifest forgot `skip.embedded.driver` and silently
  ran two drivers" failure mode at startup.
- `aeron.archive.skip.embedded.driver=true` — same effect at a per-
  invocation level (also implied by `production.mode=true`).
- `aeron.archive.control.channel.enabled=false` — IPC-only deployment
  (e.g. cluster-internal archive); the remote UDP listener is skipped
  entirely and only the IPC `local_control_channel` is open. Use this
  for clusters where the archive is not directly reachable.

### Recognised properties

Every `aeron.archive.*` property the Java archive honours is either
applied or **explicitly rejected** at startup. There is no silent
"parsed but ignored" tier. The exception list is the constant
`KNOWN_UNSUPPORTED_PROPERTIES` in `aeron-archive/src/context.rs`
(currently: `control.mtu.length`, `control.term.buffer.length`,
`control.term.buffer.sparse`).

If you pass one of those and need it ignored (e.g. a property file
shared with the Java archive that includes them), set
`aeron.archive.unsupported.properties.allow=true` to demote the
rejection to a warning during gradual rollout. Don't keep this set
indefinitely — it suppresses the very signal you'd want for catching
silent feature-loss.

### Auth

**Production decision:** the Rust port is **not** a drop-in
replacement for a Java archive that uses custom authentication or
authorisation. If your deployment relies on either, run the Java
archive. The Rust port honours only:

- The Java default
  (`io.aeron.security.DefaultAuthenticatorSupplier`, any FQCN
  containing `Default`) — wired to `ServerNullAuthenticator`, an
  **allow-all** path matching Java's effective default behaviour.
- The Java sample (`*Sample*Supplier`) — wired to
  `SampleAuthenticator`, intended for test rigs only. **Do not
  enable in production** — it ships a hard-coded credential pair.
- A custom **Rust** authenticator registered before startup via
  `aeron_archive::server::register_authenticator(name, builder)` —
  the supplier name then resolves through that registry. This is the
  supported extension path for embedders.
- Any other (unregistered) authenticator FQCN — including arbitrary
  **Java** authenticator classes, which cannot be class-loaded by the
  Rust runtime: rejected at startup with a clear error (use
  `aeron.archive.unsupported.properties.allow=true` only for gradual
  rollout / non-prod). For Java-class-based custom auth, run the Java
  archive.

### Authorisation

Same model: allow-all (Java's default) is implemented. Any
non-default `aeron.archive.authorisation.service.supplier` (a real
RBAC supplier) is rejected.

### When this matters

The allow-all default is fine for:
- Internal benches / dev rigs
- Deployments where network-level isolation (private subnet, mTLS at
  the transport layer, k8s NetworkPolicy) is the actual security
  boundary
- Cluster-internal archives reached only over IPC

It is **not** fine for:
- Archives exposed on untrusted networks
- Multi-tenant deployments where principal-based access matters
- Compliance environments requiring named principals on every
  recording lifecycle event

For those, stick with the Java archive until custom auth is
implemented here. See [STATUS.md] for the open ticket.

### Observability counters

The runtime tracks how many duty-cycle iterations exceed each
threshold:

- `aeron.archive.conductor.cycle.threshold` (default 100 ms)
- `aeron.archive.recorder.cycle.threshold` (default 100 ms)
- `aeron.archive.replayer.cycle.threshold` (default 100 ms)

`ArchiveServer::cycle_stall_counts() -> (i64, i64, i64)` exposes the
counts; `ArchiveServer::counters()` returns the full
[`ArchiveCounters`] snapshot. Over-threshold cycles also log a
`warn!`.

**Note on the recorder threshold under sustained load:** the Java
default of 100 ms is tight for the Rust port at `file.sync.level=0`
running >40 MiB/s — kernel page-cache writeback can pause the
recorder for 200–300 ms even when the test reports zero leaks and
exact pub-position catch-up. Operators driving production-rate
ingest can either raise `aeron.archive.recorder.cycle.threshold` to
500 ms or treat the warnings as advisory.

### Session lifecycle

- `aeron.archive.connect.timeout` (default 5 s) — control sessions
  with no activity for this duration are evicted.
- `aeron.archive.session.liveness.check.interval` (default 1 s) —
  cadence at which the conductor sweeps for evictions.
- `aeron.archive.replay.linger.timeout` (default 5 s) — completed
  replay sessions hold their publication open this long so late
  `ReplayMerge` subscribers can attach to the tail.

### Signals

`archive-server` traps `SIGINT` and `SIGTERM` and runs a graceful
shutdown: finalise active recordings, flush the catalog, exit. SIGKILL
is also safe at the file-format level — the on-disk state is mmap-
backed and durable; reopen after SIGKILL recovers cleanly. See
`tests/system_archive_kill_recovery.rs` for the validation matrix.
