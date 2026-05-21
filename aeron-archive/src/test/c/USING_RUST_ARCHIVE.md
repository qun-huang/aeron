# Running the existing C archive tests against the Rust archive-server

The existing test rig (`aeron-archive/src/test/c/`) was built around
`io.aeron.archive.ArchivingMediaDriver`, a Java process. The Rust port
ships an equivalent binary, `archive-server`, that speaks the same SBE
control protocol and writes the same on-disk artifacts. Switching the
tests over is a per-include swap.

## 1. Build the Rust binary

```
cd aeron-archive/src/main/rust
cargo build --release --features aeron-archive/rusteron-transport
# produces aeron-archive/src/main/rust/target/release/archive-server
```

## 2. Configure CMake

Either pass the binary path on the command line:

```
cmake -DAERON_ARCHIVE_RUST_BIN=$(pwd)/aeron-archive/src/main/rust/target/release/archive-server ...
```

or include the helper fragment from the top-level CMakeLists.txt:

```
include(aeron-archive/src/test/c/CMakeLists.rust.txt)
```

## 3. Swap the include in each test source

Replace `#include "TestArchive.h"` with:

```c++
#include "TestRustArchive.h"
using TestArchive = TestRustArchive;
```

(or simply switch the include if every consumer uses the unqualified name).

`TestRustArchive` mirrors `TestArchive`'s constructor signature 1:1, so the
rest of every C test file is unchanged. The class spawns the Rust binary
with the same `-D` system properties, waits for the same `archive-mark.dat`
to appear, and tears down the same way.

## 4. Run the tests

```
cmake --build build
ctest --test-dir build --output-on-failure
```

## What's covered today

The Rust `archive-server` handles every request defined in the SBE schema
(template ids 1–107) — see `STATUS.md` for the per-request matrix. The
data plane is fully wired: `StartRecording` opens a real Aeron
`Subscription`, drains it via `Image::block_poll_once` into segment files
on disk, and updates the catalog + `RecordingPos` counters in lockstep.
`Replay` walks the segment files frame-by-frame and emits payloads on a
real `Publication`. `Replicate2` opens a control publication to the
source archive, issues a `Replay`, and re-records the inbound stream.

Cross-language verification: the upstream `aeron_archive_c_client` from
`aeron-archive/src/main/c/` connects to the Rust `archive-server` and
completes a full record + replay round-trip with byte-equal payloads on
both sides. See `aeron-archive/src/test/rust/c_client_record_replay.cpp`.

## Archive-only mode (no embedded driver)

By default `archive-server` launches an embedded `rusteron-media-driver`
under `-Daeron.dir`. To attach to a pre-existing media driver instead
(e.g. an `aeronmd` already started by another process), set:

```
-Daeron.archive.skip.embedded.driver=true
```

The binary will then wait for `${aeron.dir}/cnc.dat` to appear and skip
launching its own driver. This matches Java's
`io.aeron.archive.Archive` (single-process archive that attaches to an
external driver) as opposed to `ArchivingMediaDriver` (combined).

## Configuration parity

`archive-server` parses the `-Daeron.*` system properties the archive
runtime consumes — the categories Java's `Archive.Context` actually
reads at startup. Driver-side properties handled by Java's
`MediaDriver.Configuration` (link layer / socket buffer sizes, NAK
timing, …) live on the C/rusteron media driver, not the archive; pass
those to the driver process directly. Recognised by `archive-server`:

- `aeron.archive.dir`, `aeron.archive.mark.file.dir`
- `aeron.archive.control.channel`, `aeron.archive.control.stream.id`
- `aeron.archive.replication.channel`
- `aeron.archive.recording.events.channel`,
  `aeron.archive.recording.events.stream.id`,
  `aeron.archive.recording.events.enabled`
- `aeron.archive.id`, `aeron.archive.max.catalog.entries`
- `aeron.archive.segment.file.length`, `aeron.archive.file.sync.level`,
  `aeron.archive.catalog.file.sync.level`
- `aeron.archive.threading.mode` (DEDICATED / SHARED / INVOKER)
- `aeron.archive.idle.strategy`, `aeron.archive.recorder.idle.strategy`,
  `aeron.archive.replayer.idle.strategy`
- `aeron.archive.authenticator.supplier`,
  `aeron.archive.authorisation.service.supplier`
- `aeron.archive.low.storage.space.threshold`
- `aeron.term.buffer.length`, `aeron.ipc.term.buffer.length`
- `aeron.dir`, `aeron.dir.delete.on.start`, `aeron.dir.delete.on.shutdown`

Unknown keys are ignored (matches Java behaviour). Size suffixes (`k`,
`m`, `g`) are accepted on byte-valued properties. The authoritative
list is the `apply_java_property` match arm in
`aeron-archive/src/context.rs`; if a property you need isn't there,
add it (one line) and it will flow through.

## Verification

A Rust integration test, mirroring what the C tests do (spawn binary →
wait for mark file → connect → exchange control protocol), runs in this
repository:

```
cd aeron-archive/src/main/rust
cargo test --features aeron-archive/rusteron-transport \
    --test system_archive_server -- --ignored
```

This test exercises the same code path the C tests use.
