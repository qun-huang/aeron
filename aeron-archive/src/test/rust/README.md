# Cross-language verification tests

These tests prove that the Rust `archive-server` binary is wire-compatible
with the canonical upstream Aeron C client (`aeron_archive_c_client.so`).
They are the definitive answer to "does the existing C/C++ test rig work
against the Rust archive?"

## Setup

```bash
# 1. Build the in-tree Aeron C libraries (libaeron, libaeron_driver,
#    libaeron_archive_c_client) — same as `cppbuild/cppbuild` does, but
#    with system tests off so we don't need Java for these specific tests.
mkdir -p /tmp/aeron-build && cd /tmp/aeron-build
cmake -DAERON_SYSTEM_TESTS=OFF -DAERON_UNIT_TESTS=OFF \
      -DBUILD_AERON_ARCHIVE_API=ON -DBUILD_AERON_DRIVER=ON \
      /home/gcp/aeron
make -j$(nproc) aeron aeron_driver aeron_archive_c_client

# 2. Build the Rust archive-server binary.
cd /home/gcp/aeron/aeron-archive/src/main/rust
cargo build --release --features aeron-archive/rusteron-transport
```

## Tests

### `ffi_smoke.c`
Tiny C program that links against `libaeron_archive.so` (the Rust archive's
C ABI shim) and exercises the catalog open / writer / reader / tool-dump
surface. Verifies the FFI surface compiles, links, and round-trips bytes.

```bash
gcc -I /home/gcp/aeron/aeron-archive/src/main/rust/aeron-archive/include \
    -L /home/gcp/aeron/aeron-archive/src/main/rust/target/release \
    aeron-archive/src/test/rust/ffi_smoke.c -laeron_archive -o /tmp/ffi_smoke
LD_LIBRARY_PATH=/home/gcp/aeron/aeron-archive/src/main/rust/target/release \
    /tmp/ffi_smoke
```

### `c_client_smoke.cpp`
Spawns the Rust `archive-server` as a subprocess (the same shape as
`TestArchive.h` spawning `ArchivingMediaDriver`), then uses the canonical
upstream `aeron_archive_c_client` library to call `aeron_archive_connect`.
Verifies the SBE control protocol over real Aeron transport.

```bash
g++ -std=c++17 -O0 -g \
    -I /home/gcp/aeron/aeron-client/src/main/c \
    -I /home/gcp/aeron/aeron-archive/src/main/c \
    -I /tmp/aeron-build/aeron-archive/src/main/c \
    aeron-archive/src/test/rust/c_client_smoke.cpp \
    -o /tmp/c_client_smoke \
    -L /tmp/aeron-build/lib \
    -laeron_archive_c_client -laeron -lpthread -lrt -ldl

LD_LIBRARY_PATH=/tmp/aeron-build/lib /tmp/c_client_smoke \
    /home/gcp/aeron/aeron-archive/src/main/rust/target/release/archive-server
```

Expected output:
```
spawn .../archive-server aeron_dir=...
OK mark file appeared
OK aeron_archive_connect succeeded
  control_session_id=1
OK rust_archive_smoke passed
```

### `c_client_record_replay.cpp`
Full record → replay round-trip using only the upstream C client API:

1. Spawn `archive-server`
2. `aeron_archive_connect`
3. `aeron_archive_start_recording`
4. Open a publication on the recorded channel and offer 5 payloads
5. `aeron_archive_find_last_matching_recording` to discover the recording id
6. `aeron_archive_get_recording_position` to wait for the catalog to catch up
7. `aeron_archive_stop_recording_subscription`
8. `aeron_archive_start_replay` onto a new channel
9. Drain the replay subscription with `aeron_subscription_poll`
10. Verify all 5 payloads round-tripped byte-for-byte

```bash
g++ -std=c++17 -O0 -g \
    -I /home/gcp/aeron/aeron-client/src/main/c \
    -I /home/gcp/aeron/aeron-archive/src/main/c \
    -I /tmp/aeron-build/aeron-archive/src/main/c \
    aeron-archive/src/test/rust/c_client_record_replay.cpp \
    -o /tmp/c_client_record_replay \
    -L /tmp/aeron-build/lib \
    -laeron_archive_c_client -laeron -lpthread -lrt -ldl

LD_LIBRARY_PATH=/tmp/aeron-build/lib /tmp/c_client_record_replay \
    /home/gcp/aeron/aeron-archive/src/main/rust/target/release/archive-server
```

Expected output:
```
OK mark file
OK connect cs_id=1
OK start_recording subscription_id=1
OK publication connected
OK published 5 messages, position=320
OK find_last_matching_recording recording_id=0
OK recording caught up to 320
OK stop_recording
OK start_replay
received 5 fragments, total_bytes=26
OK rust_archive_record_replay passed
```

## Version coupling

The Rust archive-server uses `rusteron-client`/`rusteron-media-driver`
0.1.163, which embeds Aeron 1.51.0 — the same version as the in-tree C
libraries. Cross-version pairs (e.g. rusteron 0.1.162 = Aeron 1.50.2 vs.
in-tree 1.51.0) do *not* pair correctly because the CnC file layout
differs between Aeron major.minor releases. Always keep the rusteron
dependency in lockstep with the in-tree Aeron `version.txt`.
