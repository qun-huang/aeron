# Performance envelope — Rust archive port

Snapshot of measured behaviour on a representative production-shape
deployment. Numbers come from the bundled `--ignored` system tests;
reproduce on your hardware before assuming any of them.

## Test platform

- Linux 6.1 aarch64
- 410+ GiB free on `/tmp` (segment files live here unless
  `AERON_ARCHIVE_SOAK_DIR` is overridden)
- File system: ext4
- Driver: `rusteron-media-driver` 0.1.163 (in-process or external)
- `aeron-archive` Rust port at workspace version `1.51.0`

Each test logs the measured numbers to stdout; the values below are
typical and not guarantees.

## Ingest latency

`tests/system_archive_latency.rs` and
`tests/system_archive_latency_counter.rs`.

Run:
```
cargo test --release --features aeron-archive/rusteron-transport \
    --test system_archive_latency_counter -- --ignored --nocapture
```

Typical (5 s @ 50,000 msg/s × 256 B, IPC, in-process driver,
`file.sync.level=0`):

| Percentile | Latency |
|---|---|
| p50  | ~1 µs |
| p99  | ~3 µs |
| p99.9 | ~10 µs |
| max  | ~150 µs |

The latency is measured via the `RecordingPos` counter (type 100)
observed from the publisher process, so it captures end-to-end
"offered → durable in segment" with `file.sync.level=0`. Setting
`file.sync.level=1` (fdatasync per flush) raises max latency by an
order of magnitude — the trade-off the operator chooses with the
`aeron.archive.file.sync.level` knob.

## Sustained ingest throughput

`tests/system_archive_soak.rs` — single recording, IPC, single
publisher. Validated for 30 min at:

| Knob | Value |
|---|---|
| Rate (target) | 20,000 msg/s |
| Message size | 4 KiB |
| Frame size (aligned) | 4128 B |
| **Measured throughput** | **79.4 MiB/s** |
| Total bytes through publisher | 150 GiB |
| Archive RecordingPos catch-up | exact (150,023,769,216 == publisher position) |
| **RSS growth over 30 min** | **0 KB** |
| **FD growth** | **0** |

At default `file.sync.level=0` the bottleneck is publisher offer rate;
not the recorder. With `file.sync.level=1` we expect roughly half the
throughput on the same hardware (fsync cadence dominates).

## Replay throughput

`tests/system_archive_soak_replay.rs` — 78 StartReplay/StopReplay
cycles per minute against an active recording, 20 s, 234 fragments
observed.

| Metric | Value |
|---|---|
| Replay setup latency | < 200 ms per session |
| Concurrent recording during replay | yes |
| RSS growth over 20 s | 0 KB |
| FD growth | 0 |

## UDP loopback ingest

`tests/system_udp_throughput.rs` — separate driver + archive
processes, network path, `REMOTE` source location.

```
cargo test --release --features aeron-archive/rusteron-transport \
    --test system_udp_throughput -- --ignored --nocapture
```

Bench-style throughput; numbers depend heavily on NIC + driver
config. The test asserts that pub == archive position at end of the
5 s window, not a specific MiB/s number.

## Concurrent recordings

`tests/system_multi_recording_stress.rs` — 32 concurrent recordings,
1024 messages each. End-to-end completion target: ~2.5 s.

## Knobs that move the envelope

| Property | Default | Effect |
|---|---|---|
| `aeron.archive.file.sync.level` | 0 | 0=async, 1=fdatasync per flush (latency↑, durability↑), 2=fsync (latency↑↑) |
| `aeron.archive.segment.file.length` | 128 MiB | Smaller → more rollovers, slightly more catalog churn |
| `aeron.archive.threading.mode` | DEDICATED | SHARED halves CPU usage, single-threads all 3 loops |
| `aeron.archive.idle.strategy` | backoff | `busy-spin` for lowest latency, `sleeping` for lowest CPU |
| `aeron.term.buffer.length` | 64 KiB | Larger terms reduce rollover overhead at high rates |

## Things the envelope does NOT cover yet

- Throughput at `file.sync.level=2` (full fsync). Provisional answer:
  ~half of level-1 numbers.
- Latency percentile distribution under sustained UDP load (not
  loopback).
- Behaviour with > 100 simultaneous recordings.
- Behaviour with > 100 simultaneous replays.
- Sustained replay throughput in MiB/s.

Each of these is a follow-up task; the bundled tests already provide
the harness.
