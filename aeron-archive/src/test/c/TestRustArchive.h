/*
 * Copyright 2024-2026 Aeron contributors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 *
 * Drop-in replacement for `TestArchive` that spawns the Rust archive-server
 * binary instead of `io.aeron.archive.ArchivingMediaDriver`. The two share
 * an identical public surface so test code can be a single
 * `#include` swap:
 *
 *     #include "TestRustArchive.h"
 *     using TestArchive = TestRustArchive;
 *
 * Build the Rust binary first:
 *
 *     cd aeron-archive/src/main/rust
 *     cargo build --release --features aeron-archive/rusteron-transport
 *
 * Then point CMake at the binary by defining
 * `AERON_ARCHIVE_RUST_BIN` to the absolute path of
 * `target/release/archive-server`, e.g.:
 *
 *     cmake -DAERON_ARCHIVE_RUST_BIN=$PWD/aeron-archive/src/main/rust/target/release/archive-server ...
 */

#ifndef AERON_TEST_RUST_ARCHIVE_H
#define AERON_TEST_RUST_ARCHIVE_H

#include <iostream>
#include <string>
#include <unordered_map>
#include <vector>
#include "TestProcessUtils.h"

class TestRustArchive
{
public:
    static std::unordered_map<std::string, std::string> defaultProperties()
    {
        // Same property set as TestArchive::defaultProperties; the Rust
        // archive-server reads only the subset it understands and ignores
        // the rest, so this stays aligned with the Java tests.
        return {
            {"aeron.dir.delete.on.start", "true"},
            {"aeron.dir.delete.on.shutdown", "true"},
            {"aeron.archive.dir.delete.on.start", "true"},
            {"aeron.archive.max.catalog.entries", "128"},
            {"aeron.term.buffer.sparse.file", "true"},
            {"aeron.perform.storage.checks", "false"},
            {"aeron.term.buffer.length", "64k"},
            {"aeron.ipc.term.buffer.length", "64k"},
            {"aeron.archive.segment.file.length", std::to_string(SEGMENT_LENGTH)},
            {"aeron.threading.mode", "SHARED"},
            {"aeron.shared.idle.strategy", "yield"},
            {"aeron.archive.threading.mode", "SHARED"},
            {"aeron.archive.idle.strategy", "yield"},
            {"aeron.archive.recording.events.enabled", "false"},
            {"aeron.spies.simulate.connection", "true"},
            {"aeron.archive.control.response.channel", "aeron:udp?endpoint=localhost:0"},
        };
    }

    TestRustArchive(
        std::string aeronDir,
        std::string archiveDir,
        std::ostream &stream,
        std::string controlChannel,
        std::string replicationChannel,
        std::int64_t archiveId,
        std::int32_t maxConcurrentReplays = 100,
        const std::unordered_map<std::string, std::string>& properties = defaultProperties())
        : m_archiveDir(archiveDir), m_aeronDir(aeronDir), m_stream(stream)
    {
        m_stream << aeron_epoch_clock() << " [SetUp] Starting Rust archive-server..." << std::endl;

        std::vector<std::string> args = { m_rust_bin };
        args.emplace_back("-Daeron.dir=" + aeronDir);
        args.emplace_back("-Daeron.archive.dir=" + archiveDir);
        args.emplace_back("-Daeron.archive.mark.file.dir=" + aeronDir);
        args.emplace_back("-Daeron.archive.control.channel=" + controlChannel);
        args.emplace_back("-Daeron.archive.replication.channel=" + replicationChannel);
        args.emplace_back("-Daeron.archive.id=" + std::to_string(archiveId));
        args.emplace_back("-Daeron.archive.max.concurrent.replays=" + std::to_string(maxConcurrentReplays));

        for (const auto& property : properties)
        {
            args.emplace_back("-D" + property.first + "=" + property.second);
        }

        std::vector<const char *> argv;
        argv.reserve(args.size() + 1);
        for (const auto& arg : args)
        {
            argv.push_back(arg.c_str());
        }
        argv.push_back(nullptr);

        m_process_handle = -1;

#if defined(_WIN32)
        m_process_handle = _spawnv(P_NOWAIT, m_rust_bin.c_str(), &argv.front());
#else
        if (0 != posix_spawn(&m_process_handle, m_rust_bin.c_str(), nullptr, nullptr,
            (char *const *)&argv.front(), nullptr))
        {
            perror("spawn");
            ::exit(EXIT_FAILURE);
        }
#endif

        if (m_process_handle < 0)
        {
            perror("spawn");
            ::exit(EXIT_FAILURE);
        }

        m_pid = m_process_handle;
#ifdef _WIN32
        m_pid = GetProcessId((HANDLE)m_process_handle);
#endif
        aeron_test_register_spawned_process(m_process_handle);

        const std::string mark_file = aeronDir + std::string(1, AERON_FILE_SEP) + "archive-mark.dat";

        // Await mark file creation, identical to the Java rig.
        while (true)
        {
            int64_t file_length = aeron_file_length(mark_file.c_str());
            if (file_length >= ARCHIVE_MARK_FILE_HEADER_LENGTH)
            {
                break;
            }
            aeron_micro_sleep(1000);
        }
        m_stream << aeron_epoch_clock() << " [SetUp] Rust archive-server PID " << m_pid << std::endl;
    }

    ~TestRustArchive()
    {
        if (m_process_handle > 0)
        {
            aeron_test_unregister_spawned_process(m_process_handle);
            m_stream << aeron_epoch_clock() << " [TearDown] Shutting down Rust archive-server PID "
                << m_pid << std::endl;

#ifndef _WIN32
            if (0 == kill(m_process_handle, SIGTERM))
            {
                await_process_terminated(m_process_handle);
                m_stream << aeron_epoch_clock() << " [TearDown] Rust archive-server terminated" << std::endl;
            }
#endif

            if (m_deleteDirOnTearDown && aeron_is_directory(m_archiveDir.c_str()) >= 0)
            {
                if (aeron_delete_directory(m_archiveDir.c_str()) != 0)
                {
                    m_stream << aeron_epoch_clock() << " [TearDown] Failed to delete "
                        << m_archiveDir << std::endl;
                }
            }
            m_stream.flush();
        }
    }

    void deleteDirOnTearDown(const bool deleteDirOnTearDown)
    {
        m_deleteDirOnTearDown = deleteDirOnTearDown;
    }

private:
    /* Path to the archive-server binary; injected by CMake via -DAERON_ARCHIVE_RUST_BIN=... */
#ifdef AERON_ARCHIVE_RUST_BIN
    const std::string m_rust_bin = AERON_ARCHIVE_RUST_BIN;
#else
    const std::string m_rust_bin =
        "../../main/rust/target/release/archive-server";
#endif
    const std::string m_archiveDir;
    const std::string m_aeronDir;
    std::ostream &m_stream;
    pid_t m_process_handle = -1;
    pid_t m_pid = 0;
    bool m_deleteDirOnTearDown = true;
};

#endif /* AERON_TEST_RUST_ARCHIVE_H */
