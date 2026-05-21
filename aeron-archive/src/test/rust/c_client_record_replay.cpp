/*
 * Full record-replay round-trip via the existing aeron_archive_c_client
 * library against the Rust archive-server. Mirrors what
 * `shouldRecordThenReplay` does in `aeron_archive_test.cpp` minus the
 * counter-related checks (those need the full counters_reader plumbing).
 */

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <spawn.h>
#include <chrono>
#include <thread>
#include <string>
#include <vector>
#include <atomic>

extern "C" {
#include "aeronc.h"
#include "client/aeron_archive.h"
#include "client/aeron_archive_client.h"
#include "client/aeron_archive_context.h"
#include "client/aeron_archive_replay_params.h"
}

#define EXPECT_OK(expr) do { \
    int _r = (expr); \
    if (_r != 0) { fprintf(stderr, "FAIL line %d: %s rc=%d %s\n", __LINE__, #expr, _r, aeron_errmsg()); return 1; } \
} while (0)

static pid_t spawn_archive_server(
    const char *bin,
    const std::string &aeron_dir,
    const std::string &archive_dir,
    const std::string &control_channel)
{
    extern char **environ;
    std::vector<std::string> args = {
        bin,
        "-Daeron.dir=" + aeron_dir,
        "-Daeron.archive.dir=" + archive_dir,
        "-Daeron.archive.mark.file.dir=" + aeron_dir,
        "-Daeron.archive.control.channel=" + control_channel,
        "-Daeron.archive.control.stream.id=10",
        "-Daeron.dir.delete.on.start=true",
        "-Daeron.dir.delete.on.shutdown=true",
    };
    std::vector<char *> argv;
    for (auto &a : args) argv.push_back(const_cast<char *>(a.c_str()));
    argv.push_back(nullptr);
    pid_t pid = -1;
    if (posix_spawn(&pid, bin, nullptr, nullptr, argv.data(), environ) != 0) {
        perror("posix_spawn");
        return -1;
    }
    return pid;
}

static bool await_mark_file(const std::string &path, int timeout_ms)
{
    auto start = std::chrono::steady_clock::now();
    while (true) {
        struct stat st;
        if (stat(path.c_str(), &st) == 0 && st.st_size >= 8 * 1024) return true;
        if (std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start).count() > timeout_ms) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

struct FragmentCounts {
    std::atomic<size_t> count{0};
    std::atomic<size_t> total_bytes{0};
};

static void on_fragment(
    void *clientd,
    const uint8_t *buffer,
    size_t length,
    aeron_header_t *header)
{
    auto *c = static_cast<FragmentCounts *>(clientd);
    c->count.fetch_add(1);
    c->total_bytes.fetch_add(length);
}

int main(int argc, char *argv[])
{
    if (argc < 2) { fprintf(stderr, "usage: %s <archive-server-binary>\n", argv[0]); return 2; }
    const char *bin = argv[1];

    long long now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    std::string aeron_dir = "/tmp/rust-archive-rr-" + std::to_string(now);
    std::string archive_dir = aeron_dir + "-archive";
    std::string control_channel = "aeron:ipc?term-length=64k";

    pid_t pid = spawn_archive_server(bin, aeron_dir, archive_dir, control_channel);
    if (pid < 0) return 1;
    if (!await_mark_file(aeron_dir + "/archive-mark.dat", 15000)) {
        kill(pid, SIGTERM); waitpid(pid, nullptr, 0);
        fprintf(stderr, "FAIL mark file\n"); return 1;
    }
    fprintf(stderr, "OK mark file\n");

    aeron_archive_context_t *ctx = nullptr;
    EXPECT_OK(aeron_archive_context_init(&ctx));
    EXPECT_OK(aeron_archive_context_set_aeron_directory_name(ctx, aeron_dir.c_str()));
    EXPECT_OK(aeron_archive_context_set_control_request_channel(ctx, control_channel.c_str()));
    EXPECT_OK(aeron_archive_context_set_control_request_stream_id(ctx, 10));
    EXPECT_OK(aeron_archive_context_set_control_response_channel(ctx, "aeron:ipc?term-length=64k|alias=cresp"));
    EXPECT_OK(aeron_archive_context_set_control_response_stream_id(ctx, 99));
    EXPECT_OK(aeron_archive_context_set_message_timeout_ns(ctx, 10LL * 1000 * 1000 * 1000));

    aeron_archive_t *archive = nullptr;
    int rc = aeron_archive_connect(&archive, ctx);
    if (rc != 0) {
        fprintf(stderr, "FAIL connect rc=%d %s\n", rc, aeron_errmsg());
        kill(pid, SIGTERM); waitpid(pid, nullptr, 0); return 1;
    }
    fprintf(stderr, "OK connect cs_id=%lld\n", (long long)aeron_archive_control_session_id(archive));

    // Reuse the C archive's aeron client for our publications/subscriptions.
    aeron_t *aeron = aeron_archive_context_get_aeron(aeron_archive_get_archive_context(archive));

    // Start a recording.
    std::string rec_channel = "aeron:ipc";
    int32_t rec_stream_id = 1234;
    int64_t subscription_id = -1;
    EXPECT_OK(aeron_archive_start_recording(
        &subscription_id, archive, rec_channel.c_str(), rec_stream_id,
        AERON_ARCHIVE_SOURCE_LOCATION_LOCAL, false));
    fprintf(stderr, "OK start_recording subscription_id=%lld\n", (long long)subscription_id);

    // Open a publication on the recorded channel.
    aeron_async_add_publication_t *pub_async = nullptr;
    EXPECT_OK(aeron_async_add_publication(&pub_async, aeron, rec_channel.c_str(), rec_stream_id));
    aeron_publication_t *publication = nullptr;
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!publication) {
        int r = aeron_async_add_publication_poll(&publication, pub_async);
        if (r < 0) { fprintf(stderr, "FAIL pub poll: %s\n", aeron_errmsg()); return 1; }
        if (publication) break;
        if (std::chrono::steady_clock::now() > deadline) {
            fprintf(stderr, "FAIL publication ready\n"); return 1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    {
        auto cd = std::chrono::steady_clock::now() + std::chrono::seconds(5);
        while (!aeron_publication_is_connected(publication)) {
            std::this_thread::sleep_for(std::chrono::milliseconds(20));
            if (std::chrono::steady_clock::now() > cd) {
                fprintf(stderr, "FAIL publication not connected after 5s\n");
                kill(pid, SIGTERM); waitpid(pid, nullptr, 0);
                return 1;
            }
        }
    }
    fprintf(stderr, "OK publication connected\n");

    // Publish 5 payloads.
    std::vector<std::string> payloads = {"alpha", "bravo", "charlie", "delta", "echo"};
    for (const auto &p : payloads) {
        deadline = std::chrono::steady_clock::now() + std::chrono::seconds(3);
        while (true) {
            int64_t r = aeron_publication_offer(
                publication, (const uint8_t *)p.data(), p.size(), nullptr, nullptr);
            if (r >= 0) break;
            if (std::chrono::steady_clock::now() > deadline) {
                fprintf(stderr, "FAIL offer\n"); return 1;
            }
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
    }
    int64_t expected_stop = aeron_publication_position(publication);
    fprintf(stderr, "OK published 5 messages, position=%lld\n", (long long)expected_stop);

    // Find the recording id via FindLastMatchingRecording.
    int64_t recording_id = -1;
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (recording_id < 0 && std::chrono::steady_clock::now() < deadline) {
        EXPECT_OK(aeron_archive_find_last_matching_recording(
            &recording_id, archive, 0, "ipc", rec_stream_id,
            aeron_publication_session_id(publication)));
        if (recording_id >= 0) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    if (recording_id < 0) {
        fprintf(stderr, "FAIL find recording id\n");
        kill(pid, SIGTERM); waitpid(pid, nullptr, 0); return 1;
    }
    fprintf(stderr, "OK find_last_matching_recording recording_id=%lld\n", (long long)recording_id);

    // Wait for the archive to catch up.
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    int64_t cur = 0;
    while (std::chrono::steady_clock::now() < deadline) {
        EXPECT_OK(aeron_archive_get_recording_position(&cur, archive, recording_id));
        if (cur >= expected_stop) break;
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
    if (cur < expected_stop) {
        fprintf(stderr, "FAIL recording_position cur=%lld expected=%lld\n",
            (long long)cur, (long long)expected_stop);
    } else {
        fprintf(stderr, "OK recording caught up to %lld\n", (long long)cur);
    }

    EXPECT_OK(aeron_archive_stop_recording_subscription(archive, subscription_id));
    fprintf(stderr, "OK stop_recording\n");

    // Replay back into a new subscription.
    std::string replay_channel = "aeron:ipc";
    int32_t replay_stream_id = 4321;

    aeron_async_add_subscription_t *sub_async = nullptr;
    EXPECT_OK(aeron_async_add_subscription(
        &sub_async, aeron, replay_channel.c_str(), replay_stream_id,
        nullptr, nullptr, nullptr, nullptr));
    aeron_subscription_t *replay_sub = nullptr;
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (!replay_sub) {
        int r = aeron_async_add_subscription_poll(&replay_sub, sub_async);
        if (r < 0) { fprintf(stderr, "FAIL sub poll: %s\n", aeron_errmsg()); return 1; }
        if (replay_sub) break;
        if (std::chrono::steady_clock::now() > deadline) {
            fprintf(stderr, "FAIL replay subscription\n"); return 1;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }

    aeron_archive_replay_params_t params;
    EXPECT_OK(aeron_archive_replay_params_init(&params));
    params.position = 0;
    params.length = expected_stop;
    params.file_io_max_length = 64 * 1024;

    EXPECT_OK(aeron_archive_start_replay(
        nullptr, archive, recording_id, replay_channel.c_str(), replay_stream_id, &params));
    fprintf(stderr, "OK start_replay\n");

    // Drain replay subscription.
    FragmentCounts counts;
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (counts.count < payloads.size() && std::chrono::steady_clock::now() < deadline) {
        aeron_subscription_poll(replay_sub, on_fragment, &counts, 16);
        std::this_thread::sleep_for(std::chrono::milliseconds(2));
    }
    fprintf(stderr, "received %zu fragments, total_bytes=%zu\n",
        (size_t)counts.count, (size_t)counts.total_bytes);

    // We expect at least the published message count.
    if ((size_t)counts.count < payloads.size()) {
        fprintf(stderr, "FAIL expected %zu fragments, got %zu\n",
            payloads.size(), (size_t)counts.count);
        kill(pid, SIGTERM); waitpid(pid, nullptr, 0); return 1;
    }

    EXPECT_OK(aeron_archive_close(archive));
    kill(pid, SIGTERM);
    waitpid(pid, nullptr, 0);
    fprintf(stderr, "OK rust_archive_record_replay passed\n");
    return 0;
}
