/*
 * Verifies the existing C archive client (aeron_archive_c_client) can
 * connect and exchange the control protocol with the Rust archive-server
 * binary. Mirrors what aeron_archive_test.cpp does in its
 * `shouldAsyncConnectToArchive` test, but spawns the Rust binary instead
 * of the Java ArchivingMediaDriver.
 */

#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <unistd.h>
#include <signal.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <fcntl.h>
#include <spawn.h>
#include <chrono>
#include <thread>
#include <string>
#include <vector>

extern "C" {
#include "aeronc.h"
#include "client/aeron_archive.h"
#include "client/aeron_archive_client.h"
#include "client/aeron_archive_context.h"
}

#define EXPECT_EQ(a, b) do { \
    auto _av = (a); auto _bv = (b); \
    if (_av != _bv) { fprintf(stderr, "FAIL line %d: %s != %s (%lld vs %lld) %s\n", \
        __LINE__, #a, #b, (long long)_av, (long long)_bv, aeron_errmsg()); return 1; } \
} while (0)

#define EXPECT_NE(a, b) do { \
    auto _av = (a); auto _bv = (b); \
    if (_av == _bv) { fprintf(stderr, "FAIL line %d: %s == %s\n", __LINE__, #a, #b); return 1; } \
} while (0)

static pid_t spawn_archive_server(
    const char *bin,
    const char *aeron_dir,
    const char *archive_dir,
    const char *control_channel)
{
    extern char **environ;
    char *argv[] = {
        (char *)bin,
        (char *)("-Daeron.dir=" + std::string(aeron_dir)).c_str(),
        (char *)("-Daeron.archive.dir=" + std::string(archive_dir)).c_str(),
        (char *)("-Daeron.archive.mark.file.dir=" + std::string(aeron_dir)).c_str(),
        (char *)("-Daeron.archive.control.channel=" + std::string(control_channel)).c_str(),
        (char *)"-Daeron.archive.control.stream.id=10",
        (char *)"-Daeron.dir.delete.on.start=true",
        (char *)"-Daeron.dir.delete.on.shutdown=true",
        nullptr,
    };
    // Strings above are temporaries; rebuild on the heap.
    std::vector<std::string> args = {
        bin,
        "-Daeron.dir=" + std::string(aeron_dir),
        "-Daeron.archive.dir=" + std::string(archive_dir),
        "-Daeron.archive.mark.file.dir=" + std::string(aeron_dir),
        "-Daeron.archive.control.channel=" + std::string(control_channel),
        "-Daeron.archive.control.stream.id=10",
        "-Daeron.dir.delete.on.start=true",
        "-Daeron.dir.delete.on.shutdown=true",
    };
    std::vector<char *> argv2;
    for (auto &a : args) argv2.push_back(const_cast<char *>(a.c_str()));
    argv2.push_back(nullptr);

    pid_t pid = -1;
    if (posix_spawn(&pid, bin, nullptr, nullptr, argv2.data(), environ) != 0) {
        perror("posix_spawn");
        return -1;
    }
    return pid;
}

static bool await_mark_file(const std::string &mark_path, int timeout_ms)
{
    auto start = std::chrono::steady_clock::now();
    while (true) {
        struct stat st;
        if (stat(mark_path.c_str(), &st) == 0 && st.st_size >= 8 * 1024) {
            return true;
        }
        if (std::chrono::duration_cast<std::chrono::milliseconds>(
                std::chrono::steady_clock::now() - start).count() > timeout_ms) {
            return false;
        }
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
}

int main(int argc, char *argv[])
{
    if (argc < 2) {
        fprintf(stderr, "usage: rust_archive_smoke <archive-server-binary>\n");
        return 2;
    }
    const char *bin = argv[1];

    long long now = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    std::string aeron_dir = "/tmp/rust-archive-c-smoke-" + std::to_string(now);
    std::string archive_dir = aeron_dir + "-archive";
    std::string control_channel = "aeron:ipc?term-length=64k";

    fprintf(stderr, "spawn %s aeron_dir=%s archive_dir=%s\n",
        bin, aeron_dir.c_str(), archive_dir.c_str());
    pid_t pid = spawn_archive_server(bin, aeron_dir.c_str(), archive_dir.c_str(), control_channel.c_str());
    EXPECT_NE(pid, -1);

    std::string mark_path = aeron_dir + "/archive-mark.dat";
    if (!await_mark_file(mark_path, 15000)) {
        kill(pid, SIGTERM);
        waitpid(pid, nullptr, 0);
        fprintf(stderr, "FAIL mark file did not appear\n");
        return 1;
    }
    fprintf(stderr, "OK mark file appeared\n");

    // Set up the C archive client.
    aeron_archive_context_t *ctx = nullptr;
    EXPECT_EQ(0, aeron_archive_context_init(&ctx));
    EXPECT_EQ(0, aeron_archive_context_set_aeron_directory_name(ctx, aeron_dir.c_str()));
    EXPECT_EQ(0, aeron_archive_context_set_control_request_channel(ctx, control_channel.c_str()));
    EXPECT_EQ(0, aeron_archive_context_set_control_request_stream_id(ctx, 10));
    EXPECT_EQ(0, aeron_archive_context_set_control_response_channel(ctx, "aeron:ipc?term-length=64k|alias=cresp"));
    EXPECT_EQ(0, aeron_archive_context_set_control_response_stream_id(ctx, 99));
    EXPECT_EQ(0, aeron_archive_context_set_message_timeout_ns(ctx, 10LL * 1000 * 1000 * 1000)); // 10s

    // Connect.
    aeron_archive_t *archive = nullptr;
    int rc = aeron_archive_connect(&archive, ctx);
    if (rc != 0) {
        fprintf(stderr, "FAIL aeron_archive_connect rc=%d err=%s\n", rc, aeron_errmsg());
        kill(pid, SIGTERM);
        waitpid(pid, nullptr, 0);
        return 1;
    }
    fprintf(stderr, "OK aeron_archive_connect succeeded\n");
    int64_t cs_id = aeron_archive_control_session_id(archive);
    fprintf(stderr, "  control_session_id=%lld\n", (long long)cs_id);
    EXPECT_NE(cs_id, 0);

    // Disconnect.
    EXPECT_EQ(0, aeron_archive_close(archive));

    // Tear down server.
    kill(pid, SIGTERM);
    waitpid(pid, nullptr, 0);
    fprintf(stderr, "OK rust_archive_smoke passed\n");
    return 0;
}
