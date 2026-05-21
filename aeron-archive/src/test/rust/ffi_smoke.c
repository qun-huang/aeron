/*
 * C smoke test for the Rust archive FFI.
 *
 * Compile and run:
 *
 *   cd aeron-archive/src/main/rust
 *   cargo build --release
 *   gcc -I../include -L../target/release \
 *       ../../test/rust/ffi_smoke.c -laeron_archive -o /tmp/ffi_smoke
 *   LD_LIBRARY_PATH=../target/release /tmp/ffi_smoke
 *
 * Exit 0 = ok.
 */

#include "aeron_archive_rs.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

int main(void) {
    char dir_template[] = "/tmp/ffi_smoke_XXXXXX";
    char *dir = mkdtemp(dir_template);
    assert(dir != NULL);

    aeron_archive_rs_catalog_t *catalog = NULL;
    int rc = aeron_archive_rs_catalog_open(dir, 1024 * 1024, &catalog);
    if (rc != AERON_ARCHIVE_RS_OK) {
        const char *err = aeron_archive_rs_get_last_error();
        fprintf(stderr, "catalog open failed: rc=%d err=%s\n", rc, err ? err : "<null>");
        return 1;
    }
    int64_t entries = aeron_archive_rs_catalog_entry_count(catalog);
    if (entries != 0) {
        fprintf(stderr, "expected 0 entries, got %lld\n", (long long)entries);
        return 1;
    }
    int64_t next = aeron_archive_rs_catalog_next_recording_id(catalog);
    if (next != 0) {
        fprintf(stderr, "expected next_recording_id=0, got %lld\n", (long long)next);
        return 1;
    }

    /* Write a small frame via the writer/reader FFI. */
    aeron_archive_rs_writer_t *writer = NULL;
    rc = aeron_archive_rs_recording_writer_new(
        7, 0, 0, 64 * 1024, 256 * 1024, dir, 0, &writer);
    assert(rc == 0);

    /* 32 byte aeron-style header + 32 byte payload. */
    unsigned char frame[64] = {0};
    int32_t len = 64;
    memcpy(&frame[0], &len, 4);
    frame[4] = 1;       /* version */
    frame[5] = 0xC0u;   /* flags */
    frame[6] = 1;       /* type=DATA */
    frame[7] = 0;
    int32_t session_id = 0;
    memcpy(&frame[8], &session_id, 4);
    rc = aeron_archive_rs_recording_writer_on_block(writer, frame, 0, 64, 0, 0);
    assert(rc == 0);
    int64_t pos = aeron_archive_rs_recording_writer_position(writer);
    assert(pos == 64);
    rc = aeron_archive_rs_recording_writer_close(writer);
    assert(rc == 0);

    aeron_archive_rs_reader_t *reader = NULL;
    rc = aeron_archive_rs_recording_reader_open(
        7, dir, 0, pos, 0, 64 * 1024, 256 * 1024, &reader);
    assert(rc == 0);
    unsigned char outbuf[64] = {0};
    int64_t bytes = 0;
    rc = aeron_archive_rs_recording_reader_read(reader, outbuf, sizeof(outbuf), &bytes);
    assert(rc == 0);
    assert(bytes == 64);
    if (memcmp(frame, outbuf, 64) != 0) {
        fprintf(stderr, "round-trip bytes differ\n");
        return 1;
    }
    aeron_archive_rs_recording_reader_close(reader);

    /* Tool dump. */
    char dump[4096] = {0};
    int64_t dn = aeron_archive_rs_tool_dump(dir, dump, sizeof(dump));
    if (dn <= 0) {
        fprintf(stderr, "tool_dump returned %lld\n", (long long)dn);
        return 1;
    }

    aeron_archive_rs_catalog_close(catalog);

    printf("OK: version %d.%d.%d, entries=0, round-trip 64 bytes ok\n",
        aeron_archive_rs_version_major(),
        aeron_archive_rs_version_minor(),
        aeron_archive_rs_version_patch());
    return 0;
}
