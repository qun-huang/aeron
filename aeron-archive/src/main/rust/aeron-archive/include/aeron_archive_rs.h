/*
 * Copyright 2024-2026 Aeron contributors.
 * Licensed under the Apache License, Version 2.0.
 *
 * C ABI for the Rust port of aeron-archive (`aeron-archive/src/main/rust`).
 *
 * Link against `libaeron_archive_rs.so` / `libaeron_archive_rs.a` produced
 * by `cargo build --release -p aeron-archive`.
 */

#ifndef AERON_ARCHIVE_RS_H
#define AERON_ARCHIVE_RS_H

#ifdef __cplusplus
extern "C" {
#endif

#include <stddef.h>
#include <stdint.h>

/* Result codes. */
#define AERON_ARCHIVE_RS_OK              0
#define AERON_ARCHIVE_RS_GENERIC_ERROR  -1
#define AERON_ARCHIVE_RS_NULL_POINTER   -2
#define AERON_ARCHIVE_RS_INVALID_UTF8   -3
#define AERON_ARCHIVE_RS_PANIC          -4
#define AERON_ARCHIVE_RS_NOT_FOUND      -5

/* Opaque handles. */
typedef struct CatalogHandle      aeron_archive_rs_catalog_t;
typedef struct MarkFileHandle     aeron_archive_rs_mark_file_t;
typedef struct WriterHandle       aeron_archive_rs_writer_t;
typedef struct ReaderHandle       aeron_archive_rs_reader_t;

/* Errors. */
const char *aeron_archive_rs_get_last_error(void);
void aeron_archive_rs_free_string(char *s);

/* Versioning. */
int32_t aeron_archive_rs_version_major(void);
int32_t aeron_archive_rs_version_minor(void);
int32_t aeron_archive_rs_version_patch(void);

/* Catalog. */
int aeron_archive_rs_catalog_open(
    const char *archive_dir,
    int64_t capacity,
    aeron_archive_rs_catalog_t **out);
int aeron_archive_rs_catalog_close(aeron_archive_rs_catalog_t *handle);
int64_t aeron_archive_rs_catalog_entry_count(const aeron_archive_rs_catalog_t *handle);
int64_t aeron_archive_rs_catalog_next_recording_id(const aeron_archive_rs_catalog_t *handle);
int aeron_archive_rs_catalog_has_recording(
    const aeron_archive_rs_catalog_t *handle,
    int64_t recording_id);
int aeron_archive_rs_catalog_stop_position(
    const aeron_archive_rs_catalog_t *handle,
    int64_t recording_id,
    int64_t *out);

/* MarkFile. */
int aeron_archive_rs_mark_file_open(
    const char *archive_dir,
    aeron_archive_rs_mark_file_t **out);
int aeron_archive_rs_mark_file_close(aeron_archive_rs_mark_file_t *handle);
int64_t aeron_archive_rs_mark_file_activity_timestamp(
    const aeron_archive_rs_mark_file_t *handle);
void aeron_archive_rs_mark_file_set_activity_timestamp(
    const aeron_archive_rs_mark_file_t *handle,
    int64_t value);

/* RecordingWriter. */
int aeron_archive_rs_recording_writer_new(
    int64_t recording_id,
    int64_t start_position,
    int64_t join_position,
    int32_t term_buffer_length,
    int32_t segment_length,
    const char *archive_dir,
    int32_t file_sync_level,
    aeron_archive_rs_writer_t **out);
int aeron_archive_rs_recording_writer_on_block(
    aeron_archive_rs_writer_t *handle,
    const uint8_t *buf,
    size_t offset,
    size_t length,
    int32_t session_id,
    int32_t term_id);
int64_t aeron_archive_rs_recording_writer_position(
    const aeron_archive_rs_writer_t *handle);
int aeron_archive_rs_recording_writer_close(aeron_archive_rs_writer_t *handle);

/* RecordingReader. */
int aeron_archive_rs_recording_reader_open(
    int64_t recording_id,
    const char *archive_dir,
    int64_t start_position,
    int64_t stop_position,
    int64_t replay_position,
    int32_t term_buffer_length,
    int32_t segment_length,
    aeron_archive_rs_reader_t **out);
int aeron_archive_rs_recording_reader_read(
    aeron_archive_rs_reader_t *handle,
    uint8_t *buf,
    size_t capacity,
    int64_t *out_bytes_read);
int aeron_archive_rs_recording_reader_close(aeron_archive_rs_reader_t *handle);

/* Tools. */
int64_t aeron_archive_rs_tool_dump(
    const char *archive_dir,
    char *out_buf,
    size_t out_capacity);

#ifdef __cplusplus
}
#endif

#endif /* AERON_ARCHIVE_RS_H */
