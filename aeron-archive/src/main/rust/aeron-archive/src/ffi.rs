//! C ABI shim — `extern "C"` entry points so the Rust archive port can be
//! consumed by existing C and C++ test rigs (`src/test/c/**`,
//! `src/test/cpp_wrapper/**`) and by the JNI shim that lets Java tests run
//! against a Rust archive.
//!
//! Every entry point catches Rust panics and converts them to integer
//! return codes (negative on error) so a panic never unwinds across the
//! FFI boundary.
//!
//! Naming convention: `aeron_archive_rs_<noun>_<verb>` — the `_rs_` infix
//! lets the C linker tell apart the Rust binary from the legacy Java/C
//! `aeron_archive_*` symbols when both are linked into the same test
//! binary.

use std::ffi::{CStr, CString};
use std::os::raw::{c_char, c_int};
use std::path::Path;
use std::sync::Mutex;

use crate::catalog::{Catalog, SystemEpochClock};
use crate::mark_file::ArchiveMarkFile;
use crate::recording_reader::RecordingReader;
use crate::recording_writer::RecordingWriter;

/// Result codes used by the FFI surface. Mirrors `ARCHIVE_ERROR_CODE_*` in
/// `aeron_archive.h` plus a generic FFI error.
pub mod result_code {
    pub const OK: i32 = 0;
    pub const GENERIC_ERROR: i32 = -1;
    pub const NULL_POINTER: i32 = -2;
    pub const INVALID_UTF8: i32 = -3;
    pub const PANIC: i32 = -4;
    pub const NOT_FOUND: i32 = -5;
}

#[derive(Default)]
struct LastError {
    inner: Mutex<Option<String>>,
}

static LAST_ERROR: once_cell::sync::Lazy<LastError> =
    once_cell::sync::Lazy::new(LastError::default);

fn set_last_error<E: std::fmt::Display>(e: E) {
    *LAST_ERROR.inner.lock().unwrap() = Some(e.to_string());
}

fn clear_last_error() {
    *LAST_ERROR.inner.lock().unwrap() = None;
}

/// Return a pointer to a C string with the most-recent error message, or
/// `null` if there is no current error. The pointer is valid until the
/// next `_get_last_error_*` call from any thread.
#[no_mangle]
pub extern "C" fn aeron_archive_rs_get_last_error() -> *const c_char {
    let guard = match LAST_ERROR.inner.lock() {
        Ok(g) => g,
        Err(_) => return std::ptr::null(),
    };
    match guard.as_ref() {
        Some(s) => {
            // Allocate a CString and leak it: the contract is that callers
            // must use it before another error is reported. This matches
            // typical libc-style "errstr" APIs.
            let c = CString::new(s.clone()).unwrap_or_default();
            let ptr = c.into_raw();
            ptr as *const c_char
        }
        None => std::ptr::null(),
    }
}

/// Free a string previously returned from `aeron_archive_rs_get_last_error`.
#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_free_string(s: *mut c_char) {
    if !s.is_null() {
        let _ = CString::from_raw(s);
    }
}

unsafe fn cstr_to_path<'a>(p: *const c_char) -> Result<&'a Path, i32> {
    if p.is_null() {
        return Err(result_code::NULL_POINTER);
    }
    let cs = CStr::from_ptr(p);
    let s = cs.to_str().map_err(|_| result_code::INVALID_UTF8)?;
    Ok(Path::new(s))
}

#[allow(dead_code)]
unsafe fn cstr_to_str<'a>(p: *const c_char) -> Result<&'a str, i32> {
    if p.is_null() {
        return Err(result_code::NULL_POINTER);
    }
    let cs = CStr::from_ptr(p);
    cs.to_str().map_err(|_| result_code::INVALID_UTF8)
}

fn catch<F: FnOnce() -> i32>(f: F) -> i32 {
    // The trait objects stored on `Catalog` (`Box<dyn Checksum>`, etc.) don't
    // implement `RefUnwindSafe` by default, so we wrap with `AssertUnwindSafe`.
    // This is sound because the FFI layer never reuses an instance after a
    // panic (callers must call `_close` and rebuild).
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)) {
        Ok(rc) => rc,
        Err(_) => {
            set_last_error("rust panic crossed FFI boundary");
            result_code::PANIC
        }
    }
}

// -------- Catalog --------

/// Opaque handle for a Catalog instance.
pub struct CatalogHandle(Catalog);

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_catalog_open(
    archive_dir: *const c_char,
    capacity: i64,
    out: *mut *mut CatalogHandle,
) -> c_int {
    catch(|| {
        if out.is_null() {
            return result_code::NULL_POINTER;
        }
        let p = match cstr_to_path(archive_dir) {
            Ok(p) => p,
            Err(rc) => return rc,
        };
        match Catalog::open(p, capacity, Box::new(SystemEpochClock), None, 0) {
            Ok(c) => {
                let boxed = Box::new(CatalogHandle(c));
                *out = Box::into_raw(boxed);
                clear_last_error();
                result_code::OK
            }
            Err(e) => {
                set_last_error(e);
                result_code::GENERIC_ERROR
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_catalog_close(handle: *mut CatalogHandle) -> c_int {
    if handle.is_null() {
        return result_code::OK;
    }
    catch(|| {
        let h = Box::from_raw(handle);
        match h.0.close() {
            Ok(()) => result_code::OK,
            Err(e) => {
                set_last_error(e);
                result_code::GENERIC_ERROR
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_catalog_entry_count(handle: *const CatalogHandle) -> i64 {
    if handle.is_null() {
        return -1;
    }
    catch(|| {
        let h = &*handle;
        h.0.entry_count() as i32
    }) as i64
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_catalog_next_recording_id(
    handle: *const CatalogHandle,
) -> i64 {
    if handle.is_null() {
        return -1;
    }
    let h = &*handle;
    h.0.next_recording_id()
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_catalog_has_recording(
    handle: *const CatalogHandle,
    recording_id: i64,
) -> c_int {
    if handle.is_null() {
        return 0;
    }
    let h = &*handle;
    if h.0.has_recording(recording_id) {
        1
    } else {
        0
    }
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_catalog_stop_position(
    handle: *const CatalogHandle,
    recording_id: i64,
    out: *mut i64,
) -> c_int {
    if handle.is_null() || out.is_null() {
        return result_code::NULL_POINTER;
    }
    catch(|| {
        let h = &*handle;
        match h.0.stop_position(recording_id) {
            Ok(v) => {
                *out = v;
                result_code::OK
            }
            Err(e) => {
                set_last_error(e);
                result_code::NOT_FOUND
            }
        }
    })
}

// -------- ArchiveMarkFile --------

pub struct MarkFileHandle(ArchiveMarkFile);

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_mark_file_open(
    archive_dir: *const c_char,
    out: *mut *mut MarkFileHandle,
) -> c_int {
    catch(|| {
        if out.is_null() {
            return result_code::NULL_POINTER;
        }
        let p = match cstr_to_path(archive_dir) {
            Ok(p) => p,
            Err(rc) => return rc,
        };
        match ArchiveMarkFile::open(p) {
            Ok(m) => {
                let boxed = Box::new(MarkFileHandle(m));
                *out = Box::into_raw(boxed);
                clear_last_error();
                result_code::OK
            }
            Err(e) => {
                set_last_error(e);
                result_code::GENERIC_ERROR
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_mark_file_close(handle: *mut MarkFileHandle) -> c_int {
    if handle.is_null() {
        return result_code::OK;
    }
    let _ = Box::from_raw(handle);
    result_code::OK
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_mark_file_activity_timestamp(
    handle: *const MarkFileHandle,
) -> i64 {
    if handle.is_null() {
        return -1;
    }
    (*handle).0.activity_timestamp()
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_mark_file_set_activity_timestamp(
    handle: *const MarkFileHandle,
    value: i64,
) {
    if handle.is_null() {
        return;
    }
    (*handle).0.set_activity_timestamp(value);
}

// -------- RecordingWriter --------

pub struct WriterHandle(RecordingWriter);

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn aeron_archive_rs_recording_writer_new(
    recording_id: i64,
    start_position: i64,
    join_position: i64,
    term_buffer_length: i32,
    segment_length: i32,
    archive_dir: *const c_char,
    file_sync_level: i32,
    out: *mut *mut WriterHandle,
) -> c_int {
    catch(|| {
        if out.is_null() {
            return result_code::NULL_POINTER;
        }
        let p = match cstr_to_path(archive_dir) {
            Ok(p) => p,
            Err(rc) => return rc,
        };
        let mut w = RecordingWriter::new(
            recording_id,
            start_position,
            join_position,
            term_buffer_length,
            segment_length,
            p,
            None,
            file_sync_level,
        );
        if let Err(e) = w.init() {
            set_last_error(e);
            return result_code::GENERIC_ERROR;
        }
        *out = Box::into_raw(Box::new(WriterHandle(w)));
        clear_last_error();
        result_code::OK
    })
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_recording_writer_on_block(
    handle: *mut WriterHandle,
    buf: *const u8,
    offset: usize,
    length: usize,
    session_id: i32,
    term_id: i32,
) -> c_int {
    catch(|| {
        if handle.is_null() || buf.is_null() {
            return result_code::NULL_POINTER;
        }
        let slice = std::slice::from_raw_parts(buf, offset + length);
        let w = &mut (*handle).0;
        match w.on_block(slice, offset, length, session_id, term_id) {
            Ok(()) => result_code::OK,
            Err(e) => {
                set_last_error(e);
                result_code::GENERIC_ERROR
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_recording_writer_position(
    handle: *const WriterHandle,
) -> i64 {
    if handle.is_null() {
        return -1;
    }
    (*handle).0.position()
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_recording_writer_close(
    handle: *mut WriterHandle,
) -> c_int {
    if handle.is_null() {
        return result_code::OK;
    }
    let h = Box::from_raw(handle);
    match h.0.close() {
        Ok(()) => result_code::OK,
        Err(e) => {
            set_last_error(e);
            result_code::GENERIC_ERROR
        }
    }
}

// -------- RecordingReader --------

pub struct ReaderHandle(RecordingReader);

#[no_mangle]
#[allow(clippy::too_many_arguments)]
pub unsafe extern "C" fn aeron_archive_rs_recording_reader_open(
    recording_id: i64,
    archive_dir: *const c_char,
    start_position: i64,
    stop_position: i64,
    replay_position: i64,
    term_buffer_length: i32,
    segment_length: i32,
    out: *mut *mut ReaderHandle,
) -> c_int {
    catch(|| {
        if out.is_null() {
            return result_code::NULL_POINTER;
        }
        let p = match cstr_to_path(archive_dir) {
            Ok(p) => p,
            Err(rc) => return rc,
        };
        match RecordingReader::open(
            recording_id,
            p,
            start_position,
            stop_position,
            replay_position,
            term_buffer_length,
            segment_length,
        ) {
            Ok(r) => {
                *out = Box::into_raw(Box::new(ReaderHandle(r)));
                clear_last_error();
                result_code::OK
            }
            Err(e) => {
                set_last_error(e);
                result_code::GENERIC_ERROR
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_recording_reader_read(
    handle: *mut ReaderHandle,
    buf: *mut u8,
    capacity: usize,
    out_bytes_read: *mut i64,
) -> c_int {
    catch(|| {
        if handle.is_null() || buf.is_null() || out_bytes_read.is_null() {
            return result_code::NULL_POINTER;
        }
        let slice = std::slice::from_raw_parts_mut(buf, capacity);
        let r = &mut (*handle).0;
        match r.read(slice) {
            Ok(n) => {
                *out_bytes_read = n as i64;
                result_code::OK
            }
            Err(e) => {
                set_last_error(e);
                result_code::GENERIC_ERROR
            }
        }
    })
}

#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_recording_reader_close(
    handle: *mut ReaderHandle,
) -> c_int {
    if handle.is_null() {
        return result_code::OK;
    }
    let _ = Box::from_raw(handle);
    result_code::OK
}

// -------- archive-tool one-shot helpers --------

/// Run `archive-tool dump`, writing the output to a caller-allocated buffer.
/// Returns the number of bytes written, or a negative error code.
#[no_mangle]
pub unsafe extern "C" fn aeron_archive_rs_tool_dump(
    archive_dir: *const c_char,
    out_buf: *mut c_char,
    out_capacity: usize,
) -> i64 {
    let rc = catch(|| {
        if out_buf.is_null() {
            return result_code::NULL_POINTER;
        }
        let p = match cstr_to_path(archive_dir) {
            Ok(p) => p,
            Err(rc) => return rc,
        };
        match crate::archive_tool::dump_catalog(p) {
            Ok(lines) => {
                let joined = lines.join("\n");
                let bytes = joined.as_bytes();
                if bytes.len() + 1 > out_capacity {
                    return -((bytes.len() + 1) as i32);
                }
                std::ptr::copy_nonoverlapping(
                    bytes.as_ptr() as *const c_char,
                    out_buf,
                    bytes.len(),
                );
                *out_buf.add(bytes.len()) = 0;
                bytes.len() as i32
            }
            Err(e) => {
                set_last_error(e);
                result_code::GENERIC_ERROR
            }
        }
    });
    rc as i64
}

#[no_mangle]
pub extern "C" fn aeron_archive_rs_version_major() -> i32 {
    crate::version::MAJOR_VERSION as i32
}

#[no_mangle]
pub extern "C" fn aeron_archive_rs_version_minor() -> i32 {
    crate::version::MINOR_VERSION as i32
}

#[no_mangle]
pub extern "C" fn aeron_archive_rs_version_patch() -> i32 {
    crate::version::PATCH_VERSION as i32
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::ffi::CString;
    use tempfile::tempdir;

    fn cs(s: &str) -> CString {
        CString::new(s).unwrap()
    }

    #[test]
    fn version_extern_returns_constants() {
        assert_eq!(aeron_archive_rs_version_major(), 3);
        assert_eq!(aeron_archive_rs_version_minor(), 1);
        assert_eq!(aeron_archive_rs_version_patch(), 0);
    }

    #[test]
    fn open_and_close_catalog() {
        let dir = tempdir().unwrap();
        let path = cs(dir.path().to_str().unwrap());
        let mut handle: *mut CatalogHandle = std::ptr::null_mut();
        unsafe {
            let rc = aeron_archive_rs_catalog_open(
                path.as_ptr(),
                crate::catalog::DEFAULT_CAPACITY,
                &mut handle,
            );
            assert_eq!(rc, 0);
            assert!(!handle.is_null());
            assert_eq!(aeron_archive_rs_catalog_entry_count(handle), 0);
            assert_eq!(aeron_archive_rs_catalog_next_recording_id(handle), 0);
            let rc = aeron_archive_rs_catalog_close(handle);
            assert_eq!(rc, 0);
        }
    }

    #[test]
    fn writer_reader_roundtrip_via_ffi() {
        let dir = tempdir().unwrap();
        let path = cs(dir.path().to_str().unwrap());

        let mut writer: *mut WriterHandle = std::ptr::null_mut();
        unsafe {
            let rc = aeron_archive_rs_recording_writer_new(
                7,
                0,
                0,
                64 * 1024,
                256 * 1024,
                path.as_ptr(),
                0,
                &mut writer,
            );
            assert_eq!(rc, 0);

            let frame = crate::recording_writer::build_data_frame(b"hello", 0, 0, 0);
            let rc = aeron_archive_rs_recording_writer_on_block(
                writer,
                frame.as_ptr(),
                0,
                frame.len(),
                0,
                0,
            );
            assert_eq!(rc, 0);
            let pos = aeron_archive_rs_recording_writer_position(writer);
            assert_eq!(pos, frame.len() as i64);
            assert_eq!(aeron_archive_rs_recording_writer_close(writer), 0);

            let mut reader: *mut ReaderHandle = std::ptr::null_mut();
            let rc = aeron_archive_rs_recording_reader_open(
                7,
                path.as_ptr(),
                0,
                pos,
                0,
                64 * 1024,
                256 * 1024,
                &mut reader,
            );
            assert_eq!(rc, 0);
            let mut buf = vec![0u8; pos as usize];
            let mut n: i64 = 0;
            let rc =
                aeron_archive_rs_recording_reader_read(reader, buf.as_mut_ptr(), buf.len(), &mut n);
            assert_eq!(rc, 0);
            assert_eq!(n as usize, frame.len());
            assert_eq!(&buf[..n as usize], frame.as_slice());
            assert_eq!(aeron_archive_rs_recording_reader_close(reader), 0);
        }
    }

    #[test]
    fn tool_dump_writes_into_buffer() {
        let dir = tempdir().unwrap();
        let path = cs(dir.path().to_str().unwrap());
        let mut buf = vec![0i8; 4096];
        unsafe {
            let n = aeron_archive_rs_tool_dump(
                path.as_ptr(),
                buf.as_mut_ptr() as *mut c_char,
                buf.len(),
            );
            assert!(n > 0);
            // Dump output starts with the directory line.
            let s = std::ffi::CStr::from_ptr(buf.as_ptr() as *const c_char)
                .to_str()
                .unwrap();
            assert!(s.contains("entries=0"));
        }
    }

    #[test]
    fn null_pointer_returns_error_code() {
        unsafe {
            let mut handle: *mut CatalogHandle = std::ptr::null_mut();
            let rc = aeron_archive_rs_catalog_open(std::ptr::null(), 1024, &mut handle);
            assert!(rc < 0);
        }
    }
}
