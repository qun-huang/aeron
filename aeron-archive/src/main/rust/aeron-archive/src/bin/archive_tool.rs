//! `archive-tool` — command-line companion to the Rust archive port.
//! Mirrors `io.aeron.archive.ArchiveTool` with a simple subcommand router.
//!
//! Usage:
//! ```text
//!   archive-tool <archive-dir> dump
//!   archive-tool <archive-dir> count-entries
//!   archive-tool <archive-dir> pid
//!   archive-tool <archive-dir> mark-file
//!   archive-tool <archive-dir> recording-summary <id>
//! ```

use aeron_archive::archive_tool::{parse_command, run};

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (dir, cmd) = match parse_command(&args) {
        Ok(v) => v,
        Err(e) => {
            eprintln!("{}", e);
            std::process::exit(2);
        }
    };
    match run(&dir, &cmd) {
        Ok(lines) => {
            for line in lines {
                println!("{}", line);
            }
        }
        Err(e) => {
            eprintln!("error: {}", e);
            std::process::exit(1);
        }
    }
}
