//! Starting and awaiting the writeback of part of a file: Linux's
//! `sync_file_range`, which neither std nor rustix wraps.
//!
//! A sync of a file with many megabytes dirty hands them to the device at
//! once, and another file's sync on that device waits behind them. A
//! caller that sends them a piece at a time leaves room between the pieces.
//!
//! **Nothing here makes anything durable.** The kernel may write a dirty
//! page at any time, and this only says which and when: neither the
//! device's cache nor the file's metadata is flushed. Durability still
//! takes a sync of the file.
//!
//! **An error is told once.** The kernel marks a writeback error as seen on
//! the open file that asked, and a later `sync_data` on it then succeeds
//! over bytes that never reached the device. A caller told of one has to
//! fail whatever it was making durable, and every sync after it.
//!
//! This is the workspace's one crate with unsafe code: a foreign call that
//! takes an open descriptor and integers, and touches no memory of ours.
#![deny(unsafe_code)]
#![warn(missing_docs)]

use std::fs::File;
use std::io;
use std::ops::Range;

/// Whether this system and `file`'s file system take the calls. Asks with
/// no flags, which writes nothing, waits for nothing and reports no
/// writeback error, so whatever [`start`] or [`wait`] returns afterwards is
/// one.
pub fn supported(file: &File) -> bool {
    cfg!(target_os = "linux") && sys::sync_file_range(file, 0..1, 0).is_ok()
}

/// Hand the dirty pages of `range` to the device, without waiting for them.
///
/// # Errors
/// What the kernel met writing them (module docs).
pub fn start(file: &File, range: Range<u64>) -> io::Result<()> {
    sys::sync_file_range(file, range, sys::WRITE)
}

/// Wait for the pages of `range` that are on their way to the device.
///
/// # Errors
/// A writeback error of `file` it has not been told of, in `range` or
/// anywhere else (module docs).
pub fn wait(file: &File, range: Range<u64>) -> io::Result<()> {
    sys::sync_file_range(file, range, sys::WAIT_BEFORE)
}

#[cfg(target_os = "linux")]
mod sys {
    use std::fs::File;
    use std::io;
    use std::ops::Range;
    use std::os::fd::AsRawFd;

    pub const WRITE: u32 = libc::SYNC_FILE_RANGE_WRITE;
    pub const WAIT_BEFORE: u32 = libc::SYNC_FILE_RANGE_WAIT_BEFORE;

    pub fn sync_file_range(file: &File, range: Range<u64>, flags: u32) -> io::Result<()> {
        // A length of zero would mean "to the end of the file".
        if range.is_empty() {
            return Ok(());
        }
        let signed = |n: u64| i64::try_from(n).map_err(|_| io::ErrorKind::InvalidInput);
        let (from, len) = (signed(range.start)?, signed(range.end - range.start)?);
        // SAFETY: the call reads its four integers and no memory of this
        // process, and `file` keeps the descriptor open across it.
        #[allow(unsafe_code)]
        let code = unsafe { libc::sync_file_range(file.as_raw_fd(), from, len, flags) };
        if code == 0 {
            Ok(())
        } else {
            Err(io::Error::last_os_error())
        }
    }
}

#[cfg(not(target_os = "linux"))]
mod sys {
    use std::fs::File;
    use std::io;
    use std::ops::Range;

    pub const WRITE: u32 = 0;
    pub const WAIT_BEFORE: u32 = 0;

    pub fn sync_file_range(_: &File, _: Range<u64>, _: u32) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use std::io::{Read, Seek, SeekFrom, Write};

    #[test]
    fn a_files_ranges_are_written_and_awaited() {
        let mut file = tempfile::tempfile().unwrap();
        assert!(supported(&file));
        file.write_all(&[7; 20_000]).unwrap();
        start(&file, 0..8192).unwrap();
        wait(&file, 0..8192).unwrap();
        // Nothing to do, and not the whole file.
        start(&file, 5..5).unwrap();
        // Past the end is no error.
        start(&file, 8192..1 << 40).unwrap();
        wait(&file, 0..1 << 40).unwrap();
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut back = Vec::new();
        file.read_to_end(&mut back).unwrap();
        assert_eq!(back, [7; 20_000]);
    }

    #[test]
    fn what_the_kernel_refuses_is_an_error() {
        let (reader, _writer) = io::pipe().unwrap();
        let pipe = File::from(std::os::fd::OwnedFd::from(reader));
        assert!(!supported(&pipe));
        assert!(start(&pipe, 0..1).is_err());
        assert!(wait(&pipe, 0..1).is_err());
        let file = tempfile::tempfile().unwrap();
        assert!(start(&file, u64::MAX - 1..u64::MAX).is_err());
    }
}
