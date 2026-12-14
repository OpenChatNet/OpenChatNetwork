//! Free disk space, for the room check a direct transfer makes before it
//! starts (spec 2026-12-12 §4.1 item 2). Platform calls only: no caching
//! crate, so the build stays offline.
use std::path::Path;

/// Room to leave beside a file pulled over the LAN.
pub const DIRECT_SPACE_MARGIN_BYTES: u64 = 64 * 1024 * 1024;

/// Bytes a user without special rights may still write under `dir`;
/// `None` when the file system will not say.
pub fn free_bytes(dir: &Path) -> Option<u64> {
    platform::free_bytes(dir)
}

/// Whether a file of `plain_size` bytes fits under `dir` with the margin
/// (spec §4.1). A file system that will not say does not block the
/// transfer: a full disk shows up as the write error it is. A file that
/// has a half file is asked about with [`has_room_for`].
pub fn has_direct_room(dir: &Path, plain_size: u64) -> bool {
    has_room_for(free_bytes(dir), plain_size, 0)
}

/// Whether a file of `plain_size` bytes fits where `free` bytes are left
/// with the margin, when `on_disk_bytes` of it are in its half file
/// already: only what is still missing is asked for. A file system that
/// will not say (`None`) does not block the transfer.
pub fn has_room_for(free: Option<u64>, plain_size: u64, on_disk_bytes: u64) -> bool {
    let Some(needed) = plain_size.saturating_sub(on_disk_bytes).checked_add(DIRECT_SPACE_MARGIN_BYTES) else {
        return false;
    };
    match free {
        Some(free) => free >= needed,
        None => true,
    }
}

#[cfg(unix)]
mod platform {
    use std::ffi::CString;
    use std::path::Path;

    pub(super) fn free_bytes(dir: &Path) -> Option<u64> {
        let path = CString::new(dir.to_string_lossy().as_bytes()).ok()?;
        // SAFETY: `path` is a valid NUL-terminated string that outlives the
        // call; `stat` points at writable memory of `statvfs`'s own type.
        let mut stat = unsafe { std::mem::zeroed::<libc::statvfs>() };
        let rc = unsafe { libc::statvfs(path.as_ptr(), &mut stat) };
        if rc != 0 || stat.f_frsize == 0 {
            return None;
        }
        Some(stat.f_bavail as u64 * stat.f_frsize as u64)
    }
}

#[cfg(windows)]
mod platform {
    use std::path::Path;

    pub(super) fn free_bytes(dir: &Path) -> Option<u64> {
        use windows_sys::Win32::Storage::FileSystem::GetDiskFreeSpaceExW;
        let wide: Vec<u16> = dir.to_string_lossy().encode_utf16().chain(Some(0)).collect();
        let mut free: u64 = 0;
        // SAFETY: `wide` is NUL-terminated and outlives the call; `free` is
        // a valid, writable `u64`.
        let ok = unsafe {
            GetDiskFreeSpaceExW(wide.as_ptr(), &mut free, std::ptr::null_mut(), std::ptr::null_mut())
        };
        (ok != 0).then_some(free)
    }
}

#[cfg(not(any(unix, windows)))]
mod platform {
    use std::path::Path;

    pub(super) fn free_bytes(_: &Path) -> Option<u64> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_temp_directory_reports_its_free_space_and_the_room_rule_uses_it() {
        let dir = tempfile::tempdir().unwrap();
        let free = free_bytes(dir.path()).expect("a local temp directory answers");
        assert!(free > 0);
        assert!(has_direct_room(dir.path(), 1));
        // More than any disk holds, short of overflowing the addition.
        assert!(!has_direct_room(dir.path(), u64::MAX - DIRECT_SPACE_MARGIN_BYTES - 1));
        // The addition itself would not fit in a u64.
        assert!(!has_direct_room(dir.path(), u64::MAX));
    }

    #[test]
    fn a_half_file_is_not_asked_for_room_twice() {
        let gib = 1u64 << 30;
        let free = Some(2 * gib + gib / 2);
        // A 4 GiB file with 3.5 GiB already in its half file: the rest fits.
        assert!(has_room_for(free, 4 * gib, 3 * gib + gib / 2));
        assert!(!has_room_for(free, 4 * gib, 0), "from nothing the same disk is too small");
        // More on disk than the file is long: only the margin is asked for.
        assert!(has_room_for(Some(DIRECT_SPACE_MARGIN_BYTES), 4 * gib, 5 * gib));
        assert!(!has_room_for(Some(DIRECT_SPACE_MARGIN_BYTES - 1), 1, 1));
        assert!(!has_room_for(Some(u64::MAX), u64::MAX, 0), "the addition would not fit in a u64");
        assert!(has_room_for(None, u64::MAX / 2, 0), "an unknown file system does not block a transfer");
    }

    #[test]
    fn a_directory_that_does_not_exist_is_unknown_not_zero() {
        let missing = std::env::temp_dir().join("ocn-no-such-directory-for-the-room-check");
        assert_eq!(free_bytes(&missing), None);
        assert!(has_direct_room(&missing, 1), "an unknown file system does not block a transfer");
    }
}
