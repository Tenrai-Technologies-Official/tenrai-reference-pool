use std::io;
use windows_sys::Win32::System::SystemInformation::{GlobalMemoryStatusEx, MEMORYSTATUSEX};

pub(super) fn available_memory_bytes() -> io::Result<u64> {
    let mut status = MEMORYSTATUSEX {
        dwLength: size_of::<MEMORYSTATUSEX>() as u32,
        dwMemoryLoad: 0,
        ullTotalPhys: 0,
        ullAvailPhys: 0,
        ullTotalPageFile: 0,
        ullAvailPageFile: 0,
        ullTotalVirtual: 0,
        ullAvailVirtual: 0,
        ullAvailExtendedVirtual: 0,
    };
    if unsafe { GlobalMemoryStatusEx(&mut status) } == 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(allocation_headroom(
        status.ullAvailPhys,
        status.ullAvailPageFile,
    ))
}

fn allocation_headroom(physical: u64, commit: u64) -> u64 {
    physical.min(commit)
}

#[cfg(test)]
mod tests {
    use super::allocation_headroom;

    #[test]
    fn memory_allocations_respect_physical_and_commit_limits() {
        let gib = 1_u64 << 30;
        assert_eq!(allocation_headroom(6 * gib, gib), gib);
        assert_eq!(allocation_headroom(2 * gib, 8 * gib), 2 * gib);
        assert_eq!(allocation_headroom(6 * gib, 0), 0);
    }
}
