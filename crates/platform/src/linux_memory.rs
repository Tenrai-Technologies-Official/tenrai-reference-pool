use std::{
    fs, io,
    path::{Component, Path},
};

const CGROUP_ROOT: &str = "/sys/fs/cgroup";

pub(super) fn available_memory_bytes() -> io::Result<u64> {
    let system = mem_available(&fs::read_to_string("/proc/meminfo")?)
        .ok_or_else(|| io::Error::other("/proc/meminfo has no MemAvailable value"))?;
    let limited = fs::read_to_string("/proc/self/cgroup")
        .ok()
        .and_then(|own| cgroup_room(&own));
    Ok(limited.map_or(system, |room| room.min(system)))
}

fn mem_available(meminfo: &str) -> Option<u64> {
    let kib = meminfo
        .lines()
        .find_map(|line| line.strip_prefix("MemAvailable:"))?
        .trim()
        .strip_suffix("kB")?
        .trim()
        .parse::<u64>()
        .ok()?;
    kib.checked_mul(1024)
}

/// Room under the memory limits of this process's cgroup and its parents, as in a container.
fn cgroup_room(own: &str) -> Option<u64> {
    cgroup_room_at(Path::new(CGROUP_ROOT), own)
}

fn cgroup_room_at(root: &Path, own: &str) -> Option<u64> {
    // On hybrid hosts the memory controller can still belong to v1.
    let legacy = own.lines().find_map(|line| {
        let (_, rest) = line.split_once(':')?;
        let (controllers, path) = rest.split_once(':')?;
        controllers
            .split(',')
            .any(|name| name == "memory")
            .then_some(path)
    });
    let unified = own.lines().find_map(|line| line.strip_prefix("0::"));
    let (base, path, limit, usage, cache) = match (legacy, unified) {
        (None, Some(path)) => (
            root.to_owned(),
            path,
            "memory.max",
            "memory.current",
            "inactive_file",
        ),
        (legacy, _) => (
            root.join("memory"),
            legacy.unwrap_or("/"),
            "memory.limit_in_bytes",
            "memory.usage_in_bytes",
            "total_inactive_file",
        ),
    };
    let mut dir = base.clone();
    for component in Path::new(path.trim_start_matches('/')).components() {
        let Component::Normal(name) = component else {
            return room_in(&base, limit, usage, cache);
        };
        dir.push(name);
    }
    let mut least = None;
    loop {
        if let Some(room) = room_in(&dir, limit, usage, cache) {
            least = Some(least.map_or(room, |least: u64| least.min(room)));
        }
        if dir == base || !dir.pop() {
            return least;
        }
    }
}

/// None without a limit, which cgroup v2 writes as "max"; page cache the kernel can drop counts as free.
fn room_in(dir: &Path, limit: &str, usage: &str, reclaimable: &str) -> Option<u64> {
    let read = |name: &str| fs::read_to_string(dir.join(name)).ok();
    let limit = read(limit)?.trim().parse::<u64>().ok()?;
    let used = read(usage)?.trim().parse::<u64>().ok()?;
    let cache = stat_value(&read("memory.stat").unwrap_or_default(), reclaimable);
    Some(limit.saturating_sub(used.saturating_sub(cache)))
}

fn stat_value(stat: &str, name: &str) -> u64 {
    stat.lines()
        .filter_map(|line| line.split_once(' '))
        .find(|(key, _)| *key == name)
        .and_then(|(_, value)| value.trim().parse().ok())
        .unwrap_or(0)
}

#[cfg(test)]
#[path = "tests/linux_memory.rs"]
mod tests;
