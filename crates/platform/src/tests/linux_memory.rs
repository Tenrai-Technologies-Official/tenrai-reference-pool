use super::*;

#[test]
fn mem_available_is_read_in_bytes() {
    let meminfo =
        "MemTotal:       16318412 kB\nMemFree:          812344 kB\nMemAvailable:    2097152 kB\n";
    assert_eq!(mem_available(meminfo), Some(2 << 30));
    assert_eq!(mem_available("MemTotal: 1 kB\n"), None);
}

#[test]
fn reclaimable_page_cache_counts_as_free() {
    let stat = "anon 1073741824\ninactive_file 536870912\nactive_file 1\n";
    assert_eq!(stat_value(stat, "inactive_file"), 512 << 20);
    assert_eq!(stat_value(stat, "total_inactive_file"), 0);
    assert_eq!(stat_value("inactive_file x\n", "inactive_file"), 0);
}

#[test]
fn a_cgroup_limit_leaves_its_room_and_max_means_none() {
    let dir = std::env::temp_dir().join(format!("tenrai-cgroup-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    fs::write(dir.join("memory.max"), "8589934592\n").unwrap();
    fs::write(dir.join("memory.current"), "7516192768\n").unwrap();
    fs::write(
        dir.join("memory.stat"),
        "anon 6442450944\ninactive_file 1073741824\n",
    )
    .unwrap();
    let room = room_in(&dir, "memory.max", "memory.current", "inactive_file");
    fs::write(dir.join("memory.max"), "max\n").unwrap();
    let unlimited = room_in(&dir, "memory.max", "memory.current", "inactive_file");
    fs::remove_dir_all(&dir).unwrap();
    assert_eq!(room, Some(2 << 30));
    assert_eq!(unlimited, None);
}

#[test]
fn memory_limits_follow_the_controller_and_its_ancestors() {
    let root = std::env::temp_dir().join(format!("tenrai-cgroup-tree-{}", std::process::id()));
    fs::create_dir(&root).unwrap();
    let write = |path: &str, limit: u64, used: u64, legacy: bool| {
        let dir = root.join(path);
        fs::create_dir_all(&dir).unwrap();
        let (maximum, current) = if legacy {
            ("memory.limit_in_bytes", "memory.usage_in_bytes")
        } else {
            ("memory.max", "memory.current")
        };
        fs::write(dir.join(maximum), limit.to_string()).unwrap();
        fs::write(dir.join(current), used.to_string()).unwrap();
    };
    write("memory", 16, 4, true);
    write("memory/group", 8, 6, true);
    write("memory/group/node", 4, 3, true);
    write("group", 8, 6, false);
    write("group/node", 4, 1, false);
    let room = |own| cgroup_room_at(&root, own);
    assert_eq!(room("0::/group/node\n"), Some(2));
    assert_eq!(room("5:memory:/\n"), Some(12));
    assert_eq!(room("5:memory:/group/node\n"), Some(1));
    assert_eq!(room("0::/group/node\n5:memory:/group/node\n"), Some(1));
    assert_eq!(room("5:memory:/../group/node\n"), Some(12));
    fs::write(
        root.join("memory/group/node/memory.stat"),
        "total_inactive_file 2\n",
    )
    .unwrap();
    assert_eq!(room("5:memory:/group/node\n"), Some(2));
    fs::remove_dir_all(&root).unwrap();
}
