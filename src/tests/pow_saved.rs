use super::*;
use crate::pow::{Hasher, tenq};
use std::fs;

const CHAIN: [u8; 48] = [7; 48];

fn directory(name: &str) -> PathBuf {
    let directory = crate::test_support::temp_path(name);
    let _ = fs::remove_dir_all(&directory);
    fs::create_dir_all(&directory).unwrap();
    directory
}

fn node_file(directory: &Path, chain: &[u8; 48], profile: u32, epoch: u32, dataset: &[u32]) {
    let bytes = dataset
        .iter()
        .flat_map(|word| word.to_le_bytes())
        .collect::<Vec<_>>();
    let digest: [u8; 32] = Sha256::digest(&bytes).into();
    let mut contents = header(chain, profile, epoch, dataset.len(), &digest);
    contents.extend_from_slice(&bytes);
    fs::write(file(directory, profile, epoch), contents).unwrap();
}

/// Names, sizes and modification times of everything in `directory`.
fn listing(directory: &Path) -> Vec<(PathBuf, u64, std::time::SystemTime)> {
    let mut entries = fs::read_dir(directory)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let metadata = entry.metadata().unwrap();
            (entry.path(), metadata.len(), metadata.modified().unwrap())
        })
        .collect::<Vec<_>>();
    entries.sort();
    entries
}

#[test]
fn a_node_dataset_loads_only_for_its_own_chain_profile_epoch_length_and_bytes() {
    let directory = directory("tenq-node-roundtrip");
    let dataset = (0..3 * CHUNK_WORDS as u32 / 2).collect::<Vec<_>>();
    assert!(!exists(&directory, 9, 4));
    node_file(&directory, &CHAIN, 9, 4, &dataset);
    assert!(exists(&directory, 9, 4));
    let before = listing(&directory);
    let running = || false;
    assert_eq!(
        load(&directory, &CHAIN, 9, 4, dataset.len(), &running),
        Some(dataset.clone())
    );
    assert_eq!(
        load(&directory, &[8; 48], 9, 4, dataset.len(), &running),
        None
    );
    assert_eq!(
        load(&directory, &CHAIN, 10, 4, dataset.len(), &running),
        None
    );
    assert_eq!(
        load(&directory, &CHAIN, 9, 5, dataset.len(), &running),
        None
    );
    assert_eq!(
        load(&directory, &CHAIN, 9, 4, dataset.len() - 1, &running),
        None
    );
    let checks = std::cell::Cell::new(0);
    let stop = || {
        checks.set(checks.get() + 1);
        checks.get() >= 4
    };
    assert_eq!(load(&directory, &CHAIN, 9, 4, dataset.len(), &stop), None);
    assert_eq!(checks.get(), 5);
    assert_eq!(listing(&directory), before, "reading writes nothing");
    let path = file(&directory, 9, 4);
    let mut bytes = fs::read(&path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 1;
    fs::write(&path, &bytes).unwrap();
    assert_eq!(
        load(&directory, &CHAIN, 9, 4, dataset.len(), &running),
        None,
        "one changed bit"
    );
    bytes[last] ^= 1;
    bytes.push(0);
    fs::write(&path, bytes).unwrap();
    assert_eq!(
        load(&directory, &CHAIN, 9, 4, dataset.len(), &running),
        None,
        "a trailing byte"
    );
    fs::remove_dir_all(&directory).unwrap();
}

#[test]
fn a_hasher_takes_the_node_dataset_and_builds_one_its_cache_does_not_confirm() {
    let directory = directory("tenq-node-hasher");
    let profile = tenq::PROFILE_TEST;
    let mut built = Hasher::light(profile, CHAIN, 1).unwrap();
    built.add_dataset(2).unwrap();
    node_file(
        &directory,
        &CHAIN,
        profile,
        1,
        built.dataset.as_deref().unwrap(),
    );

    let mut restarted = Hasher::light(profile, CHAIN, 1).unwrap();
    assert!(
        !restarted
            .add_dataset_until(2, Some(&directory), || true)
            .unwrap()
    );
    assert!(!restarted.is_full());
    assert!(
        restarted
            .add_dataset_until(2, Some(directory.as_path()), || false)
            .unwrap(),
        "saved dataset accepted"
    );
    assert_eq!(restarted.dataset, built.dataset);

    // The digest matches the file, but the dataset came from epoch 2.
    let mut other = Hasher::light(profile, CHAIN, 2).unwrap();
    other.add_dataset(2).unwrap();
    node_file(
        &directory,
        &CHAIN,
        profile,
        1,
        other.dataset.as_deref().unwrap(),
    );
    let foreign = listing(&directory);
    let mut checked = Hasher::light(profile, CHAIN, 1).unwrap();
    assert!(
        checked
            .add_dataset_until(2, Some(directory.as_path()), || false)
            .unwrap()
    );
    assert_eq!(checked.dataset, built.dataset);
    assert_eq!(
        listing(&directory),
        foreign,
        "the node's file stays as it was"
    );
    fs::remove_dir_all(&directory).unwrap();
}

#[test]
fn the_pressure_report_gives_its_full_share() {
    let report = "some avg10=31.20 avg60=30.10 avg300=29.00 total=1\nfull avg10=27.50 avg60=26.00 avg300=25.10 total=1\n";
    assert_eq!(full_share(report), Some(27.5));
    assert_eq!(
        full_share("some avg10=1.00 avg60=1.00 avg300=1.00 total=1\n"),
        None
    );
    assert!(!pressed(), "tests never wait on the machine's disk");
}
