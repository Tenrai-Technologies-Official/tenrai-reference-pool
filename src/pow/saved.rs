//! TenQ datasets a node on this host saved for its restarts, read without changing them.
use sha2::{Digest, Sha256};
use std::{
    fs::File,
    io::{BufReader, Read},
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

const EXTENSION: &str = "tenq";
// The node's file format, byte for byte (tenq_dataset/saved.rs of the node).
const MAGIC: &[u8; 16] = b"TRAI_TENQ_DATA_1";
const HEADER_BYTES: usize = 16 + 48 + 4 + 4 + 8 + 32;
const CHUNK_WORDS: usize = 1 << 20;
/// Disk read rate target. Fast cached reads skip pacing.
const READ_BYTES_PER_SECOND: f64 = 64.0 * 1024.0 * 1024.0;
/// Pause at or above this system-wide I/O pressure.
const PRESSED_FULL_PERCENT: f64 = 25.0;
const PRESSURE_PAUSE: Duration = Duration::from_millis(250);
const LONGEST_WAIT: Duration = Duration::from_secs(120);

fn file(directory: &Path, profile: u32, epoch: u32) -> PathBuf {
    directory.join(format!("epoch-{epoch}-profile-{profile}.{EXTENSION}"))
}

fn header(chain: &[u8; 48], profile: u32, epoch: u32, words: usize, digest: &[u8; 32]) -> Vec<u8> {
    let mut header = Vec::with_capacity(HEADER_BYTES);
    header.extend_from_slice(MAGIC);
    header.extend_from_slice(chain);
    header.extend_from_slice(&profile.to_le_bytes());
    header.extend_from_slice(&epoch.to_le_bytes());
    header.extend_from_slice(&(words as u64).to_le_bytes());
    header.extend_from_slice(digest);
    header
}

/// Whether the node has saved this epoch's dataset yet.
pub(super) fn exists(directory: &Path, profile: u32, epoch: u32) -> bool {
    file(directory, profile, epoch).is_file()
}

/// Reads and verifies the saved dataset header and digest.
pub(super) fn load(
    directory: &Path,
    chain: &[u8; 48],
    profile: u32,
    epoch: u32,
    words: usize,
    should_stop: &impl Fn() -> bool,
) -> Option<Vec<u32>> {
    if should_stop() {
        return None;
    }
    let mut reader =
        BufReader::with_capacity(1 << 22, File::open(file(directory, profile, epoch)).ok()?);
    let mut stored = [0_u8; HEADER_BYTES];
    reader.read_exact(&mut stored).ok()?;
    let digest: [u8; 32] = stored[HEADER_BYTES - 32..].try_into().ok()?;
    if stored[..] != header(chain, profile, epoch, words, &digest)[..] {
        return None;
    }
    let mut dataset = Vec::new();
    dataset.try_reserve_exact(words).ok()?;
    let mut hasher = Sha256::new();
    let mut bytes = vec![0_u8; CHUNK_WORDS.min(words) * 4];
    let mut left = words;
    let mut waited = Duration::ZERO;
    while left > 0 {
        waited += wait_while_pressed(LONGEST_WAIT.saturating_sub(waited), should_stop);
        if should_stop() {
            return None;
        }
        let chunk = &mut bytes[..left.min(CHUNK_WORDS) * 4];
        let started = Instant::now();
        reader.read_exact(chunk).ok()?;
        let paced = Duration::from_secs_f64(chunk.len() as f64 / READ_BYTES_PER_SECOND);
        let took = started.elapsed();
        // Skip pacing for reads at least four times faster than the disk target.
        if took * 4 > paced
            && let Some(rest) = paced.checked_sub(took)
        {
            std::thread::sleep(rest);
        }
        hasher.update(&*chunk);
        dataset.extend(
            chunk
                .as_chunks::<4>()
                .0
                .iter()
                .map(|word| u32::from_le_bytes(*word)),
        );
        left -= chunk.len() / 4;
    }
    if should_stop() || reader.read(&mut [0_u8; 1]).ok()? != 0 {
        return None;
    }
    (hasher.finalize()[..] == digest[..]).then_some(dataset)
}

fn wait_while_pressed(longest: Duration, should_stop: &impl Fn() -> bool) -> Duration {
    let started = Instant::now();
    while started.elapsed() < longest && !should_stop() && pressed() {
        std::thread::sleep(PRESSURE_PAUSE);
    }
    started.elapsed()
}

fn pressed() -> bool {
    pressure_report()
        .and_then(|report| full_share(&report))
        .is_some_and(|share| share >= PRESSED_FULL_PERCENT)
}

#[cfg(not(test))]
fn pressure_report() -> Option<String> {
    std::fs::read_to_string("/proc/pressure/io").ok()
}

/// Tests keep their pace whatever the disk of the machine they run on does.
#[cfg(test)]
const fn pressure_report() -> Option<String> {
    None
}

/// The `full avg10` share of a pressure report.
fn full_share(report: &str) -> Option<f64> {
    report
        .lines()
        .find_map(|line| line.strip_prefix("full "))?
        .split_whitespace()
        .find_map(|field| field.strip_prefix("avg10="))?
        .parse()
        .ok()
}

#[cfg(test)]
#[path = "../tests/pow_saved.rs"]
mod tests;
