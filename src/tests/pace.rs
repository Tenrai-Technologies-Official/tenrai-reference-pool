use super::*;

fn steady(pace: &mut Pace, start: Instant, seconds: u64, weight: u64) {
    for second in 1..=seconds {
        pace.record(start + Duration::from_secs(second), weight);
    }
}

#[test]
fn steady_shares_give_their_hashrate() {
    let start = Instant::now();
    let mut pace = Pace::new(start);
    steady(&mut pace, start, 600, 1_000_000);
    let rate = pace.hashrate(start + Duration::from_secs(600));
    assert!((rate - 1_000_000.0).abs() < 20_000.0, "{rate}");
}

#[test]
fn a_young_session_is_not_underestimated() {
    let start = Instant::now();
    let mut pace = Pace::new(start);
    steady(&mut pace, start, 10, 1_000_000);
    let rate = pace.hashrate(start + Duration::from_secs(10));
    assert!((900_000.0..1_100_000.0).contains(&rate), "{rate}");
}

#[test]
fn no_shares_mean_no_hashrate() {
    let start = Instant::now();
    let pace = Pace::new(start);
    assert_eq!(pace.hashrate(start), 0.0);
    assert_eq!(pace.hashrate(start + Duration::from_secs(60)), 0.0);
}

#[test]
fn a_miner_that_stops_fades_out() {
    let start = Instant::now();
    let mut pace = Pace::new(start);
    steady(&mut pace, start, 600, 1_000_000);
    let rate = pace.hashrate(start + Duration::from_secs(840));
    assert!(rate < 150_000.0, "{rate}");
}

#[test]
fn expected_blocks_scale_with_time_and_difficulty() {
    let start = Instant::now();
    let mut pace = Pace::new(start);
    steady(&mut pace, start, 600, 1_000_000);
    let now = start + Duration::from_secs(600);
    let blocks = pace.expected_blocks(now, Duration::from_secs(5), 1_000_000);
    assert!((blocks - 5.0).abs() < 0.1, "{blocks}");
    let slower = pace.expected_blocks(now, Duration::from_secs(5), 10_000_000);
    assert!((slower - 0.5).abs() < 0.01, "{slower}");
    assert_eq!(pace.expected_blocks(now, Duration::from_secs(5), 0), 0.0);
}
