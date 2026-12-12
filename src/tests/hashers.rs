use super::*;
use crate::{
    chain::Network,
    pow::{profile_for, tenq},
    test_support::CHAIN,
};
use std::sync::atomic::{AtomicU64, Ordering};

#[test]
fn busy_template_retry_burst_is_bounded() {
    let status = |status, message: &str| NodeError::Status {
        status,
        message: message.into(),
    };
    let busy = status(
        StatusCode::SERVICE_UNAVAILABLE,
        "the node is busy; retry shortly",
    );
    let busy = Err::<(), _>(busy)
        .context("template request failed")
        .unwrap_err();
    let unavailable = status(StatusCode::SERVICE_UNAVAILABLE, "node is still syncing").into();
    let throttled = status(
        StatusCode::TOO_MANY_REQUESTS,
        "the node is busy; retry shortly",
    )
    .into();
    let mut retries = 0;
    for millis in [100, 200, 300] {
        assert_eq!(
            template_retry_delay(&busy, &mut retries),
            Duration::from_millis(millis)
        );
    }
    assert_eq!(template_retry_delay(&busy, &mut retries), NODE_RETRY);

    for error in [&unavailable, &throttled] {
        let mut retries = 0;
        assert_eq!(template_retry_delay(error, &mut retries), NODE_RETRY);
        assert_eq!(template_retry_delay(&busy, &mut retries), NODE_RETRY);
    }
}

#[test]
fn optional_template_leases_limit_start_rate_and_outstanding_reservations() {
    let mut leases = OptionalLeases::default();
    let now = Instant::now();
    for index in 0..MAX_OPTIONAL_LEASES {
        let at = now + LEASE_PROBE_SPACING * index as u32;
        assert!(leases.start(at, LEASE_PROBE_TIMEOUT));
        assert!(!leases.start(at + Duration::from_millis(1), LEASE_PROBE_TIMEOUT));
    }
    assert!(!leases.start(
        now + LEASE_PROBE_SPACING * MAX_OPTIONAL_LEASES as u32,
        LEASE_PROBE_TIMEOUT
    ));
    assert!(!leases.start(now + TEMPLATE_LEASE, LEASE_PROBE_TIMEOUT));
    assert!(leases.start(
        now + TEMPLATE_LEASE + LEASE_PROBE_TIMEOUT,
        LEASE_PROBE_TIMEOUT
    ));
    assert_eq!(leases.ends.len(), MAX_OPTIONAL_LEASES);
}

fn hashers(mode: TenQMode, free: fn() -> Option<u64>) -> Arc<Hashers> {
    let profile = profile_for(Network::Development);
    Arc::new(Hashers::for_test(profile, CHAIN, mode, 2, true).with_free_memory(free))
}

async fn settled(hashers: &Hashers) {
    while hashers.lifetime.prefetch_running() {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

#[tokio::test]
async fn without_room_shares_are_checked_light_and_the_dataset_follows() {
    static FREE: AtomicU64 = AtomicU64::new(0);
    let hashers = hashers(TenQMode::Full, || Some(FREE.load(Ordering::Relaxed)));
    let light = hashers.ensure(0).await.unwrap();
    assert!(!light.is_full());

    hashers.advance(1);
    settled(&hashers).await;
    assert!(!hashers.get(0).unwrap().is_full());

    FREE.store(u64::MAX, Ordering::Relaxed);
    hashers.advance(2);
    settled(&hashers).await;
    assert!(
        !hashers.get(0).unwrap().is_full(),
        "no second try within the retry interval"
    );

    hashers.retried.lock().unwrap().remove(&0);
    hashers.advance(3);
    settled(&hashers).await;
    let full = hashers.get(0).unwrap();
    assert!(full.is_full());

    let preimage = {
        let mut preimage = [3_u8; crate::pow::PREIMAGE_BYTES];
        preimage[..11].copy_from_slice(b"TRAI_POW_V1");
        preimage[tenq::OFF_CHAIN..tenq::OFF_CHAIN + 48].copy_from_slice(&CHAIN.0);
        preimage[tenq::OFF_ALGO] = tenq::ALGORITHM_ID;
        preimage
    };
    assert!(light.evaluate(&preimage).is_some());
    assert_eq!(light.evaluate(&preimage), full.evaluate(&preimage));
}

#[tokio::test]
async fn a_prefetched_cache_is_upgraded_once_when_memory_returns() {
    static FREE: AtomicU64 = AtomicU64::new(u64::MAX);
    let hashers = hashers(TenQMode::Full, || Some(FREE.load(Ordering::Relaxed)));
    hashers.ensure(0).await.unwrap();
    hashers.advance(0);
    settled(&hashers).await;
    let current = hashers.get(0).unwrap();
    assert!(current.is_full());

    FREE.store(64 << 20, Ordering::Relaxed);
    let start = epoch_start(1);
    hashers.advance(start - 4);
    settled(&hashers).await;
    let light = hashers.get(1).unwrap();
    assert!(!light.is_full());

    FREE.store(u64::MAX, Ordering::Relaxed);
    hashers.advance(start - 3);
    assert!(!hashers.lifetime.prefetch_running());
    assert!(Arc::ptr_eq(&light, &hashers.get(1).unwrap()));

    hashers
        .retried
        .lock()
        .unwrap()
        .insert(1, Instant::now() - DATASET_RETRY);
    let (entered, started) = tokio::sync::oneshot::channel();
    let (release, blocked) = std::sync::mpsc::channel();
    hashers.lifetime.pause_next(entered, blocked);
    hashers.advance(start - 2);
    tokio::time::timeout(Duration::from_secs(5), started)
        .await
        .unwrap()
        .unwrap();
    hashers.advance(start - 1);
    assert!(Arc::ptr_eq(&light, &hashers.ensure(1).await.unwrap()));
    assert!(Arc::ptr_eq(&current, &hashers.get(0).unwrap()));
    release.send(()).unwrap();
    settled(&hashers).await;

    let full = hashers.get(1).unwrap();
    assert!(full.is_full());
    assert!(!light.is_full());
    hashers.advance(start);
    assert!(!hashers.lifetime.prefetch_running());
    assert!(Arc::ptr_eq(&full, &hashers.get(1).unwrap()));
}

#[tokio::test]
async fn the_current_epoch_gets_the_dataset_before_the_prefetched_cache() {
    static FREE: AtomicU64 = AtomicU64::new(0);
    let hashers = hashers(TenQMode::Full, || Some(FREE.load(Ordering::Relaxed)));
    assert!(!hashers.ensure(0).await.unwrap().is_full());
    let height = epoch_start(1) - 5;
    hashers.advance(height);
    settled(&hashers).await;
    hashers.advance(height + 1);
    settled(&hashers).await;
    assert!(!hashers.get(1).unwrap().is_full());

    FREE.store(u64::MAX, Ordering::Relaxed);
    hashers.advance(height + 2);
    assert!(!hashers.lifetime.prefetch_running());
    hashers.retried.lock().unwrap().remove(&0);
    hashers.advance(height + 3);
    settled(&hashers).await;
    assert!(hashers.get(0).unwrap().is_full());
    assert!(!hashers.get(1).unwrap().is_full());
}

#[tokio::test]
async fn light_mode_prefetch_uses_only_the_cache() {
    let hashers = hashers(TenQMode::Light, || {
        panic!("light mode never checks dataset memory")
    });
    assert!(!hashers.ensure(0).await.unwrap().is_full());
    hashers.advance(epoch_start(1) - 2);
    settled(&hashers).await;
    assert!(!hashers.get(1).unwrap().is_full());
}

#[tokio::test]
async fn node_heights_do_not_prepare_tables_before_a_checked_template() {
    let hashers = hashers(TenQMode::Full, || None);
    let height = epoch_start(1) - PREFETCH_HEIGHTS - 1;

    hashers.advance(height);
    let background_started = hashers.lifetime.prefetch_running();
    settled(&hashers).await;
    assert!(!background_started, "heights alone must not start a build");
    assert!(hashers.epochs().is_empty());

    assert!(!hashers.ensure(0).await.unwrap().is_full());
    hashers.advance(height);
    settled(&hashers).await;
    assert!(hashers.get(0).unwrap().is_full());
    hashers.advance(height);
    settled(&hashers).await;
    assert!(hashers.get(1).unwrap().is_full());
}

#[tokio::test]
async fn the_next_epoch_is_built_ahead_when_memory_allows() {
    let hashers = hashers(TenQMode::Full, || None);
    hashers.ensure(0).await.unwrap();
    hashers.advance(epoch_start(1) - PREFETCH_HEIGHTS - 2);
    settled(&hashers).await;
    assert!(hashers.get(0).unwrap().is_full());
    assert!(hashers.get(1).is_none());

    hashers.advance(epoch_start(1) - PREFETCH_HEIGHTS - 1);
    settled(&hashers).await;
    assert!(hashers.get(1).unwrap().is_full());
}

#[test]
fn an_early_build_takes_a_quarter_of_the_threads_until_half_the_window_is_left() {
    assert_eq!(early_threads(3, PREFETCH_HEIGHTS), 1);
    assert_eq!(early_threads(8, PREFETCH_HEIGHTS / 2 + 1), 2);
    assert_eq!(early_threads(8, PREFETCH_HEIGHTS / 2), 8);
    assert_eq!(early_threads(1, PREFETCH_HEIGHTS), 1);
}

#[tokio::test]
async fn the_last_epoch_goes_shortly_after_the_change() {
    let hashers = hashers(TenQMode::Light, || None);
    hashers.ensure(0).await.unwrap();
    hashers.ensure(1).await.unwrap();
    let first = epoch_start(1);

    hashers.advance(first - 1);
    assert_eq!(hashers.epochs(), [0, 1]);
    hashers.advance(first + PREVIOUS_EPOCH_HEIGHTS - 2);
    assert_eq!(hashers.epochs(), [0, 1]);
    hashers.advance(first + PREVIOUS_EPOCH_HEIGHTS - 1);
    assert_eq!(hashers.epochs(), [1]);
}

#[path = "hashers/lifetime.rs"]
mod lifetime;

#[path = "hashers/http_identity.rs"]
mod http_identity;
