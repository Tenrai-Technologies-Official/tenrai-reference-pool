use super::*;
use std::time::{Duration, Instant};

#[test]
fn a_subtracted_fee_is_shared_like_the_wallet_shares_it() {
    assert_eq!(fee_shares(10, &[4, 5, 6]), vec![(4, 4), (5, 3), (6, 3)]);
    assert_eq!(fee_shares(9, &[4, 5, 6]), vec![(4, 3), (5, 3), (6, 3)]);
    assert_eq!(fee_shares(1, &[4, 5]), vec![(4, 1), (5, 0)]);
    assert!(fee_shares(5, &[]).is_empty());
}

#[test]
fn a_round_pays_what_the_wallet_can_cover() {
    let batch = vec![
        (1, "a".to_owned(), 500),
        (2, "b".to_owned(), 300),
        (3, "c".to_owned(), 200),
    ];
    assert_eq!(fit(&batch, 2_000, 100).len(), 3);
    assert_eq!(
        fit(&batch, 650, 100),
        vec![(1, "a".to_owned(), 500), (2, "b".to_owned(), 150)]
    );
    assert_eq!(fit(&batch, 550, 100), vec![(1, "a".to_owned(), 500)]);
    assert!(fit(&batch, 50, 100).is_empty());
}

#[test]
fn payouts_skip_addresses_the_pool_cannot_pay() {
    use crate::{
        chain::{Network, address_text},
        test_support::{address, lock},
    };
    let pool = address(1);
    let miner = address(2);
    let foreign = address_text(&lock(3), Network::Mainnet);
    let payable = vec![
        (1, miner.clone(), 500),
        (2, "dtrai1qqqq".to_owned(), 400),
        (3, pool.clone(), 300),
        (4, foreign, 200),
        (5, "dtrai1\u{1b}[31m".to_owned(), 100),
    ];
    let (paid, refused) = payable_to(payable, Network::Development, &pool);
    assert_eq!(paid, vec![(1, miner, 500)]);
    assert_eq!(refused.len(), 4);
    assert!(refused.iter().all(|shown| !shown.contains('\u{1b}')));
}

fn status(lifecycle: &str, cut: Option<u64>, failure: Option<&str>) -> Option<TransactionStatus> {
    Some(TransactionStatus {
        lifecycle: lifecycle.to_owned(),
        finalized_cut: cut.map(|height| crate::node::CutRef { height }),
        failure: failure.map(str::to_owned),
    })
}

#[test]
fn only_the_node_finalizing_or_failing_it_for_good_closes_a_payout() {
    assert_eq!(
        verdict(status("finalized", Some(70), None), 80, Some(100)),
        Verdict::Paid(70)
    );
    assert_eq!(
        verdict(status("failed", Some(70), Some("conflict")), 80, Some(100)),
        Verdict::Failed("conflict".into())
    );
    assert_eq!(
        verdict(status("failed", None, Some("dropped")), 80, Some(100)),
        Verdict::Open
    );
    assert_eq!(
        verdict(status("failed", Some(70), Some("dropped")), 80, Some(100)),
        Verdict::Open
    );
    assert_eq!(verdict(None, 104, Some(100)), Verdict::Open);
}

#[test]
fn an_unknown_or_dropped_payout_expires_only_after_its_validity() {
    assert_eq!(verdict(None, 105, Some(100)), Verdict::Expired);
    assert_eq!(
        verdict(status("failed", None, Some("dropped")), 105, Some(100)),
        Verdict::Expired
    );
    assert_eq!(verdict(None, 1_000, None), Verdict::Open);
    for pending in ["processing", "receiving", "registered"] {
        assert_eq!(
            verdict(status(pending, None, None), 1_000, Some(100)),
            Verdict::Open,
            "{pending}"
        );
    }
}

#[test]
fn no_compound_starts_shortly_before_a_round() {
    let now = Instant::now();
    let fifteen = Duration::from_secs(900);
    assert!(
        !quiet(now, now + Duration::from_secs(300), fifteen),
        "five minutes ahead"
    );
    assert!(quiet(now, now + Duration::from_secs(180), fifteen));
    assert!(!quiet(now, now + Duration::from_secs(181), fifteen));
    assert!(quiet(now, now, fifteen), "the round is due");
    let minute = Duration::from_secs(60);
    assert!(
        !quiet(now, now + Duration::from_secs(20), minute),
        "a quarter of a short interval"
    );
    assert!(quiet(now, now + Duration::from_secs(15), minute));
}

#[test]
fn no_compound_starts_while_a_round_a_deferral_stopped_waits() {
    let deferred = Instant::now();
    let fifteen = Duration::from_secs(900);
    let next_round = deferred + fifteen;
    let after = |seconds| deferred + Duration::from_secs(seconds);
    assert!(!quiet(after(10), next_round, fifteen));
    assert!(compound_quiet(
        after(10),
        next_round,
        Some(deferred),
        fifteen
    ));
    assert!(compound_quiet(
        after(180),
        next_round,
        Some(deferred),
        fifteen
    ));
    assert!(
        !compound_quiet(after(181), next_round, Some(deferred), fifteen),
        "a deferral that lasts holds compounding back no longer than the window"
    );
    assert!(
        !compound_quiet(after(10), next_round, None, fifteen),
        "a round that paid everyone leaves compounding free"
    );
}

#[test]
fn merging_keeps_the_largest_outputs_for_what_miners_are_owed() {
    let trai = crate::config::ATOMS_PER_TRAI;
    let wallet = [
        490 * trai,
        480 * trai,
        3 * trai,
        2 * trai,
        trai,
        trai,
        trai,
        trai,
    ];
    assert_eq!(reserve_count(&wallet, 600 * trai, 1), 2);
    assert_eq!(reserve_count(&wallet, 600 * trai, 7), 7);
    assert_eq!(reserve_count(&[trai; 5], 600 * trai, 1), 5);
    assert_eq!(reserve_count(&[], 600 * trai, 7), 0);
    assert_eq!(reserve_count(&wallet, 0, 0), 0);
    assert_eq!(merge_room(906, 4, 8, 2), 109);
    assert_eq!(merge_room(906, 68, 8, 2), 45);
    assert_eq!(
        merge_room(906, 131, 8, 2),
        0,
        "pending sends may hold everything else"
    );
    assert_eq!(merge_room(10, 0, 8, 7), 0);
    assert_eq!(merge_room(1_000, 0, 8, 0), 125);
}
