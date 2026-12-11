use super::*;
use crate::test_support::work;

fn job(id: u8, work: &Arc<Work>) -> Job {
    Job {
        id: Hash384([id; 48]),
        work: Arc::clone(work),
        extranonce: [id; 32],
        share_target: [u8::MAX; 32],
        weight: 1,
    }
}

#[test]
fn a_nonce_counts_once_per_job() {
    let work = work([u8::MAX; 32], 10);
    let mut book = JobBook::default();
    book.insert(job(1, &work));
    assert!(book.claim(Hash384([1; 48]), [5; 32], 10).is_ok());
    assert_eq!(
        book.claim(Hash384([1; 48]), [5; 32], 10).err(),
        Some(RejectReason::Duplicate)
    );
    assert!(book.claim(Hash384([1; 48]), [6; 32], 10).is_ok());
    book.release(Hash384([1; 48]), [5; 32]);
    assert!(book.claim(Hash384([1; 48]), [5; 32], 10).is_ok());
}

#[test]
fn the_same_nonce_on_another_job_is_new_work() {
    let work = work([u8::MAX; 32], 10);
    let mut book = JobBook::default();
    book.insert(job(1, &work));
    book.insert(job(2, &work));
    assert!(book.claim(Hash384([1; 48]), [5; 32], 10).is_ok());
    assert!(book.claim(Hash384([2; 48]), [5; 32], 10).is_ok());
}

#[test]
fn unknown_and_expired_jobs_are_stale() {
    let work = work([u8::MAX; 32], 10);
    let mut book = JobBook::default();
    book.insert(job(1, &work));
    assert_eq!(
        book.claim(Hash384([9; 48]), [5; 32], 10).err(),
        Some(RejectReason::StaleJob)
    );
    assert_eq!(book.stale_reason(Hash384([9; 48])), "unknown_job");
    let end = work.template.registration_window_end;
    assert!(book.claim(Hash384([1; 48]), [5; 32], end).is_ok());
    assert_eq!(
        book.claim(Hash384([1; 48]), [6; 32], end + 1).err(),
        Some(RejectReason::StaleJob)
    );
    assert!(!book.contains(Hash384([1; 48])));
    assert_eq!(book.stale_reason(Hash384([1; 48])), "registration_expired");
}

#[test]
fn only_the_newest_jobs_stay_open() {
    let work = work([u8::MAX; 32], 10);
    let mut book = JobBook::default();
    for id in 1..=(SESSION_JOBS as u8 + 2) {
        book.insert(job(id, &work));
    }
    assert!(!book.contains(Hash384([1; 48])));
    assert!(!book.contains(Hash384([2; 48])));
    assert!(book.contains(Hash384([3; 48])));
    assert_eq!(book.stale_reason(Hash384([1; 48])), "job_limit");
    assert!(book.contains(Hash384([SESSION_JOBS as u8 + 2; 48])));
}

#[test]
fn retiring_a_template_ends_its_jobs() {
    let work = work([u8::MAX; 32], 10);
    let mut book = JobBook::default();
    book.insert(job(1, &work));
    book.insert(job(2, &work));
    book.retire_template(work.template.id);
    assert!(!book.contains(Hash384([1; 48])));
    assert!(!book.contains(Hash384([2; 48])));
    assert_eq!(book.stale_reason(Hash384([1; 48])), "template_retired");
}

#[test]
fn a_stale_share_needs_its_receipt_only_for_a_taken_nonce_or_a_foreign_job() {
    let work = work([u8::MAX; 32], 10);
    let mut book = JobBook::default();
    book.insert(job(1, &work));
    assert!(book.claim(Hash384([1; 48]), [5; 32], 10).is_ok());
    book.retire_template(work.template.id);
    assert!(book.may_be_credited(Hash384([1; 48]), [5; 32]));
    assert!(!book.may_be_credited(Hash384([1; 48]), [6; 32]));
    assert!(book.may_be_credited(Hash384([9; 48]), [6; 32]));
}

#[test]
fn a_nonce_taken_for_a_prepared_successor_still_needs_its_receipt() {
    let mut book = JobBook::default();
    book.took(Hash384([7; 48]), [5; 32]);
    book.note_removal(Hash384([7; 48]), "standby_discarded");
    assert!(book.may_be_credited(Hash384([7; 48]), [5; 32]));
    assert!(!book.may_be_credited(Hash384([7; 48]), [6; 32]));
}

#[test]
fn a_job_gone_from_the_recent_removals_is_looked_up_again() {
    let work = work([u8::MAX; 32], 10);
    let mut book = JobBook::default();
    book.insert(job(1, &work));
    assert!(book.claim(Hash384([1; 48]), [5; 32], 10).is_ok());
    book.retire_template(work.template.id);
    for id in 0..RECENT_REMOVALS as u8 {
        book.note_removal(Hash384([100 + id; 48]), "standby_discarded");
    }
    assert!(book.may_be_credited(Hash384([1; 48]), [6; 32]));
}

#[test]
fn a_job_whose_nonces_no_longer_fit_is_always_looked_up() {
    let mut book = JobBook::default();
    for taken in 0..MAX_TAKEN_SHARES as u64 {
        let mut nonce = [0; 32];
        nonce[..8].copy_from_slice(&taken.to_be_bytes());
        book.took(Hash384([1; 48]), nonce);
    }
    book.took(Hash384([2; 48]), [5; 32]);
    book.note_removal(Hash384([2; 48]), "standby_discarded");
    assert!(book.may_be_credited(Hash384([2; 48]), [6; 32]));
}

#[test]
fn issue_numbers_never_repeat() {
    let mut book = JobBook::default();
    let first = book.next_issue();
    assert!(book.next_issue() > first);
}
