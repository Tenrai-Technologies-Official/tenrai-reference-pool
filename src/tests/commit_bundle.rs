use super::{CHECK_EVERY, CommitBundle, MAX_WINDOW, follow};
use crate::test_support::temp_path;
use std::time::Duration;

async fn settles(bundle: &CommitBundle, expected: Option<Duration>) -> bool {
    for _ in 0..60 {
        if bundle.window() == expected {
            return true;
        }
        tokio::time::sleep(CHECK_EVERY).await;
    }
    false
}

#[test]
fn a_window_stays_within_a_second_and_zero_means_none() {
    assert_eq!(CommitBundle::default().window(), None);
    assert_eq!(CommitBundle::new(Duration::ZERO).window(), None);
    let bundle = CommitBundle::new(Duration::from_millis(50));
    assert_eq!(bundle.window(), Some(Duration::from_millis(50)));
    bundle.set(Duration::from_secs(5));
    assert_eq!(bundle.window(), Some(MAX_WINDOW));
}

#[tokio::test]
async fn the_file_replaces_the_configured_window_while_it_exists_and_holds_a_valid_one() {
    let folder = temp_path("commit-bundle");
    std::fs::create_dir_all(&folder).unwrap();
    let path = folder.join("commit-bundle-ms");
    let configured = Duration::from_millis(25);
    let bundle = CommitBundle::new(configured);
    follow(path.clone(), configured, bundle.clone());
    assert_eq!(
        bundle.window(),
        Some(configured),
        "no file keeps the configured window"
    );

    std::fs::write(&path, "100\n").unwrap();
    assert!(settles(&bundle, Some(Duration::from_millis(100))).await);
    std::fs::write(&path, "0").unwrap();
    assert!(settles(&bundle, None).await, "zero turns the window off");
    std::fs::write(&path, "50").unwrap();
    assert!(settles(&bundle, Some(Duration::from_millis(50))).await);

    std::fs::write(&path, "fifty").unwrap();
    assert!(
        settles(&bundle, Some(configured)).await,
        "an unreadable file falls back"
    );
    std::fs::write(&path, "5000").unwrap();
    tokio::time::sleep(CHECK_EVERY * 4).await;
    assert_eq!(
        bundle.window(),
        Some(configured),
        "more than a second is refused"
    );

    std::fs::write(&path, "75").unwrap();
    assert!(settles(&bundle, Some(Duration::from_millis(75))).await);
    std::fs::remove_file(&path).unwrap();
    assert!(
        settles(&bundle, Some(configured)).await,
        "a removed file falls back"
    );
    let _ = std::fs::remove_dir_all(folder);
}

#[tokio::test]
async fn a_file_present_at_start_applies_at_once() {
    let folder = temp_path("commit-bundle-start");
    std::fs::create_dir_all(&folder).unwrap();
    let path = folder.join("commit-bundle-ms");
    std::fs::write(&path, "40").unwrap();
    let bundle = CommitBundle::new(Duration::ZERO);
    follow(path, Duration::ZERO, bundle.clone());
    assert_eq!(bundle.window(), Some(Duration::from_millis(40)));
    let _ = std::fs::remove_dir_all(folder);
}
