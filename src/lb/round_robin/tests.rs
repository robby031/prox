use super::RoundRobin;
use crate::lb::Balance;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

fn lb() -> Arc<RoundRobin> {
    Arc::new(RoundRobin::new(
        "test",
        vec!["a:1".into(), "b:2".into()],
        100,
        Balance::RoundRobin,
    ))
}

fn pick(lb: &Arc<RoundRobin>) -> String {
    let (addr, _guard) = lb.reserve_available().unwrap();
    addr.to_string()
}

#[test]
fn pick_turns() {
    let lb = lb();
    assert_eq!(pick(&lb), "a:1");
    assert_eq!(pick(&lb), "b:2");
    assert_eq!(pick(&lb), "a:1");
}

#[test]
fn pick_skip_down() {
    let lb = lb();
    lb.mark_down("a:1");
    assert_eq!(pick(&lb), "b:2");
    assert_eq!(pick(&lb), "b:2");
}

#[tokio::test]
async fn weighted_primary_uses_backup_only_when_needed() {
    let lb = Arc::new(RoundRobin::new_with_options(
        "test",
        vec!["a:1".into(), "b:2".into()],
        vec!["backup:3".into()],
        &HashMap::from([("a:1".into(), 3)]),
        100,
        Balance::RoundRobin,
        None,
    ));
    let picks: Vec<_> = (0..8).map(|_| pick(&lb)).collect();
    assert_eq!(
        picks,
        ["a:1", "a:1", "a:1", "b:2", "a:1", "a:1", "a:1", "b:2"]
    );

    lb.mark_down("a:1");
    assert_eq!(pick(&lb), "b:2");
    lb.mark_down("b:2");
    assert_eq!(pick(&lb), "backup:3");
    lb.check_with(|addr| std::future::ready(addr == "a:1" || addr == "backup:3"))
        .await;
    assert_eq!(pick(&lb), "a:1");
}

#[test]
fn backup_serves_while_primary_circuit_is_open() {
    let lb = Arc::new(RoundRobin::new_with_options(
        "test",
        vec!["a:1".into()],
        vec!["backup:2".into()],
        &HashMap::new(),
        100,
        Balance::RoundRobin,
        Some((1, Duration::from_millis(20))),
    ));
    let (addr, guard) = lb.reserve_available().unwrap();
    assert_eq!(addr, "a:1");
    guard.record_failure();
    assert_eq!(pick(&lb), "backup:2");

    std::thread::sleep(Duration::from_millis(30));
    let (addr, probe) = lb.reserve_available().unwrap();
    assert_eq!(addr, "a:1");
    assert!(probe.is_probe());
    assert_eq!(pick(&lb), "backup:2");
    probe.record_success();
    assert_eq!(pick(&lb), "a:1");
}

#[test]
fn least_connections_uses_active_counts_and_rotates_ties() {
    let lb = Arc::new(RoundRobin::new(
        "test",
        vec!["a:1".into(), "b:2".into()],
        100,
        Balance::LeastConn,
    ));
    let (first, first_guard) = lb.reserve_available().unwrap();
    assert_eq!(first, "a:1");
    let (second, second_guard) = lb.reserve_available().unwrap();
    assert_eq!(second, "b:2");
    let (third, third_guard) = lb.reserve_available().unwrap();
    assert_eq!(third, "a:1");
    assert_eq!(lb.active[0].load(Ordering::Relaxed), 2);

    drop(first_guard);
    drop(third_guard);
    assert_eq!(lb.reserve_available().unwrap().0, "a:1");
    drop(second_guard);
    assert_eq!(lb.active[1].load(Ordering::Relaxed), 0);
}

#[test]
fn least_connections_scales_active_count_by_weight() {
    let lb = Arc::new(RoundRobin::new_with_options(
        "test",
        vec!["a:1".into(), "b:2".into()],
        Vec::new(),
        &HashMap::from([("a:1".into(), 3)]),
        100,
        Balance::LeastConn,
        None,
    ));
    lb.active[0].store(2, Ordering::Relaxed);
    lb.active[1].store(1, Ordering::Relaxed);
    assert_eq!(lb.reserve_available().unwrap().0, "a:1");
}

#[tokio::test]
async fn cancelled_request_releases_backend_guard() {
    let lb = Arc::new(RoundRobin::new(
        "test",
        vec!["a:1".into()],
        100,
        Balance::LeastConn,
    ));
    let pending_lb = Arc::clone(&lb);
    let pending = async move {
        let (_, _guard) = pending_lb.reserve_available().unwrap();
        std::future::pending::<()>().await;
    };

    assert!(
        tokio::time::timeout(Duration::from_millis(10), pending)
            .await
            .is_err()
    );
    assert_eq!(lb.active[0].load(Ordering::Relaxed), 0);
}

#[tokio::test]
async fn tcp_health_check_accepts_an_open_socket() {
    let open = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let closed_addr = closed.local_addr().unwrap();
    drop(closed);
    let lb = Arc::new(RoundRobin::new(
        "test",
        vec![
            closed_addr.to_string(),
            open.local_addr().unwrap().to_string(),
        ],
        100,
        Balance::RoundRobin,
    ));

    lb.check().await;
    assert_eq!(
        lb.reserve_available().unwrap().0,
        open.local_addr().unwrap().to_string()
    );
}

#[tokio::test]
async fn tcp_connect_uses_backup_after_primary_fails() {
    let closed = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let primary = closed.local_addr().unwrap().to_string();
    drop(closed);
    let backup = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let backup_addr = backup.local_addr().unwrap().to_string();
    let lb = Arc::new(RoundRobin::new_with_options(
        "test",
        vec![primary],
        vec![backup_addr.clone()],
        &HashMap::new(),
        100,
        Balance::RoundRobin,
        None,
    ));

    let (addr, _, _) = lb.connect_next().await.unwrap();
    assert_eq!(addr, backup_addr);
}

#[tokio::test]
async fn circuit_opens_after_threshold_and_resets_on_success() {
    let lb = Arc::new(RoundRobin::new_with_circuit(
        "test",
        vec!["a:1".into()],
        100,
        Balance::RoundRobin,
        Some((2, Duration::from_millis(20))),
    ));

    let (_, guard) = lb.reserve_available().unwrap();
    guard.record_failure();
    assert_eq!(
        lb.circuit_breaker.as_ref().unwrap().backends[0]
            .consecutive_failures
            .load(Ordering::Relaxed),
        1
    );
    let (_, guard) = lb.reserve_available().unwrap();
    guard.record_failure();
    assert!(lb.reserve_available().is_none());

    lb.check_with(|_| async { true }).await;
    assert!(lb.reserve_available().is_none());

    tokio::time::sleep(Duration::from_millis(30)).await;
    let (_, guard) = lb.reserve_available().unwrap();
    guard.record_success();
    assert_eq!(
        lb.circuit_breaker.as_ref().unwrap().backends[0]
            .consecutive_failures
            .load(Ordering::Relaxed),
        0
    );
    assert!(lb.reserve_available().is_some());
}

#[test]
fn circuit_skips_open_backend() {
    let lb = Arc::new(RoundRobin::new_with_circuit(
        "test",
        vec!["a:1".into(), "b:2".into()],
        100,
        Balance::RoundRobin,
        Some((1, Duration::from_secs(1))),
    ));

    let (first, guard) = lb.reserve_available().unwrap();
    assert_eq!(first, "a:1");
    guard.record_failure();
    assert_eq!(lb.reserve_available().unwrap().0, "b:2");
}

#[test]
fn half_open_allows_only_one_in_flight_probe() {
    let lb = Arc::new(RoundRobin::new_with_circuit(
        "test",
        vec!["a:1".into()],
        100,
        Balance::RoundRobin,
        Some((1, Duration::from_millis(200))),
    ));
    let (_, guard) = lb.reserve_available().unwrap();
    guard.record_failure();
    std::thread::sleep(Duration::from_millis(250));

    let start = Arc::new(std::sync::Barrier::new(17));
    let end = Arc::new(std::sync::Barrier::new(17));
    let winners = Arc::new(AtomicUsize::new(0));
    let mut threads = Vec::new();
    for _ in 0..16 {
        let lb = Arc::clone(&lb);
        let start = Arc::clone(&start);
        let end = Arc::clone(&end);
        let winners = Arc::clone(&winners);
        threads.push(std::thread::spawn(move || {
            start.wait();
            let reserved = lb.reserve_available();
            if reserved.is_some() {
                winners.fetch_add(1, Ordering::Relaxed);
            }
            end.wait();
            drop(reserved);
        }));
    }
    start.wait();
    end.wait();
    for thread in threads {
        thread.join().unwrap();
    }
    assert_eq!(winners.load(Ordering::Relaxed), 1);
    let state = lb.circuit_breaker.as_ref().unwrap().backends[0]
        .state
        .lock()
        .unwrap();
    assert!(state.opened_at.is_some());
    assert!(!state.probe_in_flight);
    drop(state);

    std::thread::sleep(Duration::from_millis(250));
    let (_, probe) = lb.reserve_available().unwrap();
    assert!(probe.is_probe());
    probe.record_success();
    assert!(!lb.reserve_available().unwrap().1.is_probe());
}

#[test]
fn old_request_cannot_close_half_open_circuit() {
    let lb = Arc::new(RoundRobin::new_with_circuit(
        "test",
        vec!["a:1".into()],
        100,
        Balance::RoundRobin,
        Some((1, Duration::from_millis(20))),
    ));
    let (_, old) = lb.reserve_available().unwrap();
    let (_, failed) = lb.reserve_available().unwrap();
    failed.record_failure();
    old.record_success();
    assert!(lb.reserve_available().is_none());

    std::thread::sleep(Duration::from_millis(30));
    let (_, probe) = lb.reserve_available().unwrap();
    assert!(probe.is_probe());
    assert!(lb.reserve_available().is_none());
    probe.record_failure();
    assert!(lb.reserve_available().is_none());
}
