//! Reproductions of the production incidents in README.md. Each test fails on the
//! original code.

use std::sync::{Arc, Barrier};
use std::thread;

use admission::{ClusterConfig, ClusterPool, Permit, PoolConfig};

const THREADS: usize = 8;

fn pool(clusters: &[(&str, u64)]) -> Arc<ClusterPool> {
    ClusterPool::new(PoolConfig::default().group(
        "g",
        clusters
            .iter()
            .map(|(name, max)| ClusterConfig::new(*name, *max))
            .collect(),
    ))
}

/// Many threads acquire at once until the group is full. Nothing is released, so
/// the returned permits are exactly the queries running at the same time.
fn fill_concurrently(pool: &Arc<ClusterPool>) -> Vec<Permit> {
    let barrier = Barrier::new(THREADS);
    thread::scope(|s| {
        let workers: Vec<_> = (0..THREADS)
            .map(|_| {
                s.spawn(|| {
                    let mut permits = Vec::new();
                    barrier.wait();
                    while let Ok(permit) = pool.try_acquire("g") {
                        permits.push(permit);
                    }
                    permits
                })
            })
            .collect();
        workers
            .into_iter()
            .flat_map(|w| w.join().unwrap())
            .collect()
    })
}

/// INC-1, the spike: two threads read the same `running` and both store `running + 1`,
/// so two queries are admitted but only one is counted.
#[test]
fn inc1_concurrent_acquires_never_exceed_the_cap() {
    const CAP: u64 = 10_000;
    let pool = pool(&[("trino-3", CAP)]);

    let permits = fill_concurrently(&pool);

    assert_eq!(permits.len() as u64, CAP, "admitted queries vs max_running");
}

/// INC-1, the next morning: every uncounted query still decrements on release, so the
/// counter wraps below zero and the idle cluster looks full forever.
#[test]
fn inc1_cluster_is_usable_after_a_spike() {
    const CAP: u64 = 10_000;
    let pool = pool(&[("trino-3", CAP)]);

    for permit in fill_concurrently(&pool) {
        permit.release();
    }

    assert_eq!(pool.running("g", "trino-3"), Some(0), "idle cluster must count zero");
    assert!(pool.try_acquire("g").is_ok(), "idle cluster must admit queries");
}
