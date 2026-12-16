//! Reproductions of the production incidents in README.md. Each test fails on the
//! original code.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Barrier};
use std::thread;

use admission::{AcquireError, ClusterConfig, ClusterPool, Permit, PoolConfig};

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

/// INC-2: lowering the cap below `running` is legal, but `max_running - running` then
/// underflows. Debug builds panic; release builds see the overloaded cluster as the
/// least loaded, pick it every time, and report `Busy` while another cluster is idle.
#[test]
fn inc2_lowering_the_cap_of_a_busy_cluster_keeps_the_group_available() {
    // "idle" starts with no capacity so that all 40 queries land on "cut".
    let pool = pool(&[("cut", 40), ("idle", 0)]);
    let mut running: Vec<_> = (0..40).map(|_| pool.try_acquire("g").unwrap()).collect();

    pool.set_max_running("g", "cut", 10);
    pool.set_max_running("g", "idle", 1);

    let on_idle = pool.try_acquire("g").expect("the idle cluster has a free slot");
    assert_eq!(on_idle.cluster(), "idle");

    // The cut cluster takes no new queries until it has drained below its new cap.
    running.drain(..30).for_each(Permit::release);
    assert_eq!(pool.running("g", "cut"), Some(10));
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));

    running.pop().unwrap().release();
    assert_eq!(pool.try_acquire("g").unwrap().cluster(), "cut");
}

/// INC-3: racing callers pick the same least-loaded cluster. The ones that lose its last
/// slot got `Busy` without looking at the rest of the group. There is exactly one slot
/// per caller and nothing is released, so every caller must get one.
#[test]
fn inc3_losing_a_race_for_one_cluster_is_not_busy() {
    for round in 0..1_000 {
        let pool = pool(&[("a", 2), ("b", 2), ("c", 2), ("d", 2)]);
        let barrier = Barrier::new(THREADS);

        let results: Vec<_> = thread::scope(|s| {
            let callers: Vec<_> = (0..THREADS)
                .map(|_| {
                    s.spawn(|| {
                        barrier.wait();
                        pool.try_acquire("g")
                    })
                })
                .collect();
            callers.into_iter().map(|c| c.join().unwrap()).collect()
        });

        let refused = results.iter().filter(|r| r.is_err()).count();
        assert_eq!(refused, 0, "round {round}: callers refused with free slots left");
        assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));
    }
}

/// INC-4: a client disconnect drops the request future while it waits for the engine, so
/// the line that calls `release` never runs. The slot must come back anyway.
#[tokio::test]
async fn inc4_cancelled_query_gives_its_slot_back() {
    let pool = pool(&[("a", 1)]);
    let (admitted_tx, admitted_rx) = tokio::sync::oneshot::channel();

    let query = tokio::spawn({
        let pool = Arc::clone(&pool);
        async move {
            let permit = pool.try_acquire("g").unwrap();
            admitted_tx.send(()).unwrap();
            std::future::pending::<()>().await; // the engine never answers
            permit.release();
        }
    });
    admitted_rx.await.unwrap();
    assert_eq!(pool.running("g", "a"), Some(1));

    query.abort();
    assert!(query.await.unwrap_err().is_cancelled());

    assert_eq!(pool.running("g", "a"), Some(0));
    assert!(pool.try_acquire("g").is_ok());
}

/// INC-4: however a permit ends, it gives back exactly one slot. In particular `release`
/// followed by the implicit drop must not count twice.
#[test]
fn inc4_every_permit_gives_back_exactly_one_slot() {
    let pool = pool(&[("a", 3)]);
    let [released, dropped, panicked] = [(); 3].map(|_| pool.try_acquire("g").unwrap());

    released.release();
    assert_eq!(pool.running("g", "a"), Some(2), "explicit release");

    drop(dropped);
    assert_eq!(pool.running("g", "a"), Some(1), "drop without release");

    let query = thread::spawn(move || {
        let _permit = panicked;
        panic!("query panicked (expected by this test)");
    });
    assert!(query.join().is_err());
    assert_eq!(pool.running("g", "a"), Some(0), "panic while holding a permit");
}

/// INC-6: `reload` rebuilt every cluster from zero, so queries still running were
/// forgotten and the cluster was filled a second time on top of them.
#[test]
fn inc6_reload_keeps_the_running_count_and_the_cap() {
    let pool = pool(&[("a", 2)]);
    let config = |max| PoolConfig::default().group("g", vec![ClusterConfig::new("a", max)]);
    let first = pool.try_acquire("g").unwrap();
    let second = pool.try_acquire("g").unwrap();

    pool.reload(config(3));
    assert_eq!(pool.running("g", "a"), Some(2));
    let third = pool.try_acquire("g").expect("the new cap is 3");
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));

    [first, second, third].into_iter().for_each(Permit::release);
    assert_eq!(pool.running("g", "a"), Some(0));
    assert_eq!(pool.admissions("g", "a"), 3);
}

/// INC-6: the same must hold for a cluster that leaves the config and comes back while
/// its old queries are still running. Its admissions metric must not go backwards.
#[test]
fn inc6_removed_cluster_is_remembered() {
    let pool = pool(&[("a", 1)]);
    let old_query = pool.try_acquire("g").unwrap();

    pool.reload(PoolConfig::default().group("g", vec![ClusterConfig::new("b", 0)]));
    assert_eq!(pool.running("g", "a"), None);
    assert_eq!(pool.admissions("g", "a"), 1);
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));

    pool.reload(PoolConfig::default().group("g", vec![ClusterConfig::new("a", 1)]));
    assert_eq!(pool.running("g", "a"), Some(1));
    assert_eq!(pool.try_acquire("g").err(), Some(AcquireError::Busy));

    old_query.release();
    assert!(pool.try_acquire("g").is_ok());
    assert_eq!(pool.admissions("g", "a"), 2);
}

/// INC-6 under load: queries come and go while `reload` keeps removing cluster "b" and
/// adding it back. The test keeps its own count of live queries per cluster, which must
/// never pass the cap, and nothing may be lost once the traffic stops.
#[test]
fn inc6_reload_under_load_never_exceeds_the_cap() {
    const CAP: u64 = 2;
    const CALLS: usize = 20_000;
    let both = || vec![ClusterConfig::new("a", CAP), ClusterConfig::new("b", CAP)];
    let only_a = || vec![ClusterConfig::new("a", CAP)];
    let pool = ClusterPool::new(PoolConfig::default().group("g", both()));

    let live = [AtomicU64::new(0), AtomicU64::new(0)];
    let peak = AtomicU64::new(0);
    let admitted = AtomicU64::new(0);
    let done = AtomicBool::new(false);

    thread::scope(|s| {
        let reloader = s.spawn(|| {
            while !done.load(SeqCst) {
                pool.reload(PoolConfig::default().group("g", only_a()));
                pool.reload(PoolConfig::default().group("g", both()));
            }
        });
        let callers: Vec<_> = (0..THREADS)
            .map(|_| {
                s.spawn(|| {
                    for _ in 0..CALLS {
                        let Ok(permit) = pool.try_acquire("g") else {
                            continue;
                        };
                        // Counted only while the permit is held, so `live` never
                        // overstates the number of running queries.
                        let live = &live[usize::from(permit.cluster() == "b")];
                        peak.fetch_max(live.fetch_add(1, SeqCst) + 1, SeqCst);
                        admitted.fetch_add(1, SeqCst);
                        thread::yield_now();
                        live.fetch_sub(1, SeqCst);
                        permit.release();
                    }
                })
            })
            .collect();
        let results: Vec<_> = callers.into_iter().map(|c| c.join()).collect();
        done.store(true, SeqCst);
        reloader.join().unwrap();
        assert!(results.iter().all(|r| r.is_ok()), "a caller panicked");
    });

    assert!(peak.load(SeqCst) <= CAP, "{} live queries, cap {CAP}", peak.load(SeqCst));
    assert_eq!(pool.running("g", "a"), Some(0));
    assert_eq!(pool.running("g", "b"), Some(0));
    let counted = pool.admissions("g", "a") + pool.admissions("g", "b");
    assert_eq!(counted, admitted.load(SeqCst), "admissions metric");
}
