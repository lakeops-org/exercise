//! The selection policy stays "roughly least-loaded".

use std::sync::Arc;

use admission::{ClusterConfig, ClusterPool, PoolConfig};

fn pool(clusters: usize, max_running: u64) -> Arc<ClusterPool> {
    let clusters = (0..clusters)
        .map(|i| ClusterConfig::new(format!("c{i}"), max_running))
        .collect();
    ClusterPool::new(PoolConfig::default().group("g", clusters))
}

#[test]
fn queries_spread_evenly_over_equal_clusters() {
    let pool = pool(8, 1_000);
    let _permits: Vec<_> = (0..800).map(|_| pool.try_acquire("g").unwrap()).collect();

    for i in 0..8 {
        let running = pool.running("g", &format!("c{i}")).unwrap();
        assert!((90..=110).contains(&running), "c{i} runs {running}, expected about 100");
    }
}

#[test]
fn the_most_loaded_cluster_is_avoided() {
    let pool = pool(3, 100);
    // Leave c0 with 10 free slots and the others with 100.
    pool.set_max_running("g", "c0", 10);

    let _permits: Vec<_> = (0..100).map(|_| pool.try_acquire("g").unwrap()).collect();

    assert_eq!(pool.running("g", "c0"), Some(0));
}
