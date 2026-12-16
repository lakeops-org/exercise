# Notes

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | `try_increment` did a separate `load` and `store`. Two threads could read the same `running` and both store `running + 1`, so two queries were admitted but one was counted, and the cap was exceeded. Each uncounted query still decremented on release, so `running` wrapped below zero to about `u64::MAX` and the cluster looked full until a restart. In release builds `max_running - running` then wrapped to more than `max_running`, so the broken cluster looked the least loaded, was picked every time, and made the whole group `Busy`. | `inc1_concurrent_acquires_never_exceed_the_cap`, `inc1_cluster_is_usable_after_a_spike` | Check and increment in one atomic step with `fetch_update` (a CAS loop). A stronger ordering would not help: `SeqCst` orders the load and the store but does not stop another thread running between them. |
| INC-2 | `available()` computed `max_running - running` and assumed `running` never exceeds the cap. Lowering the cap from 40 to 10 on a busy cluster breaks that legally. Debug builds panicked on the underflow. Release builds wrapped to a huge number, so the overloaded cluster looked the least loaded, was picked every time, and `try_increment` refused it: the whole group was `Busy` until that cluster drained to its new cap. | `inc2_lowering_the_cap_of_a_busy_cluster_keeps_the_group_available` (panics in debug, `Busy` in release) | `saturating_sub`: a cluster above its cap has zero free slots. Running queries finish normally, and it takes new ones once it is below the new cap. |
| INC-3 | Two causes. (1) `try_acquire` picked one cluster and returned `Busy` if it lost the race for that cluster's last slot, without looking at the rest of the group. Least-loaded selection makes this likely, because racing callers all pick the same cluster. (2) The non-atomic `store` from INC-1 could overwrite a concurrent release, which leaked a slot for good. | `inc3_losing_a_race_for_one_cluster_is_not_busy` (covers cause 1) | (1) After a lost race, scan the group again; return `Busy` only when a scan finds no free slot. A retry means another caller took the slot (or the cap was lowered), so the group as a whole makes progress. (2) Fixed with INC-1. Known limit: a scan reads clusters one by one, not as a snapshot, so when the group is almost full a slot that moves between clusters mid-scan can still give `Busy`. Closing that gap needs a lock on the hot path, which is not worth it. |
| INC-4 | Only an explicit `release()` gave a slot back; `Permit` had no `Drop`. When a client disconnects, its request future is dropped at an `.await` and the line that calls `release()` never runs, so the slot leaked until a restart. A panic or an early return with `?` leaked it the same way. | `inc4_cancelled_query_gives_its_slot_back`, `inc4_every_permit_gives_back_exactly_one_slot` | `Drop` for `Permit` does the decrement. `release(self)` only consumes the permit, so a slot is never given back twice. The permit now holds the `Arc<ClusterState>` it was counted on instead of the pool and two names: release needs no lock or lookup, and a permit that outlives a `reload` cannot decrement the new cluster's counter. |

## Part 2: Performance

Machine (CPU and core count): Apple M3 Pro, 11 cores (5 performance + 6 efficiency)

| Bench | Before | After |
|-------|--------|-------|
| acquire_release/1  | 491.37 ns, 2.04 Melem/s | |
| acquire_release/4  | 938.78 ns, 4.26 Melem/s | |
| acquire_release/16 | 5.58 µs, 2.87 Melem/s | |

Changes, and why each one helps (or didn't):

-

Selection policy, and why:

## Part 3: Waiting for a slot

## Part 4: Global admission across 6 pods

## Bonus: INC-5 and INC-6

## Before shipping, I would still want

-
