# Notes

## Part 1: Incidents

| Incident | Root cause | Reproducing test | Fix |
|----------|------------|------------------|-----|
| INC-1 | | | |
| INC-2 | | | |
| INC-3 | | | |
| INC-4 | | | |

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
