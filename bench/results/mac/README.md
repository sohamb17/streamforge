# Leader crash vs planned handover, measured on a laptop

Run on Dec 10, 2026 with `collect-numbers.sh --only compose` on a MacBook Air
(Apple M5, 10 cores, 16 GB; Docker Desktop with 7.7 GB and 10 CPUs), using the
full Docker Compose stack with the replayer and the dashboard running. Each
run is `faults/leader-crash.sh` or `faults/leader-transfer.sh` with the
linearizability probe (8 clients, 16 keys, 50 s). Machine details are in
`environment.txt`; every run's events, cluster snapshots, probe history and
analysis are in `faults/`.

| Run | Write unavailability | Linearizable | Converged |
|---|---|---|---|
| leader-crash-1 | 500 ms | ok | yes |
| leader-crash-2 | 339 ms | ok | yes |
| leader-crash-3 | 341 ms | ok | yes |
| leader-crash-4 | 341 ms | ok | yes |
| leader-crash-5 | 345 ms | ok | yes |
| leader-transfer-1 | 8 ms | ok | yes |
| leader-transfer-2 | 10 ms | ok | yes |
| leader-transfer-3 | 203 ms | ok | yes |
| leader-transfer-4 | 47 ms | ok | yes |
| leader-transfer-5 | 27 ms | ok | yes |

- Leader crash (SIGKILL): median 341 ms, min 339, max 500.
- Planned handover (SIGTERM, transfer on stop): median 27 ms, min 8, max 203.

The crash numbers differ from the 381 ms median in the main README, which was
measured on a different (Linux) machine.
