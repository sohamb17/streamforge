| Injected bug | Result | Detected by |
|---|---|---|
| Commit entries from older terms by counting replicas (Raft paper Figure 8) | caught |       1 not linearizable  |
| Grant votes without the log up-to-date check | caught |     163 safety violations  |
| Serve ReadIndex without confirming leadership with a heartbeat round | caught |       1 served a read  |
| Vote for more than one candidate per term | caught |     274 safety violations  |
| Transfer: tell the target to campaign before its log is caught up | caught |       1 did not become leader  |
| Transfer: keep accepting proposals while the transfer is pending | caught |       1 want ErrTransferInProgress  |
| Transfer: followers apply their CheckQuorum lease to the target's votes | caught |       1 is not leader N ticks  |
| Transfer: target runs PreVote first instead of campaigning at once | caught |       1 is not leader N ticks  |
| Transfer: never give up on a target that is down | caught |       1 did not accept writes  |
| Leases: ignore the CheckQuorum lease for every vote, not only transfer votes | caught |       1 leader changed  |
