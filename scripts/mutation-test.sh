#!/usr/bin/env bash
# Mutation testing for the Raft core: re-introduce classic Raft bugs one at a
# time and check that the simulation tests catch each of them. A test suite
# that passes on a buggy implementation proves nothing; this shows ours fails.
set -uo pipefail
cd "$(dirname "$0")/.."
F=internal/raft/raft.go
cp "$F" /tmp/raft.go.orig
trap 'cp /tmp/raft.go.orig "$F"' EXIT
SEEDS=${SEEDS:-300}

mutate() { # mutate <name> <python replace from> <to>
  python3 - "$F" "$2" "$3" <<'PY'
import sys
p, a, b = sys.argv[1], sys.argv[2], sys.argv[3]
s = open(p).read()
assert a in s, "mutation anchor not found"
open(p, "w").write(s.replace(a, b, 1))
PY
}

run() { # run <name> <test regex>
  out=$(RAFTSIM_SEEDS=$SEEDS go test ./internal/raftsim/ -run "$2" -count=1 2>&1)
  if echo "$out" | grep -q "build failed"; then verdict="MUTATION DID NOT COMPILE"
  elif echo "$out" | grep -q "^ok"; then verdict="NOT CAUGHT"; else verdict="caught"; fi
  why=$(echo "$out" | grep -oE "safety violations|not linearizable|served a read|differ from oracle|did not converge|did not finish|elections were started|is not leader [0-9]+ ticks|want ErrTransferInProgress|transfer did not complete|did not become leader|want leader at term|did not accept writes|lost acknowledged write|transfers are starving|none of [0-9]+ transfers completed|not converged|leader changed|term moved|elections started during" | sed -E 's/[0-9]+ ticks/N ticks/; s/none of [0-9]+/none of N/' | sort | uniq -c | tr '\n' ' ')
  printf '| %s | %s | %s |\n' "$1" "$verdict" "$why"
  cp /tmp/raft.go.orig "$F"
}

echo "| Injected bug | Result | Detected by |"
echo "|---|---|---|"
mutate m1 $'if t, _ := c.log.term(n); t != c.term {\n\t\treturn false\n\t}' ''
run "Commit entries from older terms by counting replicas (Raft paper Figure 8)" 'TestRandomizedHeavyChurn'
mutate m2 'if canVote && c.log.isUpToDate(m.Index, m.LogTerm) {' 'if canVote {'
run "Grant votes without the log up-to-date check" 'TestRandomizedFaults'
mutate m3 $'\tc.startRead(ctx)\n\treturn nil' $'\tc.readStates = append(c.readStates, ReadState{Index: c.log.committed, Context: ctx})\n\treturn nil'
run "Serve ReadIndex without confirming leadership with a heartbeat round" 'TestDeposedLeaderCannotServeStaleReads'
mutate m4 'canVote := c.vote == m.From ||' 'canVote := true ||'
run "Vote for more than one candidate per term" 'TestRandomizedFaults'

# Leadership transfer (internal/raftsim/transfer_test.go). Each mutation
# removes one rule of the protocol; the named test must fail.
mutate t1 $'\tif pr.match == c.log.lastIndex() {\n\t\tc.sendTimeoutNow(to)\n\t} else {\n\t\tc.sendAppend(to)\n\t}' $'\t_ = pr\n\tc.sendTimeoutNow(to)'
run "Transfer: tell the target to campaign before its log is caught up" 'TestTransferCatchesUpLaggingTarget'
mutate t2 $'\tif c.leadTransferee != None {\n\t\t// New entries' $'\tif false {\n\t\t// New entries'
run "Transfer: keep accepting proposals while the transfer is pending" 'TestTransferKeepsAcknowledgedWrites'
mutate t3 'if inLease && !force {' 'if inLease || force && false {'
run "Transfer: followers apply their CheckQuorum lease to the target's votes" 'TestTransferMovesLeadershipToTarget'
mutate t4 'c.campaignWith(false, campaignTransfer)' 'c.campaignWith(c.cfg.PreVote, campaignTransfer)'
run "Transfer: target runs PreVote first instead of campaigning at once" 'TestTransferMovesLeadershipToTarget'
mutate t5 $'\t\tif c.transferElapsed >= c.cfg.ElectionTick {' $'\t\tif false {'
run "Transfer: never give up on a target that is down" 'TestTransferAbortsWhenTargetIsDown'
mutate t6 'if inLease && !force {' 'if inLease && !force && false {'
run "Leases: ignore the CheckQuorum lease for every vote, not only transfer votes" 'TestOneWayPartitionDoesNotDisruptLeader'
