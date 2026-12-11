// Leadership transfer: behaviour tests. Run them alone with:
//
//	go test ./internal/raftsim -run Transfer -count=1
//
// Contract under test:
//
//		func (c *Core) TransferLeader(to uint64) error
//
//	 1. Only the leader accepts a transfer. A follower returns *NotLeaderError.
//	 2. The target must be another member of the cluster.
//	 3. While a transfer is pending, Propose returns ErrTransferInProgress.
//	 4. The leader first brings the target's log up to date, and only then
//	    tells it to start an election immediately.
//	 5. The target wins that election in one attempt, at the next term, even
//	    though the other nodes heard from a live leader a moment ago.
//	 6. If the transfer has not completed within one election timeout
//	    (Config.ElectionTick ticks), the leader gives up and accepts
//	    proposals again.
package raftsim

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"

	sfv1 "github.com/sohamb17/streamforge/gen/streamforge/v1"
	"github.com/sohamb17/streamforge/internal/raft"
	"github.com/sohamb17/streamforge/internal/store"
)

func run(c *Cluster, ticks int) {
	for i := 0; i < ticks; i++ {
		c.Step()
	}
}

// electAndSettle runs until there is a leader and every node has applied the
// same log. It returns the leader, or 0 if the seed did not settle.
func electAndSettle(c *Cluster) uint64 {
	run(c, 100)
	for i := 0; i < 100 && !c.Converged(); i++ {
		c.Step()
	}
	if !c.Converged() {
		return 0
	}
	return c.Leader()
}

func followerOf(c *Cluster, leader uint64, pick int) uint64 {
	var fs []uint64
	for _, id := range c.ids {
		if id != leader {
			fs = append(fs, id)
		}
	}
	return fs[pick%len(fs)]
}

func putCmd(k, v string) []byte {
	data, _ := store.EncodeCommand(&sfv1.Command{Op: &sfv1.Command_Put{Put: &sfv1.PutOp{Key: k, Value: v}}})
	return data
}

// transfer calls TransferLeader on the node and flushes its outbox the way
// the node driver would.
func transfer(c *Cluster, from, to uint64) error {
	return c.TransferLeader(from, to)
}

// put writes k=v through node id and steps until it is acknowledged.
func put(c *Cluster, id uint64, k, v string, maxTicks int) bool {
	ok := false
	if c.Propose(id, putCmd(k, v), func(_ store.Result, r bool) { ok = r }) != nil {
		return false
	}
	for i := 0; i < maxTicks && !ok; i++ {
		c.Step()
	}
	return ok
}

func mustHoldAll(t *testing.T, c *Cluster, seed int64, want map[string]string) {
	t.Helper()
	for _, id := range c.ids {
		for k, v := range want {
			if got, ok := c.Nodes[id].SM.Get(k); !ok || got != v {
				t.Fatalf("seed %d: node %d lost acknowledged write %s=%s (got %q, present %v)", seed, id, k, v, got, ok)
			}
		}
	}
}

// TestTransferMovesLeadershipToTarget: on a quiet cluster the chosen
// follower becomes leader faster than any timeout-driven election could,
// at exactly the next term, after exactly one election.
func TestTransferMovesLeadershipToTarget(t *testing.T) {
	for seed := int64(1); seed <= 100; seed++ {
		cfg := DefaultConfig(seed)
		c := New(cfg)
		old := electAndSettle(c)
		if old == 0 {
			t.Fatalf("seed %d: cluster did not settle", seed)
		}
		target := followerOf(c, old, int(seed))
		termBefore := c.Nodes[old].Core.Status().Term
		electionsBefore := totalElections(c)

		if err := transfer(c, old, target); err != nil {
			t.Fatalf("seed %d: TransferLeader returned %v", seed, err)
		}
		ticks := 0
		for ticks < cfg.ElectionTick && c.Leader() != target {
			c.Step()
			ticks++
		}
		if c.Leader() != target {
			t.Fatalf("seed %d: node %d is not leader %d ticks after the transfer (leader is %d)", seed, target, ticks, c.Leader())
		}
		if got := c.Nodes[target].Core.Status().Term; got != termBefore+1 {
			t.Fatalf("seed %d: new leader's term is %d, want %d", seed, got, termBefore+1)
		}
		if got := totalElections(c) - electionsBefore; got != 1 {
			t.Fatalf("seed %d: %d elections were started, want exactly 1", seed, got)
		}
		run(c, 3*cfg.ElectionTick)
		if c.Leader() != target {
			t.Fatalf("seed %d: leadership did not stay with node %d", seed, target)
		}
		if r := c.Nodes[old].Core.Status().Role; r != raft.Follower {
			t.Fatalf("seed %d: old leader is %v, want follower", seed, r)
		}
		if !c.Converged() || len(c.Violations) > 0 {
			t.Fatalf("seed %d: not converged after transfer: %v", seed, c.Violations)
		}
	}
}

// TestTransferKeepsAcknowledgedWrites: writes acknowledged before the
// transfer survive it, the old leader refuses new writes while the transfer
// is pending, and the new leader accepts writes.
func TestTransferKeepsAcknowledgedWrites(t *testing.T) {
	for seed := int64(1); seed <= 50; seed++ {
		cfg := DefaultConfig(seed)
		c := New(cfg)
		old := electAndSettle(c)
		if old == 0 {
			t.Fatalf("seed %d: cluster did not settle", seed)
		}
		acked := map[string]string{}
		for i := 0; i < 20; i++ {
			k, v := fmt.Sprintf("before-%d", i), fmt.Sprint(i)
			if !put(c, old, k, v, 30) {
				t.Fatalf("seed %d: write %s was not acknowledged before the transfer", seed, k)
			}
			acked[k] = v
		}
		target := followerOf(c, old, int(seed))
		if err := transfer(c, old, target); err != nil {
			t.Fatalf("seed %d: TransferLeader returned %v", seed, err)
		}
		err := c.Propose(old, putCmd("during", "x"), func(store.Result, bool) {})
		if !errors.Is(err, raft.ErrTransferInProgress) {
			t.Fatalf("seed %d: Propose during a transfer returned %v, want ErrTransferInProgress", seed, err)
		}
		for i := 0; i < 3*cfg.ElectionTick && c.Leader() != target; i++ {
			c.Step()
		}
		if c.Leader() != target {
			t.Fatalf("seed %d: transfer did not complete", seed)
		}
		for i := 0; i < 20; i++ {
			k, v := fmt.Sprintf("after-%d", i), fmt.Sprint(i)
			if !put(c, target, k, v, 30) {
				t.Fatalf("seed %d: new leader did not acknowledge %s", seed, k)
			}
			acked[k] = v
		}
		run(c, 50)
		if !c.Converged() || !c.StatesEqual() || len(c.Violations) > 0 {
			t.Fatalf("seed %d: not converged: %v", seed, c.Violations)
		}
		mustHoldAll(t, c, seed, acked)
	}
}

// TestTransferCatchesUpLaggingTarget: the target missed entries while it was
// cut off. The leader must replicate them before it lets the target run,
// otherwise the target's vote requests are rejected for a stale log and the
// cluster needs more than one election.
func TestTransferCatchesUpLaggingTarget(t *testing.T) {
	lagging := 0
	for seed := int64(1); seed <= 50; seed++ {
		cfg := DefaultConfig(seed)
		c := New(cfg)
		old := electAndSettle(c)
		if old == 0 {
			t.Fatalf("seed %d: cluster did not settle", seed)
		}
		target := followerOf(c, old, int(seed))
		var rest []uint64
		for _, id := range c.ids {
			if id != target {
				rest = append(rest, id)
			}
		}
		c.Partition([]uint64{target}, rest)
		acked := map[string]string{}
		for i := 0; i < 30; i++ {
			k, v := fmt.Sprintf("k%d", i), fmt.Sprint(i)
			if !put(c, old, k, v, 30) {
				t.Fatalf("seed %d: majority could not commit %s", seed, k)
			}
			acked[k] = v
		}
		if c.Leader() != old {
			continue // leadership moved during the partition; not this test's case
		}
		c.Heal()
		st := c.Nodes[old].Core.Status()
		if st.Progress[target].Match >= st.LastIndex {
			continue
		}
		lagging++
		electionsBefore := totalElections(c)
		if err := transfer(c, old, target); err != nil {
			t.Fatalf("seed %d: TransferLeader returned %v", seed, err)
		}
		for i := 0; i < 3*cfg.ElectionTick && c.Leader() != target; i++ {
			c.Step()
		}
		if c.Leader() != target {
			t.Fatalf("seed %d: lagging target %d did not become leader (leader is %d)", seed, target, c.Leader())
		}
		if got := totalElections(c) - electionsBefore; got != 1 {
			t.Fatalf("seed %d: %d elections were started, want exactly 1 (was the target told to run before it caught up?)", seed, got)
		}
		run(c, 50)
		if !c.Converged() || !c.StatesEqual() || len(c.Violations) > 0 {
			t.Fatalf("seed %d: not converged: %v", seed, c.Violations)
		}
		mustHoldAll(t, c, seed, acked)
	}
	if lagging == 0 {
		t.Fatal("no seed produced a lagging target; test is vacuous")
	}
}

// TestTransferAbortsWhenTargetIsDown: a transfer to a dead node must not
// leave the cluster without a writable leader.
func TestTransferAbortsWhenTargetIsDown(t *testing.T) {
	for seed := int64(1); seed <= 50; seed++ {
		cfg := DefaultConfig(seed)
		c := New(cfg)
		old := electAndSettle(c)
		if old == 0 {
			t.Fatalf("seed %d: cluster did not settle", seed)
		}
		target := followerOf(c, old, int(seed))
		termBefore := c.Nodes[old].Core.Status().Term
		c.Crash(target)
		if err := transfer(c, old, target); err != nil {
			t.Fatalf("seed %d: TransferLeader returned %v", seed, err)
		}
		err := c.Propose(old, putCmd("blocked", "x"), func(store.Result, bool) {})
		if !errors.Is(err, raft.ErrTransferInProgress) {
			t.Fatalf("seed %d: Propose during a transfer returned %v, want ErrTransferInProgress", seed, err)
		}
		run(c, cfg.ElectionTick+2)
		st := c.Nodes[old].Core.Status()
		if st.Role != raft.Leader || st.Term != termBefore {
			t.Fatalf("seed %d: old leader is %v at term %d, want leader at term %d", seed, st.Role, st.Term, termBefore)
		}
		if !put(c, old, "after-abort", "y", 30) {
			t.Fatalf("seed %d: leader did not accept writes after the transfer timed out", seed)
		}
	}
}

// TestTransferRejectsInvalidRequests covers the argument checks and makes
// sure a rejected call leaves no transfer pending.
func TestTransferRejectsInvalidRequests(t *testing.T) {
	c := New(DefaultConfig(3))
	leader := electAndSettle(c)
	if leader == 0 {
		t.Fatal("cluster did not settle")
	}
	follower := followerOf(c, leader, 0)

	var nle *raft.NotLeaderError
	if err := transfer(c, follower, leader); !errors.As(err, &nle) {
		t.Fatalf("TransferLeader on a follower returned %v, want *NotLeaderError", err)
	}
	if err := transfer(c, leader, leader); err == nil {
		t.Fatal("TransferLeader to the leader itself returned nil")
	}
	if err := transfer(c, leader, 99); err == nil {
		t.Fatal("TransferLeader to an unknown node returned nil")
	}
	if !put(c, leader, "still-writable", "1", 30) {
		t.Fatal("a rejected transfer left the leader refusing writes")
	}
}

// TestTransferRandomized mixes transfers with partitions, message loss and
// writes, then checks the safety properties the simulator tracks (one leader
// per term, identical applied logs), convergence, and that no acknowledged
// write was lost.
func TestTransferRandomized(t *testing.T) {
	n := seeds(t)
	for s := 1; s <= n; s++ {
		seed := int64(s)
		rng := rand.New(rand.NewSource(seed * 7907))
		cfg := DefaultConfig(seed)
		cfg.DropRate = rng.Float64() * 0.03
		cfg.MaxDelay = 1 + rng.Intn(3)
		c := New(cfg)
		acked := map[string]string{}
		transfers, completed := 0, 0
		var pendingTarget uint64
		pendingSince := 0
		for tick := 0; tick < 1500; tick++ {
			switch r := rng.Intn(1000); {
			case r < 40:
				if l := c.Leader(); l != 0 {
					to := c.ids[rng.Intn(len(c.ids))]
					if transfer(c, l, to) == nil {
						transfers++
						pendingTarget, pendingSince = to, tick
					}
				}
			case r < 45:
				perm := rng.Perm(len(c.ids))
				k := 1 + rng.Intn(len(c.ids)-1)
				var a, b []uint64
				for j, p := range perm {
					if j < k {
						a = append(a, c.ids[p])
					} else {
						b = append(b, c.ids[p])
					}
				}
				c.Partition(a, b)
			case r < 60:
				c.Heal()
			}
			if l := c.Leader(); l != 0 {
				k, v := fmt.Sprintf("s%d-t%d", seed, tick), fmt.Sprint(tick)
				_ = c.Propose(l, putCmd(k, v), func(_ store.Result, ok bool) {
					if ok {
						acked[k] = v
					}
				})
			}
			c.Step()
			if pendingTarget != 0 {
				if c.Leader() == pendingTarget {
					completed++
					pendingTarget = 0
				} else if tick-pendingSince > 3*cfg.ElectionTick {
					pendingTarget = 0
				}
			}
		}
		c.Heal()
		c.SetDropRate(0)
		for i := 0; i < 2000 && !(c.Converged() && i > 200); i++ {
			c.Step()
		}
		if len(c.Violations) > 0 {
			t.Fatalf("seed %d: safety violations: %v", seed, c.Violations)
		}
		if !c.Converged() || !c.StatesEqual() {
			t.Fatalf("seed %d: cluster did not converge after healing", seed)
		}
		mustHoldAll(t, c, seed, acked)
		if len(acked) < 100 {
			t.Fatalf("seed %d: only %d writes were acknowledged; transfers are starving the cluster", seed, len(acked))
		}
		if completed == 0 {
			t.Fatalf("seed %d: none of %d transfers completed", seed, transfers)
		}
		t.Logf("seed %d: %d transfers requested, %d completed, %d writes acknowledged", seed, transfers, completed, len(acked))
	}
}
