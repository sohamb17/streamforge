package raftsim

import "testing"

// TestOneWayPartitionDoesNotDisruptLeader: the leader's messages to one
// follower are dropped, but that follower can still reach everyone. On an
// idle cluster its log stays up to date, so PreVote alone would not stop it:
// it times out, wins pre-votes, and forces an election at a higher term.
// The CheckQuorum lease (followers that heard from a live leader recently
// ignore vote requests) is what keeps the leader in place. Without this test,
// removing the lease check went unnoticed by the mutation suite.
func TestOneWayPartitionDoesNotDisruptLeader(t *testing.T) {
	for seed := int64(1); seed <= 30; seed++ {
		cfg := DefaultConfig(seed)
		c := New(cfg)
		leader := electAndSettle(c)
		if leader == 0 {
			t.Fatalf("seed %d: cluster did not settle", seed)
		}
		cut := followerOf(c, leader, int(seed))
		termBefore := c.Nodes[leader].Core.Status().Term
		electionsBefore := totalElections(c)

		c.blocked[[2]uint64{leader, cut}] = true // leader -> cut only
		run(c, 20*cfg.ElectionTick)

		if got := c.Leader(); got != leader {
			t.Fatalf("seed %d: leader changed from %d to %d after a one-way cut to node %d", seed, leader, got, cut)
		}
		if got := c.Nodes[leader].Core.Status().Term; got != termBefore {
			t.Fatalf("seed %d: term moved from %d to %d; node %d disrupted the cluster", seed, termBefore, got, cut)
		}
		if got := totalElections(c) - electionsBefore; got != 0 {
			t.Fatalf("seed %d: %d elections started during the one-way cut", seed, got)
		}
		c.Heal()
		run(c, 5*cfg.ElectionTick)
		if !c.Converged() || len(c.Violations) > 0 {
			t.Fatalf("seed %d: did not converge after healing: %v", seed, c.Violations)
		}
	}
}
