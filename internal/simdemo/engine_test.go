package simdemo

import "testing"

// TestEngineSurvivesEveryFault runs the browser simulation for several
// simulated minutes, injecting each fault in turn, and requires every
// linearizability window to pass and the oracle to find no mismatches.
func TestEngineSurvivesEveryFault(t *testing.T) {
	e, err := New(1)
	if err != nil {
		t.Fatal(err)
	}
	e.Advance(0)
	for i := 0; i < 50; i++ {
		e.Advance(200) // 10 s warm-up
	}
	actions := []string{"kill-leader", "transfer-leader", "partition", "pause-leader", "kill-follower", "kill-worker", "redeliver", "lossy-network"}
	for _, a := range actions {
		if msg := e.Chaos(a); msg != "" {
			t.Fatalf("%s refused: %s", a, msg)
		}
		for i := 0; i < 100; i++ { // 20 s: fault, heal, cooldown
			e.Advance(200)
		}
	}
	for i := 0; i < 100; i++ {
		e.Advance(200)
	}
	s := e.Snapshot()
	if len(s.Checks.Linz) < 5 {
		t.Fatalf("only %d linearizability windows", len(s.Checks.Linz))
	}
	ops, chaos := 0, 0
	for _, w := range s.Checks.Linz {
		if w.Verdict != "ok" {
			t.Fatalf("window ending %d: %s", w.End, w.Verdict)
		}
		ops += w.Ops
		if w.DuringChaos {
			chaos++
		}
	}
	if s.Checks.Oracle.TotalBad != 0 || s.Checks.Oracle.TotalChecks == 0 {
		t.Fatalf("oracle: %+v", s.Checks.Oracle)
	}
	if s.Leader == 0 || len(s.Zones) < 50 {
		t.Fatalf("leader %d, %d zones", s.Leader, len(s.Zones))
	}
	t.Logf("%d windows (%d during faults), %d ops linearizable; oracle %d zone checks, 0 bad; %d zones; dups ignored %.0f; term %d",
		len(s.Checks.Linz), chaos, ops, s.Checks.Oracle.TotalChecks, len(s.Zones), s.Ingest.DuplicatesIgnored, s.Term)
}

// TestHandoverMovesLeadershipQuickly: the dashboard's "Hand over leadership"
// button moves leadership to another node well within one election timeout
// of simulated time, and the linearizability and oracle checks stay clean.
func TestHandoverMovesLeadershipQuickly(t *testing.T) {
	e, err := New(7)
	if err != nil {
		t.Fatal(err)
	}
	e.Advance(0)
	for i := 0; i < 50; i++ {
		e.Advance(200)
	}
	old := e.leader()
	if old == 0 {
		t.Fatal("no leader after warm-up")
	}
	if msg := e.Chaos("transfer-leader"); msg != "" {
		t.Fatalf("transfer-leader refused: %s", msg)
	}
	start := e.SimMs
	for i := 0; i < 100 && (e.leader() == old || e.leader() == 0); i++ {
		e.Advance(10)
	}
	if l := e.leader(); l == old || l == 0 {
		t.Fatalf("leadership did not move from node %d (leader now %d)", old, l)
	}
	took := e.SimMs - start
	t.Logf("handover %d -> %d took %d simulated ms", old, e.leader(), took)
	for i := 0; i < 100; i++ {
		e.Advance(200)
	}
	s := e.Snapshot()
	for _, w := range s.Checks.Linz {
		if w.Verdict != "ok" {
			t.Fatalf("window ending %d: %s", w.End, w.Verdict)
		}
	}
	if s.Checks.Oracle.TotalBad != 0 {
		t.Fatalf("oracle: %+v", s.Checks.Oracle)
	}
}
