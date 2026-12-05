// Copyright 2026 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package raft

import (
	"testing"

	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/stability"
)

// O7 heirraft-isr, plan step 4 -- end-to-end replays of the TLC model-checker
// counterexample scenarios (tla/o7_traces) through the real raft code: leader
// commit rule (R2/R3), belief adoption and the relaxed vote (R4) together.
// The leader-only replays are in heir_isr_commit_test.go. Here message
// delivery is driven by hand so each step of the trace is reproduced, and the
// assertion is the safety invariant (NoCommittedLossInv), not a specific
// winner: every entry any node has committed is present, with the same term,
// in the log of whoever becomes the new leader.

type tlcCluster struct {
	t     *testing.T
	nodes map[uint64]*raft
	n     uint64
}

// newTLCCluster builds an n-voter ISR cluster at term 1 and elects node 1
// (term 2) with every node reachable, so each log holds the leader's own-term
// entry, committed everywhere.
func newTLCCluster(t *testing.T, n int) *tlcCluster {
	t.Helper()
	peers := make([]uint64, n)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	c := &tlcCluster{t: t, nodes: map[uint64]*raft{}, n: uint64(n)}
	for _, id := range peers {
		storage := newTestMemoryStorage(withPeers(peers...))
		if err := storage.SetHardState(&pb.HardState{Term: new(uint64(1))}); err != nil {
			t.Fatal(err)
		}
		cfg := newTestConfig(id, 10, 1, storage)
		cfg.StabilityScorer = stability.ConstScorer(200)
		cfg.HeirElection = true
		cfg.HeirLease = true
		cfg.GracefulHandover = true
		cfg.HeirISR = true
		c.nodes[id] = newRaft(cfg)
	}
	all := map[uint64]bool{}
	for _, id := range peers {
		all[id] = true
	}
	c.hup(1, all)
	l := c.nodes[1]
	if l.state != StateLeader || l.Term != 2 {
		t.Fatalf("setup: node 1 state=%v term=%d, want leader at 2", l.state, l.Term)
	}
	for id, r := range c.nodes {
		if r.raftLog.committed != l.raftLog.lastIndex() {
			t.Fatalf("setup: node %d committed=%d, want %d", id, r.raftLog.committed, l.raftLog.lastIndex())
		}
	}
	return c
}

// settle delivers msgs and everything they cause, only between nodes in up.
func (c *tlcCluster) settle(msgs []*pb.Message, up map[uint64]bool) {
	for len(msgs) > 0 {
		m := msgs[0]
		msgs = msgs[1:]
		if !up[m.GetFrom()] || !up[m.GetTo()] {
			continue
		}
		p := c.nodes[m.GetTo()]
		_ = p.Step(m)
		msgs = append(msgs, p.readMessages()...)
	}
}

func (c *tlcCluster) hup(id uint64, up map[uint64]bool) {
	r := c.nodes[id]
	if err := r.Step(&pb.Message{From: new(id), To: new(id), Type: pb.MsgHup.Enum()}); err != nil {
		c.t.Fatal(err)
	}
	c.settle(r.readMessages(), up)
}

// deliver steps those of msgs addressed to `to` into it and returns what it
// then emits (nothing is routed further).
func (c *tlcCluster) deliver(to uint64, msgs []*pb.Message) []*pb.Message {
	var out []*pb.Message
	for _, m := range msgs {
		if m.GetTo() != to {
			continue
		}
		if err := c.nodes[to].Step(m); err != nil {
			c.t.Fatal(err)
		}
		out = append(out, c.nodes[to].readMessages()...)
	}
	return out
}

func (c *tlcCluster) propose(leader uint64) (idx uint64, msgs []*pb.Message) {
	r := c.nodes[leader]
	if err := r.Step(&pb.Message{From: new(leader), To: new(leader), Type: pb.MsgProp.Enum(),
		Entries: []*pb.Entry{{Data: []byte("e")}}}); err != nil {
		c.t.Fatal(err)
	}
	return r.raftLog.lastIndex(), r.readMessages()
}

func (c *tlcCluster) changeHeir(leader, heir uint64) []*pb.Message {
	r := c.nodes[leader]
	r.changeHeir(heir)
	return r.readMessages()
}

// committedSnapshot records, per node, the (index, term) of every entry that
// node has committed right now.
func (c *tlcCluster) committedSnapshot() map[uint64]map[uint64]uint64 {
	snap := map[uint64]map[uint64]uint64{}
	for id, r := range c.nodes {
		snap[id] = map[uint64]uint64{}
		for i := uint64(1); i <= r.raftLog.committed; i++ {
			term, err := r.raftLog.term(i)
			if err != nil {
				c.t.Fatalf("node %d term(%d): %v", id, i, err)
			}
			snap[id][i] = term
		}
	}
	return snap
}

// wantNoCommittedLoss is NoCommittedLossInv for a given new leader: every
// entry committed by any node in snap is in the leader's log with the same
// term. snap must be taken before the election, since the new leader's own
// commits legitimately reuse indices of uncommitted entries.
func (c *tlcCluster) wantNoCommittedLoss(snap map[uint64]map[uint64]uint64, leader *raft) {
	c.t.Helper()
	for id, ents := range snap {
		for i, want := range ents {
			got, err := leader.raftLog.term(i)
			if err != nil || got != want {
				c.t.Fatalf("NoCommittedLoss violated: node %d committed %d/%d, new leader %d has term %d (err %v)",
					id, i, want, leader.id, got, err)
			}
		}
	}
}

// campaignAndCheck treats node 1 as crashed (never delivered to or from
// again), has `cand` campaign among the others, then, if someone became a
// leader, checks the invariant against the pre-election committed entries.
// It returns the leader, or nil.
func (c *tlcCluster) campaignAndCheck(cand uint64) *raft {
	c.t.Helper()
	snap := c.committedSnapshot()
	up := map[uint64]bool{}
	for id := uint64(2); id <= c.n; id++ {
		up[id] = true
	}
	c.hup(cand, up)
	for id := uint64(2); id <= c.n; id++ {
		if r := c.nodes[id]; r.state == StateLeader {
			c.t.Logf("node %d became leader at term %d; its last entry %+v", id, r.Term, r.raftLog.lastEntryID())
			c.wantNoCommittedLoss(snap, r)
			return r
		}
	}
	c.t.Logf("node %d did not become leader", cand)
	return nil
}

// Trace: tla/o7_traces/bfs_mid_naive.txt. heir 2 announced and e replicated to
// 3 only; heir then moves to 3. Node 2, lacking e, campaigns after the leader
// crashes.
func TestHeirISR_TLC_E2E_bfs_naive(t *testing.T) {
	c := newTLCCluster(t, 3)
	l := c.nodes[1]
	ann1 := c.changeHeir(1, 2) // seq 1, heir 2
	e, app := c.propose(1)
	resp := c.deliver(3, append(ann1, app...)) // announcement and e reach 3 only
	c.deliver(1, resp)
	if l.raftLog.committed >= e {
		t.Fatalf("e committed with heir 2 lacking it")
	}
	ann2 := c.changeHeir(1, 3) // seq 2, heir 3
	resp = c.deliver(3, ann2)
	c.deliver(1, resp)
	// Heir 3 holds e and echoed seq 2: committing e on leader 1 is legitimate
	// here. The invariant below is what must hold either way.
	t.Logf("e committed on leader 1 before the crash: %v", l.raftLog.committed >= e)
	if c.nodes[2].raftLog.lastIndex() >= e {
		t.Fatal("setup: node 2 must lack e")
	}
	c.campaignAndCheck(2)
}

// Trace: tla/o7_traces/witness_gap3_{naive,doc}.txt. Node 3 acks e at seq 0
// (heir none); the ack is delayed past two heir changes. Heir 2's
// announcement reaches 3 but its response is lost; the later drop is not
// delivered to 3 at all. The stale ack must not commit e, and node 3 (still
// believing heir 2) may vote for node 2, which lacks e.
func TestHeirISR_TLC_E2E_gap3(t *testing.T) {
	c := newTLCCluster(t, 3)
	l := c.nodes[1]
	e, app := c.propose(1) // heir none, seq 0
	staleAck := c.deliver(3, app)
	ann1 := c.changeHeir(1, 2) // seq 1
	c.deliver(3, ann1)         // response lost
	c.changeHeir(1, None)      // seq 2, never reaches 3
	c.deliver(1, staleAck)     // the seq-0 ack arrives only now
	if l.raftLog.committed >= e {
		t.Fatalf("e committed on the strength of a stale seq-0 ack")
	}
	if b := c.nodes[3].isrBelief; b != (heirBelief{term: 2, seq: 1, heir: 2}) {
		t.Fatalf("setup: node 3 belief = %+v, want {2 1 2}", b)
	}
	c.campaignAndCheck(2)
}

// Trace: tla/o7_traces/witness_naive5_naive.txt (5 voters). Heir 2 is
// announced to 4 and 5; e reaches 4 and 3; heir moves to 3 (seq 2) and only 3
// hears it. Node 2 then campaigns; 4 (holding e, believing heir 2) and 5 vote.
func TestHeirISR_TLC_E2E_naive5(t *testing.T) {
	c := newTLCCluster(t, 5)
	l := c.nodes[1]
	ann1 := c.changeHeir(1, 2) // seq 1
	for _, id := range []uint64{4, 5} {
		c.deliver(1, c.deliver(id, ann1))
	}
	e, app := c.propose(1)
	resp4 := c.deliver(4, app)
	resp3 := c.deliver(3, app)
	c.deliver(1, resp4)
	ann2 := c.changeHeir(1, 3) // seq 2
	resp3 = append(resp3, c.deliver(3, ann2)...)
	c.deliver(1, resp3)
	if l.raftLog.committed >= e {
		t.Fatalf("e committed with only {1,3} valid in the commit set of 5")
	}
	if c.nodes[2].raftLog.lastIndex() >= e || c.nodes[5].raftLog.lastIndex() >= e {
		t.Fatal("setup: nodes 2 and 5 must lack e")
	}
	c.campaignAndCheck(2)
}
