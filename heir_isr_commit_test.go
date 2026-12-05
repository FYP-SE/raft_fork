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

// O7 heirraft-isr, plan step 3 -- leader commit rule (the model-checked
// "strict" rule): a commit needs the current heir's ack (R2) and counts a
// follower only if its latest successful MsgAppResp this term echoed the
// current heir announcement seq (R3, also when no heir is announced).

// newCommitLeader returns a term-2 leader 1 of an n-voter cluster (HeirISR as
// given, HeirElection on, no scorer-driven heir selection since nothing ticks)
// whose own-term empty entry is acked, and so committed, by every voter, with
// the outbox drained.
func newCommitLeader(t *testing.T, n int, isr bool) *raft {
	t.Helper()
	peers := make([]uint64, n)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	cfg := newTestConfig(1, 10, 1, newTestMemoryStorage(withPeers(peers...)))
	cfg.StabilityScorer = stability.ConstScorer(200)
	cfg.HeirElection = true
	cfg.HeirLease = true
	cfg.GracefulHandover = true
	cfg.HeirISR = isr
	r := newRaft(cfg)
	r.becomeFollower(1, None)
	r.becomeCandidate()
	r.becomeLeader()
	if r.Term != 2 {
		t.Fatalf("term = %d, want 2", r.Term)
	}
	li := r.raftLog.lastIndex()
	selfAckAt(t, r, li)
	for _, id := range peers[1:] {
		ackAt(t, r, id, li, nil)
	}
	if r.raftLog.committed != li {
		t.Fatalf("setup: committed = %d, want %d", r.raftLog.committed, li)
	}
	r.readMessages()
	return r
}

func seqp(s uint64) *uint64 { return &s }

// ackAt delivers a successful MsgAppResp from `from` for index idx.
func ackAt(t *testing.T, r *raft, from, idx uint64, seq *uint64) {
	t.Helper()
	err := r.Step(&pb.Message{From: new(from), To: new(r.id), Type: pb.MsgAppResp.Enum(),
		Term: new(r.Term), Index: new(idx), BeliefSeq: seq})
	if err != nil {
		t.Fatal(err)
	}
}

// selfAckAt is the leader's own append acknowledgement (normally sent via
// msgsAfterAppend and stepped by advance).
func selfAckAt(t *testing.T, r *raft, idx uint64) {
	t.Helper()
	ackAt(t, r, r.id, idx, nil)
}

// propose appends one entry and the leader's self-ack; returns its index.
func propose(t *testing.T, r *raft) uint64 {
	t.Helper()
	if err := r.Step(&pb.Message{From: new(r.id), To: new(r.id), Type: pb.MsgProp.Enum(),
		Entries: []*pb.Entry{{Data: []byte("e")}}}); err != nil {
		t.Fatal(err)
	}
	e := r.raftLog.lastIndex()
	selfAckAt(t, r, e)
	return e
}

func wantCommitted(t *testing.T, r *raft, e uint64, want bool) {
	t.Helper()
	got := r.raftLog.committed >= e
	if got != want {
		t.Fatalf("committed=%d for entry %d: committed(e)=%v, want %v", r.raftLog.committed, e, got, want)
	}
}

// wantNotCommittedAnywhere asserts neither the log nor a fresh evaluation of
// the commit rule covers e.
func wantNotCommittedAnywhere(t *testing.T, r *raft, e uint64) {
	t.Helper()
	wantCommitted(t, r, e, false)
	if ci := r.committedIndex(); ci >= e {
		t.Fatalf("committedIndex() = %d covers entry %d", ci, e)
	}
	if r.maybeCommit() {
		t.Fatalf("maybeCommit advanced commit to %d", r.raftLog.committed)
	}
}

func TestHeirISR_Commit_C1_NoHeirSeq0MajorityCommits(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	e := propose(t, r)
	wantCommitted(t, r, e, false)
	ackAt(t, r, 2, e, nil)
	wantCommitted(t, r, e, true)
}

func TestHeirISR_Commit_C2_HeirAckRequired(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	r.changeHeir(3)
	e := propose(t, r)
	ackAt(t, r, 2, e, seqp(1))
	wantNotCommittedAnywhere(t, r, e)
	ackAt(t, r, 3, e, seqp(1))
	wantCommitted(t, r, e, true)
}

func TestHeirISR_Commit_C3_StaleSeqNotCounted_SeqOnlyAckCommits(t *testing.T) {
	r := newCommitLeader(t, 5, true)
	r.changeHeir(3)
	e := propose(t, r)
	ackAt(t, r, 3, e, seqp(1))
	ackAt(t, r, 2, e, nil)
	ackAt(t, r, 4, e, nil)
	wantNotCommittedAnywhere(t, r, e)
	// Same index, newer echoed seq: Match does not move, only the seq does.
	ackAt(t, r, 2, e, seqp(1))
	wantCommitted(t, r, e, true)
}

func TestHeirISR_Commit_C4_DropRequiresNewSeq(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	r.changeHeir(2)
	r.changeHeir(None)
	if r.heirSeq != 2 || r.heir != None {
		t.Fatalf("heirSeq=%d heir=%d", r.heirSeq, r.heir)
	}
	e := propose(t, r)
	ackAt(t, r, 3, e, seqp(1))
	wantNotCommittedAnywhere(t, r, e)
	ackAt(t, r, 3, e, seqp(2))
	wantCommitted(t, r, e, true)
}

func TestHeirISR_Commit_C5_AckSeqMonotone(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	e := propose(t, r)
	ackAt(t, r, 2, e, seqp(2))
	ackAt(t, r, 2, e, seqp(1)) // delayed
	pr := r.trk.Progress[2]
	if !pr.HeirAcked || pr.HeirAckSeq != 2 {
		t.Fatalf("HeirAcked=%v HeirAckSeq=%d, want true/2", pr.HeirAcked, pr.HeirAckSeq)
	}
}

func TestHeirISR_Commit_C6_RejectDoesNotRecord(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	// Fresh term so no follower has acked yet.
	r.becomeFollower(r.Term+1, None)
	r.becomeCandidate()
	r.becomeLeader()
	e := r.raftLog.lastIndex()
	err := r.Step(&pb.Message{From: new(uint64(2)), To: new(uint64(1)), Type: pb.MsgAppResp.Enum(),
		Term: new(r.Term), Index: new(e), Reject: new(true), RejectHint: new(uint64(0)), BeliefSeq: seqp(1)})
	if err != nil {
		t.Fatal(err)
	}
	if pr := r.trk.Progress[2]; pr.HeirAcked || pr.HeirAckSeq != 0 {
		t.Fatalf("reject recorded: HeirAcked=%v HeirAckSeq=%d", pr.HeirAcked, pr.HeirAckSeq)
	}
}

func TestHeirISR_Commit_C7_NewTermResetsAck(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	for _, id := range []uint64{2, 3} {
		if !r.trk.Progress[id].HeirAcked {
			t.Fatalf("setup: %d not acked", id)
		}
	}
	r.becomeFollower(r.Term+1, None)
	r.becomeCandidate()
	r.becomeLeader()
	for _, id := range []uint64{2, 3} {
		if pr := r.trk.Progress[id]; pr.HeirAcked || pr.HeirAckSeq != 0 {
			t.Fatalf("node %d: HeirAcked=%v HeirAckSeq=%d after new term", id, pr.HeirAcked, pr.HeirAckSeq)
		}
	}
	// A follower whose Match covers the entry but who has not acked this
	// term is not counted.
	li := r.raftLog.lastIndex()
	selfAckAt(t, r, li)
	r.trk.Progress[2].Match = li
	if ci := r.committedIndex(); ci >= li {
		t.Fatalf("committedIndex() = %d counted an unacked follower (last %d)", ci, li)
	}
	ackAt(t, r, 3, li, nil)
	wantCommitted(t, r, li, true)
}

func TestHeirISR_Commit_C8_HeirMissingFromProgressBlocks(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	r.changeHeir(9)
	if _, ok := r.trk.Progress[9]; ok {
		t.Fatal("9 unexpectedly tracked")
	}
	e := propose(t, r)
	ackAt(t, r, 2, e, seqp(1))
	ackAt(t, r, 3, e, seqp(1))
	wantNotCommittedAnywhere(t, r, e)
}

func TestHeirISR_Commit_C9_FlagOffUnchanged(t *testing.T) {
	r := newCommitLeader(t, 5, false)
	r.changeHeir(3) // heir selected, but ISR off: no seq, no R2, no strictness
	if r.heirSeq != 0 {
		t.Fatalf("heirSeq = %d with ISR off", r.heirSeq)
	}
	e := propose(t, r)
	ackAt(t, r, 3, e, seqp(1))
	wantCommitted(t, r, e, false)
	ackAt(t, r, 2, e, nil)
	wantCommitted(t, r, e, true) // self + 3 + 2 = stock majority of 5

	// committedIndex() is exactly trk.Committed() with the flag off.
	r2 := newCommitLeader(t, 5, false)
	check := func(label string) {
		t.Helper()
		if got, want := r2.committedIndex(), r2.trk.Committed(); got != want {
			t.Fatalf("%s: committedIndex()=%d, trk.Committed()=%d", label, got, want)
		}
	}
	check("fresh")
	r2.changeHeir(2)
	e2 := propose(t, r2)
	check("proposed")
	ackAt(t, r2, 4, e2, nil)
	check("one ack")
	ackAt(t, r2, 5, e2, nil)
	check("two acks")
	r2.changeHeir(None)
	check("heir dropped")
	r2.trk.Progress[2].Match = e2
	check("heir caught up")
}

// --- TLC counterexample replays (leader side). Each asserts the entry is
// NOT committed where the model's weaker rule committed it.

// Trace: tla/o7_traces/witness_naive5_naive.txt (model "naive" committed e
// with {S1,S3,S4} after the heir moved 2 -> 3).
func TestHeirISR_TLC_naive5(t *testing.T) {
	r := newCommitLeader(t, 5, true)
	r.changeHeir(2) // seq 1
	li := r.raftLog.lastIndex()
	ackAt(t, r, 4, li, seqp(1))
	ackAt(t, r, 5, li, seqp(1))
	e := propose(t, r)
	ackAt(t, r, 4, e, seqp(1))
	r.changeHeir(3) // seq 2
	ackAt(t, r, 3, e, seqp(2))
	wantNotCommittedAnywhere(t, r, e)
}

// Trace: tla/o7_traces/witness_gap3_doc.txt (model "doc" committed e with
// {S1,S3}). S3's ack is recorded without a commit attempt: the model's commit
// is a separate action, whereas this implementation commits as soon as an ack
// completes a quorum (and would have committed e at that ack, legitimately,
// because heir=None and seq=0 matched then). The model state is therefore
// injected directly into Progress.
func TestHeirISR_TLC_gap3(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	e := propose(t, r)
	pr := r.trk.Progress[3]
	pr.MaybeUpdate(e)
	pr.HeirAcked, pr.HeirAckSeq = true, 0
	r.changeHeir(2)    // seq 1, S3's ack of it lost
	r.changeHeir(None) // seq 2
	wantNotCommittedAnywhere(t, r, e)
}

// Trace: tla/o7_traces/bfs_mid_naive.txt.
func TestHeirISR_TLC_bfs_naive(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	e := propose(t, r)
	r.changeHeir(2) // seq 1
	ackAt(t, r, 3, e, seqp(1))
	r.changeHeir(3) // seq 2
	wantNotCommittedAnywhere(t, r, e)
	ackAt(t, r, 3, e, seqp(2))
	wantCommitted(t, r, e, true) // heir 3 holds e and S3 echoed seq 2
}

// Trace: tla/o7_results/bfs_mid_doc.out. Same injection rationale as gap3
// (an ack at seq 0 with heir=None would commit immediately here).
func TestHeirISR_TLC_bfs_doc(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	e := propose(t, r)
	pr := r.trk.Progress[3]
	pr.MaybeUpdate(e)
	pr.HeirAcked, pr.HeirAckSeq = true, 0
	r.changeHeir(2)
	r.changeHeir(3) // seq 2
	wantNotCommittedAnywhere(t, r, e)
}
