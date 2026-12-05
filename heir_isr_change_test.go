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
	"fmt"
	"math/bits"
	"strings"
	"testing"
	"time"

	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/stability"
)

// O7 heirraft-isr, plan step 5.
//
// R5 (safe heir change): with HeirISR on, a heir may only be (re)set while the
// leader's commit index is an own-term entry the candidate already holds
// (isrCanSetHeir); changeHeir enforces it for every caller, otherwise it
// drops the heir.
//
// R6 (heir drop on ack lag): with HeirISR on, the heir is dropped once it has
// not acked the entry blocking commit (one a strict majority acked) for
// HeirISRDropTicks heartbeat intervals; the dropped follower must re-earn
// eligibility.

// isrCapLogger records Infof/Warningf lines; everything else is discarded.
type isrCapLogger struct {
	Logger
	lines []string
}

func (l *isrCapLogger) Infof(f string, a ...any) { l.lines = append(l.lines, fmt.Sprintf(f, a...)) }
func (l *isrCapLogger) Warningf(f string, a ...any) {
	l.lines = append(l.lines, fmt.Sprintf(f, a...))
}

func (l *isrCapLogger) has(sub string) bool {
	for _, s := range l.lines {
		if strings.Contains(s, sub) {
			return true
		}
	}
	return false
}

// newISRChangeLeader returns a leader 1 of an n-voter cluster (ET 10, HB 1,
// HeirElection on, HeirISR as given) whose own-term empty entry is acked by
// every voter, with the outbox drained. dropTicks is Config.HeirISRDropTicks.
func newISRChangeLeader(t *testing.T, n int, isr bool, dropTicks int) (*raft, *isrCapLogger) {
	t.Helper()
	peers := make([]uint64, n)
	for i := range peers {
		peers[i] = uint64(i + 1)
	}
	lg := &isrCapLogger{Logger: discardLogger}
	cfg := newTestConfig(1, 10, 1, newTestMemoryStorage(withPeers(peers...)))
	cfg.Logger = lg
	cfg.StabilityScorer = stability.ConstScorer(200)
	cfg.HeirElection = true
	cfg.HeirLease = false
	cfg.HeirLogPriority = false
	cfg.GracefulHandover = false
	cfg.HeirISR = isr
	cfg.HeirISRDropTicks = dropTicks
	r := newRaft(cfg)
	r.becomeFollower(1, None)
	r.becomeCandidate()
	r.becomeLeader()
	li := r.raftLog.lastIndex()
	selfAckAt(t, r, li)
	for _, id := range peers[1:] {
		ackAt(t, r, id, li, nil)
	}
	if r.raftLog.committed != li {
		t.Fatalf("setup: committed = %d, want %d", r.raftLog.committed, li)
	}
	r.readMessages()
	return r, lg
}

func msgAppRespFor(r *raft, from, idx uint64) *pb.Message {
	return &pb.Message{From: new(from), To: new(r.id), Type: pb.MsgAppResp.Enum(),
		Term: new(r.Term), Index: new(idx), BeliefSeq: new(r.heirSeq)}
}

// fAck delivers a MsgAppResp for idx from a follower that echoes the leader's
// current heir seq; score < 0 omits the stability score (the follower then
// never counts as in sync, so is never a heir candidate).
func fAck(t *testing.T, r *raft, from, idx uint64, score int) {
	t.Helper()
	m := msgAppRespFor(r, from, idx)
	if score >= 0 {
		m.Stability = new(uint32(score))
	}
	if err := r.Step(m); err != nil {
		t.Fatal(err)
	}
}

// tickOnce is one leader tick (HeartbeatTick 1: one heartbeat interval,
// running drop-then-select as tickHeartbeat does) with the outbox drained.
func tickOnce(r *raft) {
	r.tick()
	r.readMessages()
}

// isrWarmUpHeir3 makes node 3 (score 200) the heir via three ticks of
// in-sync samples, then echoes the announcement (seq 1) for both followers at
// the current last index. score2 < 0 keeps node 2 from ever being a candidate.
func isrWarmUpHeir3(t *testing.T, r *raft, score2 int) {
	t.Helper()
	li := r.raftLog.lastIndex()
	for i := 0; i < 3; i++ {
		fAck(t, r, 2, li, score2)
		fAck(t, r, 3, li, 200)
		tickOnce(r)
	}
	if r.heir != 3 || r.heirSeq != 1 {
		t.Fatalf("warm-up: heir=%d seq=%d, want 3/1", r.heir, r.heirSeq)
	}
	fAck(t, r, 2, li, score2)
	fAck(t, r, 3, li, 200)
	if r.raftLog.committed != li {
		t.Fatalf("warm-up: committed=%d, want %d", r.raftLog.committed, li)
	}
}

// commitOwnTermEntryIfISR is a fixture helper for hand-built leaders in the
// heir selection tests: with HeirISR on (RAFT_HEIRRAFT_ISR_FORCE_ON) R5 needs
// an own-term commit before any heir can be set, so ack the leader's empty
// entry from every voter. A no-op with HeirISR off.
func commitOwnTermEntryIfISR(t *testing.T, r *raft) {
	t.Helper()
	if !r.heirISR {
		return
	}
	li := r.raftLog.lastIndex()
	selfAckAt(t, r, li)
	for id := range r.trk.Voters.IDs() {
		if id != r.id {
			ackAt(t, r, id, li, nil)
		}
	}
	r.readMessages()
}

// newTermLeaderOldCommit re-elects r as leader of a newer term: its own-term
// empty entry (the returned index) is appended, self-acked and uncommitted,
// so committed still points at an older-term entry.
func newTermLeaderOldCommit(t *testing.T, r *raft) uint64 {
	t.Helper()
	oldTerm := r.Term
	r.becomeFollower(r.Term+1, None)
	r.becomeCandidate()
	r.becomeLeader()
	if r.Term <= oldTerm {
		t.Fatalf("term %d did not advance past %d", r.Term, oldTerm)
	}
	e := r.raftLog.lastIndex()
	selfAckAt(t, r, e)
	r.readMessages()
	if term, err := r.raftLog.term(r.raftLog.committed); err != nil || term == r.Term {
		t.Fatalf("setup: committed=%d term=%d err=%v, want an older-term commit", r.raftLog.committed, term, err)
	}
	return e
}

// ---- R5 ---------------------------------------------------------------

func TestHeirISR_Change_R5a_OwnTermGuard(t *testing.T) {
	for _, isr := range []bool{true, false} {
		t.Run(fmt.Sprintf("isr=%v", isr), func(t *testing.T) {
			r, _ := newISRChangeLeader(t, 3, isr, 0)
			e := newTermLeaderOldCommit(t, r)
			li := e - 1
			for i := 0; i < 4; i++ {
				fAck(t, r, 2, li, 100)
				fAck(t, r, 3, li, 200)
				tickOnce(r)
				if isr {
					if r.heir != None || r.heirSeq != 0 {
						t.Fatalf("tick %d: heir=%d seq=%d with an old-term commit, want none/0", i, r.heir, r.heirSeq)
					}
				}
			}
			if !isr {
				// Control: the guard, not selection, is what held it back.
				if r.heir != 3 {
					t.Fatalf("ISR off: heir=%d, want 3 (guard must not apply)", r.heir)
				}
				return
			}
			// The own-term entry commits once the followers ack it.
			fAck(t, r, 2, e, 100)
			fAck(t, r, 3, e, 200)
			wantCommitted(t, r, e, true)
			fAck(t, r, 2, e, 100)
			tickOnce(r)
			if r.heir != 3 || r.heirSeq != 1 {
				t.Fatalf("after own-term commit: heir=%d seq=%d, want 3/1", r.heir, r.heirSeq)
			}
		})
	}
}

func TestHeirISR_Change_R5a_OwnTermGuard_RTTPath(t *testing.T) {
	r, _ := newISRChangeLeader(t, 3, true, 0)
	r.heirRTTRank = true
	r.peerRTT = fakeRTT{2: time.Millisecond, 3: 5 * time.Millisecond}
	e := newTermLeaderOldCommit(t, r)
	li := e - 1
	for i := 0; i < 4; i++ {
		fAck(t, r, 2, li, 100)
		fAck(t, r, 3, li, 100)
		tickOnce(r)
		if r.heir != None || r.heirSeq != 0 {
			t.Fatalf("RTT path, old-term commit: heir=%d seq=%d, want none/0", r.heir, r.heirSeq)
		}
	}
	fAck(t, r, 2, e, 100)
	fAck(t, r, 3, e, 100)
	wantCommitted(t, r, e, true)
	tickOnce(r)
	if r.heir != 2 {
		t.Fatalf("RTT path after own-term commit: heir=%d, want 2 (lowest RTT)", r.heir)
	}
}

func TestHeirISR_Change_R5b_ChangeHeirGuardStale(t *testing.T) {
	r, lg := newISRChangeLeader(t, 3, true, 0)
	li := r.raftLog.lastIndex()
	r.trk.Progress[2].Match = li - 1 // behind committed
	if r.isrCanSetHeir(2) {
		t.Fatal("isrCanSetHeir(stale follower) = true")
	}
	if !r.isrCanSetHeir(3) {
		t.Fatal("isrCanSetHeir(caught-up follower) = false")
	}
	if r.isrCanSetHeir(99) {
		t.Fatal("isrCanSetHeir(unknown id) = true")
	}

	// No heir yet: refused, and nothing changes (no seq bump).
	r.changeHeir(2)
	if r.heir != None || r.heirSeq != 0 || r.heirChurn != 0 {
		t.Fatalf("refused set: heir=%d seq=%d churn=%d, want none/0/0", r.heir, r.heirSeq, r.heirChurn)
	}
	if !lg.has("heir-isr: refusing heir 2") {
		t.Fatalf("no refusal warning in %q", lg.lines)
	}

	// A heir is set: a refused change drops it, bumping the seq once.
	r.changeHeir(3)
	if r.heir != 3 || r.heirSeq != 1 {
		t.Fatalf("heir=%d seq=%d, want 3/1", r.heir, r.heirSeq)
	}
	r.changeHeir(2)
	if r.heir != None || r.heirSeq != 2 || r.heirChurn != 1 {
		t.Fatalf("refused change: heir=%d seq=%d churn=%d, want none/2/1", r.heir, r.heirSeq, r.heirChurn)
	}
	// Idempotent: still refused, still no further bump.
	r.changeHeir(2)
	if r.heir != None || r.heirSeq != 2 {
		t.Fatalf("repeat refusal: heir=%d seq=%d, want none/2", r.heir, r.heirSeq)
	}
	// Dropping (None) is always allowed.
	r.changeHeir(3)
	r.changeHeir(None)
	if r.heir != None || r.heirSeq != 4 {
		t.Fatalf("explicit drop: heir=%d seq=%d, want none/4", r.heir, r.heirSeq)
	}

	// ISR off: unchanged stock-heir behaviour.
	r2, _ := newISRChangeLeader(t, 3, false, 0)
	r2.trk.Progress[2].Match = li - 1
	r2.changeHeir(2)
	if r2.heir != 2 || r2.heirSeq != 0 {
		t.Fatalf("ISR off: heir=%d seq=%d, want 2/0", r2.heir, r2.heirSeq)
	}
}

// A challenger replacing a kept heir (and a not-kept heir's replacement) must
// pass isrCanSetHeir. Natural runs cannot reach this (inSync already implies
// Match >= committed, and the own-term commit never regresses within a term),
// so the state is constructed directly: r.heir is assigned by hand under an
// old-term commit.
func TestHeirISR_Change_R5c_ChallengerNotAllowedKeepsCurrent(t *testing.T) {
	build := func(t *testing.T) (*raft, uint64) {
		r, _ := newISRChangeLeader(t, 3, true, 0)
		e := newTermLeaderOldCommit(t, r)
		li := e - 1
		r.leaderTicks = 1000
		r.heir, r.heirSeq, r.heirTenure = 3, 1, 100
		setProgress(r, 2, true, true, 250, li)
		setProgress(r, 3, true, true, 100, li)
		return r, li
	}
	t.Run("kept heir stays", func(t *testing.T) {
		r, _ := build(t)
		r.selectHeir()
		if r.heir != 3 || r.heirSeq != 1 || r.heirChurn != 0 {
			t.Fatalf("heir=%d seq=%d churn=%d, want 3/1/0", r.heir, r.heirSeq, r.heirChurn)
		}
	})
	t.Run("control without ISR replaces", func(t *testing.T) {
		r, _ := build(t)
		r.heirISR = false
		r.selectHeir()
		if r.heir != 2 {
			t.Fatalf("ISR off: heir=%d, want 2", r.heir)
		}
	})
	t.Run("not-kept heir dropped, not replaced", func(t *testing.T) {
		r, _ := build(t)
		r.trk.Progress[3].LastAckTick = 0 // out of sync at this sample
		r.trk.Progress[3].HeirOutOfSyncTicks = r.heirSyncGrace + 1
		r.selectHeir()
		if r.heir != None {
			t.Fatalf("heir=%d, want none (replacement 2 not allowed)", r.heir)
		}
	})
}

// ---- R6 ---------------------------------------------------------------

// R6a: node 3 (heir) stops acking while node 2 acks the new entry. The
// episode starts at the first interval that sees the block; the drop comes
// when heirBlockTicks reaches HeirISRDropTicks (2): the third interval.
func TestHeirISR_Drop_R6a_DropAfterNTicks(t *testing.T) {
	r, lg := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, -1)
	li := r.raftLog.lastIndex()
	e := propose(t, r)
	r.readMessages()
	for k := 1; k <= 3; k++ {
		fAck(t, r, 2, e, -1)
		tickOnce(r)
		wantCommitted(t, r, e, false) // R2: heir has not acked
		if r.raftLog.committed != li {
			t.Fatalf("interval %d: committed=%d, want %d", k, r.raftLog.committed, li)
		}
		switch k {
		case 1, 2:
			if r.heir != 3 || r.heirSeq != 1 {
				t.Fatalf("interval %d: heir=%d seq=%d, want 3/1 (not yet dropped)", k, r.heir, r.heirSeq)
			}
			if r.heirBlockIdx != e || r.heirBlockTicks != k-1 {
				t.Fatalf("interval %d: blockIdx=%d blockTicks=%d, want %d/%d", k, r.heirBlockIdx, r.heirBlockTicks, e, k-1)
			}
			if r.heirISRLagDrops != 0 {
				t.Fatalf("interval %d: dropped early", k)
			}
		case 3:
			if r.heir != None || r.heirSeq != 2 || r.heirISRLagDrops != 1 || r.heirChurn != 1 {
				t.Fatalf("interval 3: heir=%d seq=%d drops=%d churn=%d, want none/2/1/1", r.heir, r.heirSeq, r.heirISRLagDrops, r.heirChurn)
			}
			if r.heirBlockIdx != 0 || r.heirBlockTicks != 0 {
				t.Fatalf("block state not cleared: %d/%d", r.heirBlockIdx, r.heirBlockTicks)
			}
			// Node 3 was within the freshness slack at the drop tick, so that
			// tick's own sample may count; it must still be ineligible.
			if h := r.trk.Progress[3].HeirSyncHistory; bits.OnesCount8(h) >= heirEntryNeeded {
				t.Fatalf("node 3 history %05b still eligible after drop", h)
			}
		}
	}
	if !lg.has("heir-isr: dropping heir 3") {
		t.Fatalf("no drop log in %q", lg.lines)
	}
	if got := getBasicStatus(r).HeirISRLagDrops; got != 1 {
		t.Fatalf("Status.HeirISRLagDrops = %d, want 1", got)
	}
	// Node 2 echoes the new seq: the pending entry commits without the heir.
	fAck(t, r, 2, e, -1)
	wantCommitted(t, r, e, true)
}

// The drop zeroes the history itself (selectHeir's same-tick sample is
// separate): exercised without selectHeir.
func TestHeirISR_Drop_R6a_HistoryZeroedByDrop(t *testing.T) {
	r, _ := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, -1)
	e := propose(t, r)
	r.readMessages()
	fAck(t, r, 2, e, -1)
	for i := 0; i < 3; i++ {
		r.maybeDropLaggingHeir()
	}
	if r.heir != None || r.heirISRLagDrops != 1 {
		t.Fatalf("heir=%d drops=%d, want none/1", r.heir, r.heirISRLagDrops)
	}
	if h := r.trk.Progress[3].HeirSyncHistory; h != 0 {
		t.Fatalf("history = %05b, want 0", h)
	}
}

// With another eligible follower, the same tick's selectHeir replaces the
// dropped heir (allowed: it holds committed, own-term commit).
func TestHeirISR_Drop_R6a_OtherEligibleFollowerTakesOver(t *testing.T) {
	r, _ := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, 100)
	e := propose(t, r)
	r.readMessages()
	for k := 1; k <= 3; k++ {
		fAck(t, r, 2, e, 100)
		tickOnce(r)
	}
	if r.heir != 2 || r.heirSeq != 3 || r.heirISRLagDrops != 1 || r.heirChurn != 1 {
		t.Fatalf("heir=%d seq=%d drops=%d churn=%d, want 2/3/1/1", r.heir, r.heirSeq, r.heirISRLagDrops, r.heirChurn)
	}
	fAck(t, r, 2, e, 100)
	wantCommitted(t, r, e, true)
}

// R6b: a heir that acks every entry within one heartbeat interval, though
// after the majority, is never dropped.
func TestHeirISR_Drop_R6b_NoFlapUnderJitter(t *testing.T) {
	r, lg := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, -1)
	for i := 0; i < 100; i++ {
		e := propose(t, r)
		r.readMessages()
		fAck(t, r, 2, e, -1)
		tickOnce(r)
		if r.heirBlockIdx != e || r.heirBlockTicks != 0 {
			t.Fatalf("interval %d: blockIdx=%d blockTicks=%d, want %d/0 (late ack seen as a fresh episode)", i, r.heirBlockIdx, r.heirBlockTicks, e)
		}
		fAck(t, r, 3, e, 200) // late, but within the interval
		wantCommitted(t, r, e, true)
	}
	if r.heir != 3 || r.heirSeq != 1 || r.heirISRLagDrops != 0 || lg.has("heir-isr: dropping") {
		t.Fatalf("heir=%d seq=%d drops=%d, want 3/1/0", r.heir, r.heirSeq, r.heirISRLagDrops)
	}
}

// R6c: a silent heir with no proposals blocks nothing; R6 never fires (the
// existing keep/grace path removes it).
func TestHeirISR_Drop_R6c_IdleDeadHeirNotLagDropped(t *testing.T) {
	r, lg := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, -1)
	li := r.raftLog.lastIndex()
	for i := 0; i < 40; i++ {
		fAck(t, r, 2, li, -1)
		tickOnce(r)
		if r.heirISRLagDrops != 0 || r.heirBlockIdx != 0 || r.heirBlockTicks != 0 {
			t.Fatalf("interval %d: lagDrops=%d block=%d/%d", i, r.heirISRLagDrops, r.heirBlockIdx, r.heirBlockTicks)
		}
	}
	if lg.has("heir-isr: dropping") {
		t.Fatal("R6 drop logged for an idle heir")
	}
	if r.heir != None {
		t.Fatalf("heir=%d, want it dropped by the existing sync-grace path within 40 intervals", r.heir)
	}
}

// R6d: with HeirISR off, a lagging heir is handled by the existing selection
// only.
func TestHeirISR_Drop_R6d_FlagOff(t *testing.T) {
	r, lg := newISRChangeLeader(t, 3, false, 2)
	isrWarmUpHeirFlagOff(t, r)
	for i := 0; i < 30; i++ {
		e := propose(t, r)
		r.readMessages()
		fAck(t, r, 2, e, -1)
		tickOnce(r)
		wantCommitted(t, r, e, true) // stock quorum: leader + node 2
	}
	if r.heirISRLagDrops != 0 || r.heirBlockIdx != 0 || r.heirBlockTicks != 0 {
		t.Fatalf("lagDrops=%d block=%d/%d with ISR off", r.heirISRLagDrops, r.heirBlockIdx, r.heirBlockTicks)
	}
	for _, s := range lg.lines {
		if strings.Contains(s, "heir-isr") {
			t.Fatalf("ISR off but logged %q", s)
		}
	}
	if r.heir != None {
		t.Fatalf("heir=%d, want the existing sync-grace path to have dropped it", r.heir)
	}
	// Direct call is also inert.
	r.heir = 3
	r.maybeDropLaggingHeir()
	if r.heir != 3 || r.heirISRLagDrops != 0 {
		t.Fatal("maybeDropLaggingHeir acted with ISR off")
	}
}

func isrWarmUpHeirFlagOff(t *testing.T, r *raft) {
	t.Helper()
	li := r.raftLog.lastIndex()
	for i := 0; i < 3; i++ {
		fAck(t, r, 2, li, -1)
		fAck(t, r, 3, li, 200)
		tickOnce(r)
	}
	if r.heir != 3 {
		t.Fatalf("warm-up: heir=%d, want 3", r.heir)
	}
}

// R6e: after a drop the follower must re-earn eligibility; it is not
// re-picked by the next two selection runs even if it catches up at once.
func TestHeirISR_Drop_R6e_DroppedHeirNotReselectedImmediately(t *testing.T) {
	r, _ := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, -1)
	var last uint64
	for i := 0; i < 3; i++ {
		last = propose(t, r) // lag of 3 entries: out of sync at the drop tick
	}
	r.readMessages()
	for k := 1; k <= 3; k++ {
		fAck(t, r, 2, last, -1)
		tickOnce(r)
	}
	if r.heir != None || r.heirISRLagDrops != 1 {
		t.Fatalf("heir=%d drops=%d, want none/1", r.heir, r.heirISRLagDrops)
	}
	if h := r.trk.Progress[3].HeirSyncHistory; h != 0 {
		t.Fatalf("history after drop tick = %05b, want 0", h)
	}
	fAck(t, r, 2, last, -1) // echoes the new seq: commits without the heir
	wantCommitted(t, r, last, true)
	// Node 3 catches up and is in sync from now on.
	for run := 1; run <= 3; run++ {
		fAck(t, r, 2, last, -1)
		fAck(t, r, 3, last, 200)
		tickOnce(r)
		if run <= 2 && r.heir != None {
			t.Fatalf("run %d after drop: heir=%d, want none (eligibility not re-earned)", run, r.heir)
		}
	}
	if r.heir != 3 {
		t.Fatalf("after 3 good intervals: heir=%d, want 3 again", r.heir)
	}
}

// reset() clears the episode but keeps the lifetime counter.
func TestHeirISR_Drop_R6g_ResetClearsEpisodeKeepsCounter(t *testing.T) {
	r, _ := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, -1)
	e := propose(t, r)
	r.readMessages()
	fAck(t, r, 2, e, -1)
	tickOnce(r)
	if r.heirBlockIdx != e {
		t.Fatalf("setup: blockIdx=%d, want %d", r.heirBlockIdx, e)
	}
	r.heirISRLagDrops = 7
	r.becomeFollower(r.Term+1, None)
	if r.heirBlockIdx != 0 || r.heirBlockTicks != 0 {
		t.Fatalf("reset left block state %d/%d", r.heirBlockIdx, r.heirBlockTicks)
	}
	if r.heirISRLagDrops != 7 {
		t.Fatalf("reset changed lifetime counter: %d", r.heirISRLagDrops)
	}
}

// R6f: config default and validation.
func TestHeirISR_Drop_R6f_Config(t *testing.T) {
	mk := func(v int, isr bool) *Config {
		cfg := newTestConfig(1, 10, 1, newTestMemoryStorage(withPeers(1, 2, 3)))
		cfg.StabilityScorer = stability.ConstScorer(0)
		cfg.HeirElection = true
		cfg.HeirISR = isr
		cfg.HeirISRDropTicks = v
		return cfg
	}
	cfg := mk(0, true)
	if err := cfg.validate(); err != nil {
		t.Fatal(err)
	}
	if cfg.HeirISRDropTicks != 2 {
		t.Fatalf("default HeirISRDropTicks = %d, want 2", cfg.HeirISRDropTicks)
	}
	if r := newRaft(cfg); r.heirISRDropTicks != 2 {
		t.Fatalf("raft.heirISRDropTicks = %d, want 2", r.heirISRDropTicks)
	}
	cfg = mk(5, true)
	if err := cfg.validate(); err != nil || cfg.HeirISRDropTicks != 5 {
		t.Fatalf("5: err=%v ticks=%d", err, cfg.HeirISRDropTicks)
	}
	for _, isr := range []bool{true, false} {
		if err := mk(-1, isr).validate(); err == nil {
			t.Fatalf("HeirISRDropTicks=-1 accepted (isr=%v)", isr)
		}
	}
}
