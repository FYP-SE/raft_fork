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

	"go.etcd.io/raft/v3/stability"
)

// O7 heirraft-isr, step 6a: SoftState carries Heir/HeirSeq (ISR on only, so
// Ready emission is unchanged with ISR off) and BasicStatus exposes the
// lifetime count of heartbeat intervals in which the heir blocked commit.

// newISRRawLeader returns a RawNode leader (node 1 of 3, heirraft-final
// flags, log-priority off, HeirISR as given) whose own-term empty entry is
// committed and whose Ready queue is fully drained.
func newISRRawLeader(t *testing.T, isr bool) *RawNode {
	t.Helper()
	cfg := newTestConfig(1, 10, 1, newTestMemoryStorage(withPeers(1, 2, 3)))
	cfg.StabilityScorer = stability.ConstScorer(200)
	cfg.HeirElection, cfg.HeirLease, cfg.GracefulHandover = true, true, true
	cfg.HeirLogPriority = false
	cfg.HeirISR = isr
	rn, err := NewRawNode(cfg)
	if err != nil {
		t.Fatal(err)
	}
	r := rn.raft
	r.becomeFollower(1, None)
	r.becomeCandidate()
	r.becomeLeader()
	li := r.raftLog.lastIndex()
	selfAckAt(t, r, li)
	ackAt(t, r, 2, li, nil)
	ackAt(t, r, 3, li, nil)
	drainRawReady(t, rn, cfg.Storage.(*MemoryStorage))
	return rn
}

// drainRawReady consumes every pending Ready and returns the SoftStates they
// carried (nil entries are not recorded).
func drainRawReady(t *testing.T, rn *RawNode, ms *MemoryStorage) []SoftState {
	t.Helper()
	var out []SoftState
	for i := 0; rn.HasReady(); i++ {
		if i > 100 {
			t.Fatal("Ready never drained")
		}
		rd := rn.Ready()
		if rd.SoftState != nil {
			out = append(out, *rd.SoftState)
		}
		if err := ms.Append(rd.Entries); err != nil {
			t.Fatal(err)
		}
		rn.Advance(rd)
		rn.raft.readMessages() // keep the outbox from accumulating
	}
	return out
}

// With HeirISR off a heir change must neither populate SoftState.Heir/HeirSeq
// nor produce a Ready carrying a SoftState.
func TestHeirISR_SoftState_FlagOffNoReadyOnHeirChange(t *testing.T) {
	rn := newISRRawLeader(t, false)
	r := rn.raft
	ms := r.raftLog.storage.(*MemoryStorage)
	for _, id := range []uint64{2, 3, None} {
		r.changeHeir(id)
		if ss := r.softState(); ss.Heir != 0 || ss.HeirSeq != 0 {
			t.Fatalf("changeHeir(%d): softState Heir/HeirSeq = %d/%d, want 0/0", id, ss.Heir, ss.HeirSeq)
		}
		if got := drainRawReady(t, rn, ms); len(got) != 0 {
			t.Fatalf("changeHeir(%d): Ready carried SoftState %+v with ISR off", id, got)
		}
	}
}

// With HeirISR on, each heir change yields a Ready whose SoftState carries
// the new Heir and HeirSeq.
func TestHeirISR_SoftState_FlagOnReadyCarriesHeir(t *testing.T) {
	rn := newISRRawLeader(t, true)
	r := rn.raft
	ms := r.raftLog.storage.(*MemoryStorage)
	steps := []struct {
		id      uint64
		heir    uint64
		heirSeq uint64
	}{{2, 2, 1}, {3, 3, 2}, {None, 0, 3}}
	for i, s := range steps {
		r.changeHeir(s.id)
		got := drainRawReady(t, rn, ms)
		if len(got) != 1 {
			t.Fatalf("step %d: %d SoftStates in Ready, want 1: %+v", i, len(got), got)
		}
		want := SoftState{Lead: 1, RaftState: StateLeader, Heir: s.heir, HeirSeq: s.heirSeq}
		if got[0] != want {
			t.Fatalf("step %d: SoftState = %+v, want %+v", i, got[0], want)
		}
	}
	// No change: no further SoftState.
	if got := drainRawReady(t, rn, ms); len(got) != 0 {
		t.Fatalf("idle: unexpected SoftState %+v", got)
	}
}

// SoftState equality includes the new fields.
func TestHeirISR_SoftState_Equal(t *testing.T) {
	a := &SoftState{Lead: 1, RaftState: StateLeader, Heir: 2, HeirSeq: 1}
	for _, b := range []*SoftState{
		{Lead: 1, RaftState: StateLeader, Heir: 3, HeirSeq: 1},
		{Lead: 1, RaftState: StateLeader, Heir: 2, HeirSeq: 2},
	} {
		if a.equal(b) {
			t.Fatalf("%+v equal to %+v", a, b)
		}
	}
	c := *a
	if !a.equal(&c) {
		t.Fatal("identical SoftStates not equal")
	}
}

// heirISRBlockedIntervals counts every heartbeat interval in which the heir
// blocks commit (a strict majority acked beyond heir.Match and commit),
// including the interval that triggers the drop.
func TestHeirISR_BlockedIntervals_CountsEveryBlockedInterval(t *testing.T) {
	r, _ := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, -1)
	if got := getBasicStatus(r).HeirISRBlockedIntervals; got != 0 {
		t.Fatalf("before any block: %d, want 0", got)
	}
	e := propose(t, r)
	r.readMessages()
	fAck(t, r, 2, e, -1)
	for k := 1; k <= 3; k++ {
		tickOnce(r)
		if got := getBasicStatus(r).HeirISRBlockedIntervals; got != uint64(k) {
			t.Fatalf("interval %d: HeirISRBlockedIntervals = %d, want %d", k, got, k)
		}
	}
	// Heir dropped at interval 3 (drop ticks 2): no heir, nothing to block.
	if r.heir != None {
		t.Fatalf("heir = %d, want dropped", r.heir)
	}
	tickOnce(r)
	if got := r.heirISRBlockedIntervals; got != 3 {
		t.Fatalf("after drop: %d, want 3", got)
	}
	// Lifetime counter survives a term change.
	r.becomeFollower(r.Term+1, None)
	if got := getBasicStatus(r).HeirISRBlockedIntervals; got != 3 {
		t.Fatalf("after reset: %d, want 3", got)
	}
}

// An idle heir blocks nothing; a prompt heir is counted only for the
// interval in which it is behind.
func TestHeirISR_BlockedIntervals_IdleAndPrompt(t *testing.T) {
	r, _ := newISRChangeLeader(t, 3, true, 2)
	isrWarmUpHeir3(t, r, -1)
	li := r.raftLog.lastIndex()
	for i := 0; i < 20; i++ {
		fAck(t, r, 2, li, -1)
		fAck(t, r, 3, li, 200)
		tickOnce(r)
	}
	if r.heir != 3 || r.heirISRBlockedIntervals != 0 {
		t.Fatalf("idle: heir=%d blocked=%d, want 3/0", r.heir, r.heirISRBlockedIntervals)
	}
	for i := 1; i <= 5; i++ {
		e := propose(t, r)
		r.readMessages()
		fAck(t, r, 2, e, -1)
		tickOnce(r) // heir has not acked yet: blocked this interval
		fAck(t, r, 3, e, 200)
		wantCommitted(t, r, e, true)
		if r.heirISRBlockedIntervals != uint64(i) {
			t.Fatalf("round %d: %d, want %d", i, r.heirISRBlockedIntervals, i)
		}
	}
}

// With HeirISR off the counter stays zero.
func TestHeirISR_BlockedIntervals_FlagOffZero(t *testing.T) {
	r, _ := newISRChangeLeader(t, 3, false, 2)
	for i := 0; i < 10; i++ {
		propose(t, r)
		r.readMessages()
		tickOnce(r)
	}
	if got := getBasicStatus(r).HeirISRBlockedIntervals; got != 0 {
		t.Fatalf("flag off: %d, want 0", got)
	}
}
