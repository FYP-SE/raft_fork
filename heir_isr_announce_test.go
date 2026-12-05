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
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/stability"
)

// O7 heirraft-isr, plan step 2 -- announcement only. The leader numbers its
// heir announcements (HeirSeq) and a follower echoes the newest announcement
// it has adopted this term (BeliefSeq on MsgAppResp). Nothing here changes
// commit or vote rules; steps 3/4 build on these fields.

// newISRRaft builds a voter `id` of a 3-voter cluster with HeirElection and
// HeirISR on. Forced-on env vars are irrelevant: everything is set explicitly.
func newISRRaft(t *testing.T, id uint64) *raft {
	t.Helper()
	cfg := newTestConfig(id, 10, 1, newTestMemoryStorage(withPeers(1, 2, 3)))
	cfg.StabilityScorer = stability.ConstScorer(200)
	cfg.HeirElection = true
	cfg.HeirISR = true
	return newRaft(cfg)
}

// newISRLeader returns leader 1 at term 1 with both followers in StateReplicate
// (so bcastAppend always sends) and its outbox drained.
func newISRLeader(t *testing.T) *raft {
	t.Helper()
	r := newISRRaft(t, 1)
	r.becomeCandidate()
	r.becomeLeader()
	for _, id := range []uint64{2, 3} {
		r.trk.Progress[id].BecomeReplicate()
	}
	// Commit the own-term empty entry: with HeirISR on, changeHeir refuses a
	// heir while the commit index is not an own-term entry (rule R5).
	li := r.raftLog.lastIndex()
	selfAckAt(t, r, li)
	ackAt(t, r, 2, li, nil)
	ackAt(t, r, 3, li, nil)
	r.readMessages()
	return r
}

// newISRFollower returns voter 2 following leader 1 at term `term`.
func newISRFollower(t *testing.T, term uint64) *raft {
	t.Helper()
	r := newISRRaft(t, 2)
	r.becomeFollower(term, 1)
	return r
}

func appFromLeader(term uint64, seq *uint64, heir *uint64) *pb.Message {
	return &pb.Message{Type: pb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(term),
		HeirSeq: seq, Heir: heir}
}

func beatFromLeader(term uint64, seq *uint64, heir *uint64) *pb.Message {
	return &pb.Message{Type: pb.MsgHeartbeat.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(term),
		HeirSeq: seq, Heir: heir}
}

// respOfType returns the single message of type typ in msgs.
func respOfType(t *testing.T, msgs []*pb.Message, typ pb.MessageType) *pb.Message {
	t.Helper()
	var out *pb.Message
	for _, m := range msgs {
		if m.GetType() == typ {
			if out != nil {
				t.Fatalf("more than one %v in %v", typ, msgs)
			}
			out = m
		}
	}
	if out == nil {
		t.Fatalf("no %v in %v", typ, msgs)
	}
	return out
}

func TestHeirISR_ConfigDefaultOff(t *testing.T) {
	if (Config{}).HeirISR {
		t.Fatal("zero Config has HeirISR true, want false")
	}
	cfg := newTestConfig(1, 10, 1, newTestMemoryStorage(withPeers(1)))
	cfg.StabilityScorer = stability.ConstScorer(200)
	cfg.HeirElection = false
	cfg.HeirLogPriority = false
	cfg.GracefulHandover = false
	cfg.HeirISR = true
	err := cfg.validate()
	if err == nil || !strings.Contains(err.Error(), "HeirISR requires HeirElection") {
		t.Fatalf("validate() = %v, want \"HeirISR requires HeirElection\"", err)
	}
	cfg.HeirElection = true
	if err := cfg.validate(); err != nil {
		t.Fatalf("validate() with HeirISR+HeirElection: %v", err)
	}
}

// TestHeirISR_FlagOffNoNewFields: with HeirISR off no message ever carries
// HeirSeq/BeliefSeq, neither in stock nor in the heirraft-final config.
func TestHeirISR_FlagOffNoNewFields(t *testing.T) {
	for _, name := range []string{"stock", "heirraft-final"} {
		t.Run(name, func(t *testing.T) {
			rafts := map[uint64]*raft{}
			for id := uint64(1); id <= 3; id++ {
				cfg := newTestConfig(id, 10, 1, newTestMemoryStorage(withPeers(1, 2, 3)))
				// Explicit regardless of the force-on env vars.
				cfg.StabilityScorer, cfg.HeirElection, cfg.HeirLease = nil, false, false
				cfg.HeirLogPriority, cfg.GracefulHandover, cfg.HeirISR = false, false, false
				if name == "heirraft-final" {
					cfg.StabilityScorer = stability.ConstScorer(200)
					cfg.HeirElection, cfg.HeirLease, cfg.GracefulHandover = true, true, true
				}
				rafts[id] = newRaft(cfg)
			}
			var all []*pb.Message
			deliver := func() {
				for progress := true; progress; {
					progress = false
					for id := uint64(1); id <= 3; id++ {
						for _, m := range rafts[id].readMessages() {
							progress = true
							all = append(all, m)
							if err := rafts[m.GetTo()].Step(m); err != nil {
								t.Fatalf("step %v: %v", m, err)
							}
						}
					}
				}
			}
			if err := rafts[1].Step(&pb.Message{Type: pb.MsgHup.Enum(), From: new(uint64(1)), To: new(uint64(1))}); err != nil {
				t.Fatal(err)
			}
			deliver()
			if rafts[1].state != StateLeader {
				t.Fatalf("node 1 state = %v, want leader", rafts[1].state)
			}
			for i := 0; i < 50 && rafts[1].heir == None && name == "heirraft-final"; i++ {
				rafts[1].tick()
				deliver()
			}
			if name == "heirraft-final" && rafts[1].heir == None {
				t.Fatal("no heir selected")
			}
			if err := rafts[1].Step(&pb.Message{Type: pb.MsgProp.Enum(), From: new(uint64(1)), To: new(uint64(1)),
				Entries: []*pb.Entry{{Data: []byte("x")}}}); err != nil {
				t.Fatal(err)
			}
			deliver()
			if len(all) == 0 {
				t.Fatal("no messages recorded")
			}
			for _, m := range all {
				if m.HeirSeq != nil || m.BeliefSeq != nil {
					t.Fatalf("flag off but message carries new field: %v", m)
				}
			}
		})
	}
}

func TestHeirISR_LeaderSeqBumps(t *testing.T) {
	r := newISRLeader(t)
	steps := []struct {
		id   uint64
		want uint64
	}{{2, 1}, {2, 1}, {3, 2}, {None, 3}, {None, 3}}
	if r.heirSeq != 0 {
		t.Fatalf("initial heirSeq = %d, want 0", r.heirSeq)
	}
	for i, s := range steps {
		r.changeHeir(s.id)
		if r.heirSeq != s.want {
			t.Fatalf("step %d changeHeir(%d): heirSeq = %d, want %d", i, s.id, r.heirSeq, s.want)
		}
	}
	r.becomeFollower(r.Term+1, None)
	if r.heirSeq != 0 {
		t.Fatalf("after becomeFollower: heirSeq = %d, want 0", r.heirSeq)
	}
	r.becomeCandidate()
	r.becomeLeader()
	if r.heirSeq != 0 {
		t.Fatalf("after re-election: heirSeq = %d, want 0", r.heirSeq)
	}
}

func TestHeirISR_StampOnAppAndHeartbeat(t *testing.T) {
	r := newISRLeader(t)
	collect := func() (apps, beats []*pb.Message) {
		r.bcastAppend()
		r.bcastHeartbeat()
		for _, m := range r.readMessages() {
			switch m.GetType() {
			case pb.MsgApp:
				apps = append(apps, m)
			case pb.MsgHeartbeat:
				beats = append(beats, m)
			}
		}
		return
	}
	apps, beats := collect()
	if len(apps) != 2 || len(beats) != 2 {
		t.Fatalf("got %d MsgApp, %d MsgHeartbeat, want 2 each", len(apps), len(beats))
	}
	for _, m := range append(apps, beats...) {
		if m.HeirSeq != nil {
			t.Fatalf("seq 0: %v carries HeirSeq", m)
		}
	}
	r.changeHeir(2)
	// changeHeir announces immediately (step 3 liveness): drain that
	// broadcast so collect() below sees only its own.
	r.readMessages()
	apps, beats = collect()
	if len(apps) != 2 || len(beats) != 2 {
		t.Fatalf("got %d MsgApp, %d MsgHeartbeat, want 2 each", len(apps), len(beats))
	}
	for _, m := range append(apps, beats...) {
		if m.HeirSeq == nil || m.GetHeirSeq() != 1 || m.GetHeir() != 2 {
			t.Fatalf("%v: HeirSeq/Heir = %v/%v, want 1/2", m.GetType(), m.HeirSeq, m.Heir)
		}
	}
}

func TestHeirISR_FollowerAdoptsNewer(t *testing.T) {
	r := newISRFollower(t, 1)
	if err := r.Step(appFromLeader(1, new(uint64(2)), new(uint64(3)))); err != nil {
		t.Fatal(err)
	}
	if want := (heirBelief{term: 1, seq: 2, heir: 3}); r.isrBelief != want {
		t.Fatalf("after MsgApp: belief = %+v, want %+v", r.isrBelief, want)
	}
	if err := r.Step(beatFromLeader(1, new(uint64(1)), new(uint64(2)))); err != nil {
		t.Fatal(err)
	}
	if want := (heirBelief{term: 1, seq: 2, heir: 3}); r.isrBelief != want {
		t.Fatalf("after older heartbeat: belief = %+v, want %+v", r.isrBelief, want)
	}
	if err := r.Step(beatFromLeader(1, new(uint64(3)), new(uint64(0)))); err != nil {
		t.Fatal(err)
	}
	if want := (heirBelief{term: 1, seq: 3, heir: 0}); r.isrBelief != want {
		t.Fatalf("after newer heartbeat with explicit heir 0: belief = %+v, want %+v", r.isrBelief, want)
	}
}

func TestHeirISR_AdoptOnLogCheckReject(t *testing.T) {
	r := newISRFollower(t, 1)
	m := appFromLeader(1, new(uint64(1)), new(uint64(3)))
	m.Index, m.LogTerm = new(uint64(5)), new(uint64(1)) // follower's log is empty: mismatch
	if err := r.Step(m); err != nil {
		t.Fatal(err)
	}
	resp := respOfType(t, r.readMessages(), pb.MsgAppResp)
	if !resp.GetReject() {
		t.Fatalf("response %v, want a reject", resp)
	}
	if want := (heirBelief{term: 1, seq: 1, heir: 3}); r.isrBelief != want {
		t.Fatalf("belief = %+v, want %+v", r.isrBelief, want)
	}
	if resp.BeliefSeq == nil || resp.GetBeliefSeq() != 1 {
		t.Fatalf("reject BeliefSeq = %v, want 1", resp.BeliefSeq)
	}
}

func TestHeirISR_EchoOnAppRespOnly(t *testing.T) {
	r := newISRFollower(t, 1)
	if err := r.Step(appFromLeader(1, new(uint64(2)), new(uint64(3)))); err != nil {
		t.Fatal(err)
	}
	if resp := respOfType(t, r.readMessages(), pb.MsgAppResp); resp.Reject != nil && resp.GetReject() || resp.GetBeliefSeq() != 2 || resp.BeliefSeq == nil {
		t.Fatalf("success MsgAppResp %v, want BeliefSeq=2", resp)
	}
	if err := r.Step(beatFromLeader(1, new(uint64(2)), new(uint64(3)))); err != nil {
		t.Fatal(err)
	}
	if resp := respOfType(t, r.readMessages(), pb.MsgHeartbeatResp); resp.BeliefSeq != nil {
		t.Fatalf("MsgHeartbeatResp carries BeliefSeq %d, want nil", resp.GetBeliefSeq())
	}

	// Belief at the current term but with no seq: nothing to echo.
	r2 := newISRFollower(t, 1)
	if err := r2.Step(appFromLeader(1, nil, nil)); err != nil {
		t.Fatal(err)
	}
	if resp := respOfType(t, r2.readMessages(), pb.MsgAppResp); resp.BeliefSeq != nil {
		t.Fatalf("seq 0: MsgAppResp carries BeliefSeq %d, want nil", resp.GetBeliefSeq())
	}
}

func TestHeirISR_BeliefSurvivesTermBump(t *testing.T) {
	r := newISRFollower(t, 2)
	if err := r.Step(appFromLeader(2, new(uint64(1)), new(uint64(3)))); err != nil {
		t.Fatal(err)
	}
	r.readMessages()
	last := r.raftLog.lastEntryID()
	err := r.Step(&pb.Message{Type: pb.MsgVote.Enum(), From: new(uint64(3)), To: new(uint64(2)), Term: new(uint64(3)),
		LogTerm: new(last.term), Index: new(last.index)})
	if err != nil {
		t.Fatal(err)
	}
	if r.Term != 3 {
		t.Fatalf("Term = %d, want 3", r.Term)
	}
	if want := (heirBelief{term: 2, seq: 1, heir: 3}); r.isrBelief != want {
		t.Fatalf("belief = %+v, want %+v (must survive the term change)", r.isrBelief, want)
	}
	if s := r.beliefSeqStamp(); s != nil {
		t.Fatalf("beliefSeqStamp() = %d, want nil (belief term 2 != term 3)", *s)
	}
}

func TestHeirISR_RestartClearsBelief(t *testing.T) {
	storage := newTestMemoryStorage(withPeers(1, 2, 3))
	if err := storage.SetHardState(&pb.HardState{Term: new(uint64(2))}); err != nil {
		t.Fatal(err)
	}
	cfg := newTestConfig(2, 10, 1, storage)
	cfg.StabilityScorer = stability.ConstScorer(200)
	cfg.HeirElection, cfg.HeirISR = true, true
	r := newRaft(cfg)
	if r.Term != 2 {
		t.Fatalf("Term = %d, want 2", r.Term)
	}
	r.isrBelief = heirBelief{term: 2, seq: 4, heir: 3}
	r2 := newRaft(cfg)
	if r2.isrBelief != (heirBelief{}) {
		t.Fatalf("belief after restart = %+v, want zero", r2.isrBelief)
	}
}

// TestHeirISRFieldsMessageSize measures the exact wire bytes the two O7
// fields add (field numbers 17, 18: 2-byte tag + varint).
func TestHeirISRFieldsMessageSize(t *testing.T) {
	base := func() *pb.Message {
		return &pb.Message{Type: pb.MsgApp.Enum(), To: new(uint64(0x91bc3c398fb3c146)), From: new(uint64(0x8e9e05c52164694d)),
			Term: new(uint64(7)), Commit: new(uint64(123450))}
	}
	for _, c := range []struct {
		name string
		set  func(m *pb.Message, v uint64)
	}{
		{"HeirSeq", func(m *pb.Message, v uint64) { m.HeirSeq = new(v) }},
		{"BeliefSeq", func(m *pb.Message, v uint64) { m.BeliefSeq = new(v) }},
	} {
		for _, tc := range []struct {
			seq  uint64
			want int
		}{{1, 3}, {200, 4}} {
			m := base()
			c.set(m, tc.seq)
			extra := proto.Size(m) - proto.Size(base())
			t.Logf("%s=%d adds %d bytes", c.name, tc.seq, extra)
			if extra != tc.want {
				t.Errorf("%s=%d adds %d bytes, want %d", c.name, tc.seq, extra, tc.want)
			}
		}
	}
}
