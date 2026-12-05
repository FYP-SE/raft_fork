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
)

// O7 heirraft-isr: liveness of the strict commit rule on an idle leader. A
// heir change must be announced at once (empty MsgApp, so followers echo the
// new seq without waiting for a proposal), and a lost echo is retried from the
// heartbeat response path.

func msgsOfType(msgs []*pb.Message, typ pb.MessageType) []*pb.Message {
	var out []*pb.Message
	for _, m := range msgs {
		if m.GetType() == typ {
			out = append(out, m)
		}
	}
	return out
}

func heartbeatResp(t *testing.T, r *raft, from uint64) {
	t.Helper()
	if err := r.Step(&pb.Message{From: new(from), To: new(r.id), Type: pb.MsgHeartbeatResp.Enum(),
		Term: new(r.Term)}); err != nil {
		t.Fatal(err)
	}
}

// wantAppsWithSeq asserts msgs hold exactly one MsgApp for each of `to`, all
// carrying HeirSeq seq.
func wantAppsWithSeq(t *testing.T, msgs []*pb.Message, seq uint64, to ...uint64) {
	t.Helper()
	apps := msgsOfType(msgs, pb.MsgApp)
	if len(apps) != len(to) {
		t.Fatalf("got %d MsgApp, want %d: %v", len(apps), len(to), msgs)
	}
	for i, id := range to {
		if apps[i].GetTo() != id || apps[i].GetHeirSeq() != seq {
			t.Fatalf("MsgApp %d: to=%d HeirSeq=%d, want to=%d HeirSeq=%d", i, apps[i].GetTo(), apps[i].GetHeirSeq(), id, seq)
		}
	}
}

func TestHeirISR_Liveness_L1_HeirChangeAnnouncedImmediately(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	e2 := propose(t, r)
	r.readMessages()
	r.changeHeir(2) // seq 1
	wantAppsWithSeq(t, r.readMessages(), 1, 2, 3)
	// Acks of e2 that predate the announcement carry seq 0: not enough.
	ackAt(t, r, 2, e2, nil)
	ackAt(t, r, 3, e2, nil)
	wantNotCommittedAnywhere(t, r, e2)
	// Followers adopt the announcement from the empty MsgApp and echo it.
	ackAt(t, r, 2, e2, seqp(1))
	ackAt(t, r, 3, e2, seqp(1))
	wantCommitted(t, r, e2, true)
}

func TestHeirISR_Liveness_L2_LostEchoRetriedOnHeartbeatResp(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	e2 := propose(t, r)
	r.readMessages()
	r.changeHeir(2) // seq 1
	wantAppsWithSeq(t, r.readMessages(), 1, 2, 3)
	ackAt(t, r, 3, e2, seqp(1)) // 2's echo is lost; the heir is 2
	wantNotCommittedAnywhere(t, r, e2)
	heartbeatResp(t, r, 3) // current seq acked: nothing to resend
	if got := msgsOfType(r.readMessages(), pb.MsgApp); len(got) != 0 {
		t.Fatalf("MsgApp to an up-to-date follower: %v", got)
	}
	heartbeatResp(t, r, 2)
	wantAppsWithSeq(t, r.readMessages(), 1, 2)
	ackAt(t, r, 2, e2, seqp(1))
	wantCommitted(t, r, e2, true)
}

func TestHeirISR_Liveness_L3_NoExtraAppsAtSteadyState(t *testing.T) {
	r := newCommitLeader(t, 3, true)
	for round := 0; round < 3; round++ {
		heartbeatResp(t, r, 2)
		heartbeatResp(t, r, 3)
	}
	if got := msgsOfType(r.readMessages(), pb.MsgApp); len(got) != 0 {
		t.Fatalf("no heir: %d MsgApp on heartbeat responses: %v", len(got), got)
	}
	r.changeHeir(2)
	r.readMessages()
	li := r.raftLog.lastIndex()
	ackAt(t, r, 2, li, seqp(1))
	ackAt(t, r, 3, li, seqp(1))
	r.readMessages()
	for round := 0; round < 3; round++ {
		heartbeatResp(t, r, 2)
		heartbeatResp(t, r, 3)
	}
	if got := msgsOfType(r.readMessages(), pb.MsgApp); len(got) != 0 {
		t.Fatalf("heir acked at current seq: %d MsgApp on heartbeat responses: %v", len(got), got)
	}
}

func TestHeirISR_Liveness_L4_FlagOffStock(t *testing.T) {
	r := newCommitLeader(t, 3, false)
	r.changeHeir(2)
	if got := msgsOfType(r.readMessages(), pb.MsgApp); len(got) != 0 {
		t.Fatalf("ISR off: heir change sent %v", got)
	}
	heartbeatResp(t, r, 2)
	heartbeatResp(t, r, 3)
	if got := msgsOfType(r.readMessages(), pb.MsgApp); len(got) != 0 {
		t.Fatalf("ISR off: heartbeat responses sent %v", got)
	}
}
