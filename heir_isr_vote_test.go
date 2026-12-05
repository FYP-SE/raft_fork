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

// O7 heirraft-isr, plan step 4 -- the relaxed vote rule (model rule R4,
// extended to PreVote): a voter grants the heir it believes the leader
// announced even when its own log is longer, provided the candidate's last
// log term and the voter's last log term both equal the term of the adopted
// announcement. Everything else about voting is stock.

// voterSetup describes a voter's durable state.
type voterSetup struct {
	term    uint64   // HardState term
	vote    uint64   // HardState vote
	logTerm []uint64 // term of entry i+1 for each i
}

// newVoter builds voter 2 of {1,2,3} over a storage holding setup, with ISR
// on (or off), no CheckQuorum (so a request is never lease-ignored) and lead
// == None. It returns the raft and its config so a restart can be simulated.
func newVoter(t *testing.T, s voterSetup, isr bool) (*raft, *Config) {
	t.Helper()
	storage := newTestMemoryStorage(withPeers(1, 2, 3))
	var ents []*pb.Entry
	for i, term := range s.logTerm {
		ents = append(ents, &pb.Entry{Index: new(uint64(i + 1)), Term: new(term)})
	}
	if len(ents) > 0 {
		if err := storage.Append(ents); err != nil {
			t.Fatal(err)
		}
	}
	if err := storage.SetHardState(&pb.HardState{Term: new(s.term), Vote: new(s.vote)}); err != nil {
		t.Fatal(err)
	}
	cfg := newTestConfig(2, 10, 1, storage)
	cfg.StabilityScorer = stability.ConstScorer(200)
	cfg.HeirElection = true
	cfg.HeirLease = true
	cfg.HeirISR = isr // explicit regardless of the force-on env vars
	r := newRaft(cfg)
	if r.lead != None {
		t.Fatalf("lead = %d, want None", r.lead)
	}
	return r, cfg
}

// asks steps a (Pre)Vote request into r and returns the response's Reject.
func asks(t *testing.T, r *raft, typ pb.MessageType, from, term, logTerm, index uint64) (reject bool) {
	t.Helper()
	r.readMessages()
	err := r.Step(&pb.Message{Type: typ.Enum(), From: new(from), To: new(r.id), Term: new(term),
		LogTerm: new(logTerm), Index: new(index)})
	if err != nil {
		t.Fatal(err)
	}
	resp := respOfType(t, r.readMessages(), voteRespMsgType(typ))
	return resp.GetReject()
}

// v1Setup is the canonical relaxed-vote situation: the voter's log is
// 1..5 (all term 2), strictly longer than the heir's (last = 2/4).
var v1Setup = voterSetup{term: 2, logTerm: []uint64{2, 2, 2, 2, 2}}

func wantNotUpToDate(t *testing.T, r *raft, term, index uint64) {
	t.Helper()
	if r.raftLog.isUpToDate(entryID{term: term, index: index}) {
		t.Fatalf("setup: candidate %d/%d is up to date w.r.t. voter %+v; stock would grant", term, index, r.raftLog.lastEntryID())
	}
}

func TestHeirISR_Vote_V1_HeirWinsWithLongerVoterLog(t *testing.T) {
	r, _ := newVoter(t, v1Setup, true)
	r.isrBelief = heirBelief{term: 2, seq: 1, heir: 3}
	wantNotUpToDate(t, r, 2, 4)
	if asks(t, r, pb.MsgVote, 3, 3, 2, 4) {
		t.Fatal("believed heir with shorter same-term log was rejected, want granted")
	}
	if r.Vote != 3 {
		t.Fatalf("Vote = %d, want 3", r.Vote)
	}
}

func TestHeirISR_Vote_V2_PreVoteHeirWinsWithLongerVoterLog(t *testing.T) {
	r, _ := newVoter(t, v1Setup, true)
	r.isrBelief = heirBelief{term: 2, seq: 1, heir: 3}
	wantNotUpToDate(t, r, 2, 4)
	if asks(t, r, pb.MsgPreVote, 3, 3, 2, 4) {
		t.Fatal("believed heir PreVote was rejected, want granted")
	}
	if r.Term != 2 || r.Vote != None {
		t.Fatalf("PreVote changed state: Term=%d Vote=%d", r.Term, r.Vote)
	}
}

func TestHeirISR_Vote_V3_NonHeirRefused(t *testing.T) {
	for _, typ := range []pb.MessageType{pb.MsgVote, pb.MsgPreVote} {
		r, _ := newVoter(t, v1Setup, true)
		r.isrBelief = heirBelief{term: 2, seq: 1, heir: 3}
		if !asks(t, r, typ, 1, 3, 2, 4) { // node 1 is not the believed heir
			t.Fatalf("%v: non-heir with shorter log was granted", typ)
		}
	}
}

func TestHeirISR_Vote_V4_VoterLastTermMismatch(t *testing.T) {
	// The voter holds an entry of term 3 (newer than the announcement's
	// term 2), so the relaxed rule must not apply.
	r, _ := newVoter(t, voterSetup{term: 3, logTerm: []uint64{2, 2, 2, 2, 3}}, true)
	r.isrBelief = heirBelief{term: 2, seq: 1, heir: 3}
	wantNotUpToDate(t, r, 2, 9)
	if !asks(t, r, pb.MsgVote, 3, 4, 2, 9) {
		t.Fatal("granted although the voter's last term differs from the announcement's")
	}
}

func TestHeirISR_Vote_V5_CandidateLastTermMismatch(t *testing.T) {
	r, _ := newVoter(t, v1Setup, true)
	r.isrBelief = heirBelief{term: 2, seq: 1, heir: 3}
	wantNotUpToDate(t, r, 1, 10)
	if !asks(t, r, pb.MsgVote, 3, 3, 1, 10) {
		t.Fatal("granted although the candidate's last term differs from the announcement's")
	}
}

func TestHeirISR_Vote_V6_BeliefTermZero(t *testing.T) {
	r, _ := newVoter(t, v1Setup, true)
	if r.isrBelief != (heirBelief{}) {
		t.Fatalf("belief = %+v, want zero", r.isrBelief)
	}
	if !asks(t, r, pb.MsgVote, 3, 3, 2, 4) {
		t.Fatal("granted with no belief: want the stock check (reject shorter log)")
	}
}

func TestHeirISR_Vote_V7_RestartClearsBelief(t *testing.T) {
	r, cfg := newVoter(t, v1Setup, true)
	r.isrBelief = heirBelief{term: 2, seq: 1, heir: 3}
	r2 := newRaft(cfg) // same storage, as after a process restart
	if r2.isrBelief != (heirBelief{}) {
		t.Fatalf("belief after restart = %+v, want zero", r2.isrBelief)
	}
	if !asks(t, r2, pb.MsgVote, 3, 3, 2, 4) {
		t.Fatal("restarted voter granted a shorter-log heir")
	}
}

func TestHeirISR_Vote_V8_FlagOff(t *testing.T) {
	r, _ := newVoter(t, v1Setup, false)
	r.isrBelief = heirBelief{term: 2, seq: 1, heir: 3}
	for _, typ := range []pb.MessageType{pb.MsgVote, pb.MsgPreVote} {
		if !asks(t, r, typ, 3, 3, 2, 4) {
			t.Fatalf("%v: HeirISR off but a shorter-log heir was granted", typ)
		}
	}
}

// V9: the belief adopted from a real MsgApp of term 2 must still be in place
// when a term-3 MsgVote is handled, i.e. after becomeFollower/reset().
func TestHeirISR_Vote_V9_BeliefSurvivesVoteTermBump(t *testing.T) {
	r, _ := newVoter(t, v1Setup, true)
	r.becomeFollower(2, 1)
	err := r.Step(&pb.Message{Type: pb.MsgApp.Enum(), From: new(uint64(1)), To: new(uint64(2)), Term: new(uint64(2)),
		LogTerm: new(uint64(2)), Index: new(uint64(5)), Commit: new(uint64(0)),
		HeirSeq: new(uint64(1)), Heir: new(uint64(3))})
	if err != nil {
		t.Fatal(err)
	}
	if want := (heirBelief{term: 2, seq: 1, heir: 3}); r.isrBelief != want {
		t.Fatalf("belief = %+v, want %+v", r.isrBelief, want)
	}
	if asks(t, r, pb.MsgVote, 3, 3, 2, 4) {
		t.Fatal("heir rejected: the belief did not survive the term bump")
	}
	if r.Term != 3 || r.Vote != 3 {
		t.Fatalf("Term=%d Vote=%d, want 3 and 3", r.Term, r.Vote)
	}
	if r.isrBelief.term != 2 {
		t.Fatalf("belief = %+v, want it kept (term 2)", r.isrBelief)
	}
}

func TestHeirISR_Vote_V10_AlreadyVotedElsewhere(t *testing.T) {
	// Voted for node 1 at term 3: canVote is false for node 3 at term 3.
	r, _ := newVoter(t, voterSetup{term: 3, vote: 1, logTerm: []uint64{2, 2, 2, 2, 2}}, true)
	r.isrBelief = heirBelief{term: 2, seq: 1, heir: 3}
	wantNotUpToDate(t, r, 2, 4)
	if !asks(t, r, pb.MsgVote, 3, 3, 2, 4) {
		t.Fatal("heir granted although the voter already voted for another candidate this term")
	}
	if r.Vote != 1 {
		t.Fatalf("Vote = %d, want 1", r.Vote)
	}
}
