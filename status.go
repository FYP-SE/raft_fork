// Copyright 2015 The etcd Authors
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

	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/tracker"
)

// Status contains information about this Raft peer and its view of the system.
// The Progress is only populated on the leader.
type Status struct {
	BasicStatus
	Config   tracker.Config
	Progress map[uint64]tracker.Progress
}

// BasicStatus contains basic information about the Raft peer. It does not allocate.
type BasicStatus struct {
	ID uint64

	*pb.HardState
	SoftState

	Applied uint64

	LeadTransferee uint64

	// Heir is this peer's currently designated successor (DESIGN.md §2.3),
	// or None if it isn't a leader, HeirElection is off, or no follower is
	// currently eligible.
	Heir uint64
	// HeirChurn counts every heir replacement (or loss) over this raft
	// instance's lifetime -- "a first-class metric" per DESIGN.md §2.3, so
	// the mechanism's own anti-flap hysteresis can be measured.
	HeirChurn uint64
	// GracefulHandoverCount counts every proactive leadership transfer this
	// leader has triggered via maybeGracefulHandover (DESIGN.md §2.6) over
	// this raft instance's lifetime.
	GracefulHandoverCount uint64
	// HeirISR reports Config.HeirISR (O7). HeirSeq is the leader's heir
	// announcement sequence; BeliefTerm/BeliefSeq/BeliefHeir are the
	// follower's adopted announcement (O7, heirraft-isr).
	HeirISR                                    bool
	HeirSeq, BeliefTerm, BeliefSeq, BeliefHeir uint64
	// HeirISRLagDrops counts heirs dropped for ack lag (O7 rule R6) over this
	// raft instance's lifetime.
	HeirISRLagDrops uint64
	// HeirISRBlockedIntervals counts heartbeat intervals in which the heir
	// blocked commit (a strict majority had acked beyond the heir's Match
	// and the commit index) over this raft instance's lifetime.
	HeirISRBlockedIntervals uint64
}

func getProgressCopy(r *raft) map[uint64]tracker.Progress {
	m := make(map[uint64]tracker.Progress)
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		p := *pr
		p.Inflights = pr.Inflights.Clone()
		pr = nil

		m[id] = p
	})
	return m
}

func getBasicStatus(r *raft) BasicStatus {
	s := BasicStatus{
		ID:                      r.id,
		LeadTransferee:          r.leadTransferee,
		Heir:                    r.heir,
		HeirChurn:               r.heirChurn,
		GracefulHandoverCount:   r.gracefulHandoverCount,
		HeirISR:                 r.heirISR,
		HeirSeq:                 r.heirSeq,
		BeliefTerm:              r.isrBelief.term,
		BeliefSeq:               r.isrBelief.seq,
		BeliefHeir:              r.isrBelief.heir,
		HeirISRLagDrops:         r.heirISRLagDrops,
		HeirISRBlockedIntervals: r.heirISRBlockedIntervals,
	}
	s.HardState = r.hardState()
	s.SoftState = r.softState()
	s.Applied = r.raftLog.applied
	return s
}

// getStatus gets a copy of the current raft status.
func getStatus(r *raft) Status {
	var s Status
	s.BasicStatus = getBasicStatus(r)
	if s.RaftState == StateLeader {
		s.Progress = getProgressCopy(r)
	}
	s.Config = r.trk.Config.Clone()
	return s
}

// MarshalJSON translates the raft status into JSON.
// TODO: try to simplify this by introducing ID type into raft
func (s Status) MarshalJSON() ([]byte, error) {
	j := fmt.Sprintf(`{"id":"%x","term":%d,"vote":"%x","commit":%d,"lead":"%x","raftState":%q,"applied":%d,"progress":{`,
		s.ID, s.GetTerm(), s.GetVote(), s.GetCommit(), s.Lead, s.RaftState, s.Applied)

	if len(s.Progress) == 0 {
		j += "},"
	} else {
		for k, v := range s.Progress {
			subj := fmt.Sprintf(`"%x":{"match":%d,"next":%d,"state":%q},`, k, v.Match, v.Next, v.State)
			j += subj
		}
		// remove the trailing ","
		j = j[:len(j)-1] + "},"
	}

	j += fmt.Sprintf(`"leadtransferee":"%x"}`, s.LeadTransferee)
	return []byte(j), nil
}

func (s Status) String() string {
	b, err := s.MarshalJSON()
	if err != nil {
		getLogger().Panicf("unexpected error: %v", err)
	}
	return string(b)
}
