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
	"go.etcd.io/raft/v3/quorum"
	"go.etcd.io/raft/v3/tracker"
)

// isrAckIndexer is the O7 heirraft-isr "strict" ack lookup: the leader counts
// itself at its Match, and a follower at its Match only if its latest
// successful MsgAppResp this term echoed the leader's current heir
// announcement seq. Any other follower is a voter that has not (validly)
// acked: it counts as index 0 rather than being absent, so it still takes
// part in the quorum.
type isrAckIndexer struct {
	progress map[uint64]*tracker.Progress
	self     uint64
	heirSeq  uint64
}

var _ quorum.AckedIndexer = isrAckIndexer{}

// AckedIndex implements quorum.AckedIndexer.
func (l isrAckIndexer) AckedIndex(id uint64) (quorum.Index, bool) {
	pr, ok := l.progress[id]
	if !ok {
		return 0, false
	}
	if id == l.self || (pr.HeirAcked && pr.HeirAckSeq == l.heirSeq) {
		return quorum.Index(pr.Match), true
	}
	return 0, true
}

// committedIndex returns the largest log index the leader may treat as
// committed. With HeirISR off it is exactly the stock trk.Committed().
// With HeirISR on it is the quorum index under isrAckIndexer (rule R3),
// capped by the current heir's Match (rule R2); if an announced heir is not
// tracked at all, nothing can be committed.
func (r *raft) committedIndex() uint64 {
	if !r.heirISR {
		return r.trk.Committed()
	}
	idx := r.strictMajorityIndex()
	if r.heir != None {
		hp := r.trk.Progress[r.heir]
		if hp == nil {
			return 0
		}
		idx = min(idx, hp.Match)
	}
	return idx
}

// strictMajorityIndex is the quorum index under isrAckIndexer (rule R3): the
// largest index a majority of voters has acked at the current heir
// announcement seq, before the heir cap of rule R2. HeirISR must be on.
func (r *raft) strictMajorityIndex() uint64 {
	return uint64(r.trk.Voters.CommittedIndex(isrAckIndexer{
		progress: r.trk.Progress, self: r.id, heirSeq: r.heirSeq,
	}))
}
