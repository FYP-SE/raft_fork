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

import pb "go.etcd.io/raft/v3/raftpb"

// isrHeirGrant is the O7 relaxed vote rule (R4): grant the believed heir even
// if our log is longer, when the candidate's last log term and our own last
// log term both equal the term of the announcement we adopted. It is only
// consulted in addition to the stock up-to-date check, for both MsgVote and
// MsgPreVote; canVote and the lease gate are unchanged.
func (r *raft) isrHeirGrant(m *pb.Message, candLast entryID) bool {
	if !r.heirISR {
		return false
	}
	b := r.isrBelief
	return b.term > 0 && b.heir != None && b.heir == m.GetFrom() &&
		candLast.term == b.term && r.raftLog.lastEntryID().term == b.term
}
