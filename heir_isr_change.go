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

// O7 heirraft-isr, plan step 5: safe heir change (R5) and heir drop on ack
// lag (R6). Both are leader-side and inert with HeirISR off.

// isrCommitIsOwnTerm reports whether the leader's commit index is an entry of
// the leader's own term. Any error reading the term counts as false.
func (r *raft) isrCommitIsOwnTerm() bool {
	term, err := r.raftLog.term(r.raftLog.committed)
	return err == nil && term == r.Term
}

// isrCanSetHeir is rule R5: with HeirISR on, follower id may become the heir
// only if it already holds everything committed (Match >= committed) and the
// commit index is an own-term entry. Otherwise a new announcement could
// change which node a strict quorum must include while an older-term commit
// is still in flight. Always true with HeirISR off.
func (r *raft) isrCanSetHeir(id uint64) bool {
	if !r.heirISR {
		return true
	}
	pr := r.trk.Progress[id]
	if pr == nil || pr.Match < r.raftLog.committed {
		return false
	}
	return r.isrCommitIsOwnTerm()
}

// maybeDropLaggingHeir is rule R6, run once per heartbeat interval right
// before selectHeir. The heir caps the commit index (R2), so a heir that
// stops acking would stall commits until the sync-grace path removes it. A
// lag episode starts when a strict majority has acked an index (q) beyond
// both the heir's Match and the commit index; heirBlockIdx remembers the
// first such q. If the heir still has not reached heirBlockIdx after
// heirISRDropTicks further intervals it is dropped, and its sync history is
// cleared so it must re-earn eligibility. An idle heir blocks nothing (q does
// not exceed its Match), and a heir that acks each entry within an interval
// merely starts a fresh episode each time.
func (r *raft) maybeDropLaggingHeir() {
	if !r.heirISR || r.heir == None {
		r.heirBlockIdx, r.heirBlockTicks = 0, 0
		return
	}
	hp := r.trk.Progress[r.heir]
	if hp == nil {
		return // R2 already blocks commit; selectHeir's keep test drops it
	}
	q := r.strictMajorityIndex()
	if !(q > hp.Match && q > r.raftLog.committed) {
		r.heirBlockIdx, r.heirBlockTicks = 0, 0
		return
	}
	r.heirISRBlockedIntervals++
	if r.heirBlockIdx == 0 || hp.Match >= r.heirBlockIdx {
		r.heirBlockIdx, r.heirBlockTicks = q, 0 // new episode
		return
	}
	r.heirBlockTicks++
	if r.heirBlockTicks >= r.heirISRDropTicks {
		r.logger.Infof("%x heir-isr: dropping heir %x: no ack of index %d for %d heartbeat intervals (match %d)",
			r.id, r.heir, r.heirBlockIdx, r.heirBlockTicks, hp.Match)
		r.heirISRLagDrops++
		dropped := r.heir
		r.changeHeir(None)
		if pr := r.trk.Progress[dropped]; pr != nil {
			pr.HeirSyncHistory = 0 // must re-earn eligibility
		}
	}
}
