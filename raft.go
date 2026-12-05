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
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"math"
	"math/big"
	"math/bits"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/protobuf/proto"

	"go.etcd.io/raft/v3/confchange"
	"go.etcd.io/raft/v3/quorum"
	pb "go.etcd.io/raft/v3/raftpb"
	"go.etcd.io/raft/v3/stability"
	"go.etcd.io/raft/v3/tracker"
)

const (
	// None is a placeholder node ID used when there is no leader.
	None uint64 = 0
	// LocalAppendThread is a reference to a local thread that saves unstable
	// log entries and snapshots to stable storage. The identifier is used as a
	// target for MsgStorageAppend messages when AsyncStorageWrites is enabled.
	LocalAppendThread uint64 = math.MaxUint64
	// LocalApplyThread is a reference to a local thread that applies committed
	// log entries to the local state machine. The identifier is used as a
	// target for MsgStorageApply messages when AsyncStorageWrites is enabled.
	LocalApplyThread uint64 = math.MaxUint64 - 1
)

// Possible values for StateType.
const (
	StateFollower StateType = iota
	StateCandidate
	StateLeader
	StatePreCandidate
	numStates
)

type ReadOnlyOption int

const (
	// ReadOnlySafe guarantees the linearizability of the read only request by
	// communicating with the quorum. It is the default and suggested option.
	ReadOnlySafe ReadOnlyOption = iota
	// ReadOnlyLeaseBased ensures linearizability of the read only request by
	// relying on the leader lease. It can be affected by clock drift.
	// If the clock drift is unbounded, leader might keep the lease longer than it
	// should (clock can move backward/pause without any bound). ReadIndex is not safe
	// in that case.
	ReadOnlyLeaseBased
)

// Possible values for CampaignType
const (
	// campaignPreElection represents the first phase of a normal election when
	// Config.PreVote is true.
	campaignPreElection CampaignType = "CampaignPreElection"
	// campaignElection represents a normal (time-based) election (the second phase
	// of the election when Config.PreVote is true).
	campaignElection CampaignType = "CampaignElection"
	// campaignTransfer represents the type of leader transfer
	campaignTransfer CampaignType = "CampaignTransfer"
)

const noLimit = math.MaxUint64

// FreshnessSlackStrict is the Config.FreshnessSlack value that requests a
// slack of 0 (0 itself selects the default).
const FreshnessSlackStrict = -1

// heirEntryWindow/heirEntryNeeded: a follower can become heir once it was in
// sync in at least heirEntryNeeded of its last heirEntryWindow samples
// (one sample per heartbeat interval; DESIGN_UPDATE.md D5, chosen by
// Piyumi 2026-09-28).
const (
	heirEntryWindow = 5
	heirEntryNeeded = 3
)

// ErrProposalDropped is returned when the proposal is ignored by some cases,
// so that the proposer can be notified and fail fast.
var ErrProposalDropped = errors.New("raft proposal dropped")

// lockedRand is a small wrapper around rand.Rand to provide
// synchronization among multiple raft groups. Only the methods needed
// by the code are exposed (e.g. Intn).
type lockedRand struct {
	mu sync.Mutex
}

func (r *lockedRand) Intn(n int) int {
	r.mu.Lock()
	v, _ := rand.Int(rand.Reader, big.NewInt(int64(n)))
	r.mu.Unlock()
	return int(v.Int64())
}

var globalRand = &lockedRand{}

// CampaignType represents the type of campaigning
// the reason we use the type of string instead of uint64
// is because it's simpler to compare and fill in raft entries
type CampaignType string

// StateType represents the role of a node in a cluster.
type StateType uint64

var stmap = [...]string{
	"StateFollower",
	"StateCandidate",
	"StateLeader",
	"StatePreCandidate",
}

func (st StateType) String() string {
	return stmap[st]
}

// Config contains the parameters to start a raft.
type Config struct {
	// ID is the identity of the local raft. ID cannot be 0.
	ID uint64

	// ElectionTick is the number of Node.Tick invocations that must pass between
	// elections. That is, if a follower does not receive any message from the
	// leader of current term before ElectionTick has elapsed, it will become
	// candidate and start an election. ElectionTick must be greater than
	// HeartbeatTick. We suggest ElectionTick = 10 * HeartbeatTick to avoid
	// unnecessary leader switching.
	ElectionTick int
	// HeartbeatTick is the number of Node.Tick invocations that must pass between
	// heartbeats. That is, a leader sends heartbeat messages to maintain its
	// leadership every HeartbeatTick ticks.
	HeartbeatTick int

	// Storage is the storage for raft. raft generates entries and states to be
	// stored in storage. raft reads the persisted entries and states out of
	// Storage when it needs. raft reads out the previous state and configuration
	// out of storage when restarting.
	Storage Storage
	// Applied is the last applied index. It should only be set when restarting
	// raft. raft will not return entries to the application smaller or equal to
	// Applied. If Applied is unset when restarting, raft might return previous
	// applied entries. This is a very application dependent configuration.
	Applied uint64

	// AsyncStorageWrites configures the raft node to write to its local storage
	// (raft log and state machine) using a request/response message passing
	// interface instead of the default Ready/Advance function call interface.
	// Local storage messages can be pipelined and processed asynchronously
	// (with respect to Ready iteration), facilitating reduced interference
	// between Raft proposals and increased batching of log appends and state
	// machine application. As a result, use of asynchronous storage writes can
	// reduce end-to-end commit latency and increase maximum throughput.
	//
	// When true, the Ready.Message slice will include MsgStorageAppend and
	// MsgStorageApply messages. The messages will target a LocalAppendThread
	// and a LocalApplyThread, respectively. Messages to the same target must be
	// reliably processed in order. In other words, they can't be dropped (like
	// messages over the network) and those targeted at the same thread can't be
	// reordered. Messages to different targets can be processed in any order.
	//
	// MsgStorageAppend carries Raft log entries to append, election votes /
	// term changes / updated commit indexes to persist, and snapshots to apply.
	// All writes performed in service of a MsgStorageAppend must be durable
	// before response messages are delivered. However, if the MsgStorageAppend
	// carries no response messages, durability is not required. The message
	// assumes the role of the Entries, HardState, and Snapshot fields in Ready.
	//
	// MsgStorageApply carries committed entries to apply. Writes performed in
	// service of a MsgStorageApply need not be durable before response messages
	// are delivered. The message assumes the role of the CommittedEntries field
	// in Ready.
	//
	// Local messages each carry one or more response messages which should be
	// delivered after the corresponding storage write has been completed. These
	// responses may target the same node or may target other nodes. The storage
	// threads are not responsible for understanding the response messages, only
	// for delivering them to the correct target after performing the storage
	// write.
	AsyncStorageWrites bool

	// MaxSizePerMsg limits the max byte size of each append message. Smaller
	// value lowers the raft recovery cost(initial probing and message lost
	// during normal operation). On the other side, it might affect the
	// throughput during normal replication. Note: math.MaxUint64 for unlimited,
	// 0 for at most one entry per message.
	MaxSizePerMsg uint64
	// MaxCommittedSizePerReady limits the size of the committed entries which
	// can be applying at the same time.
	//
	// Despite its name (preserved for compatibility), this quota applies across
	// Ready structs to encompass all outstanding entries in unacknowledged
	// MsgStorageApply messages when AsyncStorageWrites is enabled.
	MaxCommittedSizePerReady uint64
	// MaxUncommittedEntriesSize limits the aggregate byte size of the
	// uncommitted entries that may be appended to a leader's log. Once this
	// limit is exceeded, proposals will begin to return ErrProposalDropped
	// errors. Note: 0 for no limit.
	MaxUncommittedEntriesSize uint64
	// MaxInflightMsgs limits the max number of in-flight append messages during
	// optimistic replication phase. The application transportation layer usually
	// has its own sending buffer over TCP/UDP. Setting MaxInflightMsgs to avoid
	// overflowing that sending buffer. TODO (xiangli): feedback to application to
	// limit the proposal rate?
	MaxInflightMsgs int
	// MaxInflightBytes limits the number of in-flight bytes in append messages.
	// Complements MaxInflightMsgs. Ignored if zero.
	//
	// This effectively bounds the bandwidth-delay product. Note that especially
	// in high-latency deployments setting this too low can lead to a dramatic
	// reduction in throughput. For example, with a peer that has a round-trip
	// latency of 100ms to the leader and this setting is set to 1 MB, there is a
	// throughput limit of 10 MB/s for this group. With RTT of 400ms, this drops
	// to 2.5 MB/s. See Little's law to understand the maths behind.
	MaxInflightBytes uint64

	// CheckQuorum specifies if the leader should check quorum activity. Leader
	// steps down when quorum is not active for an electionTimeout.
	CheckQuorum bool

	// PreVote enables the Pre-Vote algorithm described in raft thesis section
	// 9.6. This prevents disruption when a node that has been partitioned away
	// rejoins the cluster.
	PreVote bool

	// ReadOnlyOption specifies how the read only request is processed.
	//
	// ReadOnlySafe guarantees the linearizability of the read only request by
	// communicating with the quorum. It is the default and suggested option.
	//
	// ReadOnlyLeaseBased ensures linearizability of the read only request by
	// relying on the leader lease. It can be affected by clock drift.
	// If the clock drift is unbounded, leader might keep the lease longer than it
	// should (clock can move backward/pause without any bound). ReadIndex is not safe
	// in that case.
	// CheckQuorum MUST be enabled if ReadOnlyOption is ReadOnlyLeaseBased.
	ReadOnlyOption ReadOnlyOption

	// Logger is the logger used for raft log. For multinode which can host
	// multiple raft group, each raft group can have its own logger
	Logger Logger

	// DisableProposalForwarding set to true means that followers will drop
	// proposals, rather than forwarding them to the leader. One use case for
	// this feature would be in a situation where the Raft leader is used to
	// compute the data of a proposal, for example, adding a timestamp from a
	// hybrid logical clock to data in a monotonically increasing way. Forwarding
	// should be disabled to prevent a follower with an inaccurate hybrid
	// logical clock from assigning the timestamp and then forwarding the data
	// to the leader.
	DisableProposalForwarding bool

	// DisableConfChangeValidation turns off propose-time verification of
	// configuration changes against the currently active configuration of the
	// raft instance. These checks are generally sensible (cannot leave a joint
	// config unless in a joint config, et cetera) but they have false positives
	// because the active configuration may not be the most recent
	// configuration. This is because configurations are activated during log
	// application, and even the leader can trail log application by an
	// unbounded number of entries.
	// Symmetrically, the mechanism has false negatives - because the check may
	// not run against the "actual" config that will be the predecessor of the
	// newly proposed one, the check may pass but the new config may be invalid
	// when it is being applied. In other words, the checks are best-effort.
	//
	// Users should *not* use this option unless they have a reliable mechanism
	// (above raft) that serializes and verifies configuration changes. If an
	// invalid configuration change enters the log and gets applied, a panic
	// will result.
	//
	// This option may be removed once false positives are no longer possible.
	// See: https://github.com/etcd-io/raft/issues/80
	DisableConfChangeValidation bool

	// StepDownOnRemoval makes the leader step down when it is removed from the
	// group or demoted to a learner.
	//
	// This behavior will become unconditional in the future. See:
	// https://github.com/etcd-io/raft/issues/83
	StepDownOnRemoval bool

	// raft state tracer
	TraceLogger TraceLogger

	// StabilityScorer, if non-nil, enables HeirRaft (DESIGN.md): the leader
	// designates the most stable, log-complete follower as "heir" and biases
	// timing/dispatch/handover toward it. nil disables all HeirRaft
	// behaviour -- the mechanism is inert and behaviour is byte-identical to
	// stock. Voting/commit rules are never affected, with or without a
	// scorer set.
	StabilityScorer stability.Scorer

	// HeirElection enables the heir's short election timeout
	// (DESIGN_UPDATE.md D1): the heir draws HeirTimeout ticks plus jitter,
	// below ElectionTick, so it campaigns first on leader crash. Non-heirs
	// keep stock timing at the default NonHeirBackoff of 1.0 (D3). Requires
	// StabilityScorer to be set.
	HeirElection bool
	// HeirLease lets a voter skip the CheckQuorum lease for one sender only:
	// the heir the leader announced to it, and only once the voter itself
	// has not heard from the leader for max(HeirTimeout-1, 2) ticks (one
	// tick of allowance for tick phase)
	// (DESIGN_UPDATE.md D2). One vote per term and the log up-to-date check
	// are unchanged. Inert without HeirElection (no heir is ever known).
	// Disabled, with a warning, under ReadOnlyLeaseBased, whose reads rely
	// on the full lease -- the same way raft ignores MsgForgetLeader there.
	HeirLease bool
	// HeirLogPriority sends MsgApp to the heir first (DESIGN.md §2.7) --
	// dispatch ordering only, no change to commit/quorum semantics. Requires
	// StabilityScorer to be set.
	HeirLogPriority bool
	// GracefulHandover enables proactive leadership transfer to the heir on
	// self-detected leader degradation (DESIGN.md §2.6), reusing the
	// existing MsgTimeoutNow transfer path. Requires StabilityScorer to be
	// set.
	GracefulHandover bool

	// The following are HeirRaft tunables (DESIGN.md §5). All default to
	// the values below when left at their zero value; this is safe even
	// when every HeirRaft flag above is false, since they're then unused.

	// FreshnessSlack is how many entries a follower's Match may trail the
	// freshest live follower's Match and still count as in sync for heir
	// selection (DESIGN_UPDATE.md D5). 0 (zero value) means the default, 1;
	// FreshnessSlackStrict requests 0 (must match the freshest follower).
	FreshnessSlack int
	// HeirSyncGrace is how many ticks the current heir may be continuously
	// out of sync before the leader drops it (DESIGN_UPDATE.md D6: the
	// eligibility hysteresis). Default: ElectionTick.
	HeirSyncGrace int
	// HysteresisMargin is the minimum score lead (out of 255) a challenger
	// must have over the current heir before replacing it, to prevent
	// churn. Default: 40, about 3x the healthy-node score noise (p99 14)
	// measured on the testbed 2026-09-28 (DESIGN_UPDATE.md D7).
	HysteresisMargin uint8
	// MinHeirTenure is the minimum number of heartbeat intervals a heir must
	// hold the role before it can be replaced by a higher-scoring
	// challenger (churn control; ineligibility still forces replacement
	// immediately). Default: 10.
	MinHeirTenure int
	// HeirTimeout is the heir's election timeout in ticks, before jitter
	// (DESIGN_UPDATE.md D1). With HeirElection on it must satisfy
	// 2 <= HeirTimeout < ElectionTick and HeirTimeout > HeartbeatTick.
	// Default: 3, clamped to ElectionTick-1 for small election timeouts.
	HeirTimeout int
	// HeirJitter is the heir's jitter as a fraction of ElectionTick,
	// rounded down but never below 1 tick: the heir draws
	// HeirTimeout + rand[0, jitter] ticks, capped below ElectionTick. Must
	// be in (0,1]. Default: 0.1 (one tick at ElectionTick=10).
	HeirJitter float64
	// NonHeirBackoff is the multiplier non-heirs apply to their randomized
	// election timeout when a live heir is known (backoff*T + rand(T)).
	// Must be in [1,2]. Default: 1.0, i.e. exactly stock's [T, 2T), so a
	// failed heir falls back to stock timing (DESIGN_UPDATE.md D3); values
	// above 1 are for ablation only.
	NonHeirBackoff float64
	// HandoverThreshold is the leader's own score (out of 255) below which,
	// sustained for DegradeWindow ticks, a graceful handover is considered.
	// Default: 64.
	HandoverThreshold uint8
	// DegradeWindow is the number of consecutive ticks the leader's score
	// must stay below HandoverThreshold before a graceful handover
	// triggers (anti-flap filter). Default: 5.
	DegradeWindow int
	// HandoverCooldown is the minimum number of election timeouts between
	// voluntary graceful handovers, to prevent ping-pong. Default: 10.
	HandoverCooldown int

	// HeirRTTRank changes how the leader picks the heir among eligible
	// followers (DESIGN_UPDATE.md E8): stability score becomes a gate --
	// a follower is healthy if its score is within HysteresisMargin of the
	// healthiest eligible follower -- and the healthy follower with the
	// lowest round-trip time from the leader wins. The nearest follower
	// receives the leader's entries first, so it is the most likely to hold
	// the freshest log when the leader crashes (a hypothesis under test, not
	// a guarantee: equal RTTs give no ordering). Requires HeirElection and
	// PeerRTT. Off: selection is the score ranking of DESIGN_UPDATE.md D5/D6.
	HeirRTTRank bool
	// PeerRTT supplies the leader's current RTT estimate to each peer. Read
	// once per heartbeat interval on the leader. Required by HeirRTTRank.
	PeerRTT PeerRTTProvider
	// HeirRTTMargin is how much lower a challenger's RTT must be before it
	// replaces a healthy heir (churn control, like HysteresisMargin for
	// scores). Default: 2ms.
	HeirRTTMargin time.Duration

	// HeirISR (O7, experimental; off by default) turns on the "heir in the
	// commit set" variant: a leader commit will need the announced heir's ack
	// in addition to a strict quorum, and a voter will relax its vote rule for
	// the heir it believes the current leader announced. The leader numbers
	// its heir announcements (Message.HeirSeq) and followers echo the newest
	// one they adopted this term on MsgAppResp (Message.BeliefSeq). A leader
	// commit needs the current heir's ack (rule R2: the commit index never
	// exceeds the heir's Match) and counts a follower toward the quorum only
	// if its latest successful MsgAppResp this term echoed the current
	// announcement seq (rule R3, a strict quorum; this also applies when no
	// heir is announced). The relaxed vote rule (R4) is implemented for both
	// MsgVote and MsgPreVote: a voter also grants the heir it believes the
	// leader announced, even with a longer log of its own, when the
	// candidate's last log term and the voter's last log term both equal the
	// term of the adopted announcement (see isrHeirGrant). The belief is
	// volatile: it is cleared on restart.
	//
	// Two further rules keep the heir set safe and live (leader side):
	// R5, a heir is only set or replaced while the leader's commit index is
	// an entry of its own term and the candidate's Match covers it
	// (isrCanSetHeir; changeHeir enforces it for every caller and drops the
	// heir instead of setting one that fails it); R6, a heir that has not
	// acked an entry a strict majority acked, for HeirISRDropTicks
	// consecutive heartbeat intervals, is dropped and must re-earn
	// eligibility (maybeDropLaggingHeir).
	// Requires HeirElection.
	HeirISR bool
	// HeirISRDropTicks (O7; only with HeirISR) is how many consecutive
	// heartbeat intervals the heir may fail to ack an entry that a strict
	// majority has acked before the leader drops it (rule R6). Default: 2.
	HeirISRDropTicks int
}

func (c *Config) validate() error {
	if c.ID == None {
		return errors.New("cannot use none as id")
	}
	if IsLocalMsgTarget(c.ID) {
		return errors.New("cannot use local target as id")
	}

	if c.HeartbeatTick <= 0 {
		return errors.New("heartbeat tick must be greater than 0")
	}

	if c.ElectionTick <= c.HeartbeatTick {
		return errors.New("election tick must be greater than heartbeat tick")
	}

	if c.Storage == nil {
		return errors.New("storage cannot be nil")
	}

	if c.MaxUncommittedEntriesSize == 0 {
		c.MaxUncommittedEntriesSize = noLimit
	}

	// default MaxCommittedSizePerReady to MaxSizePerMsg because they were
	// previously the same parameter.
	if c.MaxCommittedSizePerReady == 0 {
		c.MaxCommittedSizePerReady = c.MaxSizePerMsg
	}

	if c.MaxInflightMsgs <= 0 {
		return errors.New("max inflight messages must be greater than 0")
	}
	if c.MaxInflightBytes == 0 {
		c.MaxInflightBytes = noLimit
	} else if c.MaxInflightBytes < c.MaxSizePerMsg {
		return errors.New("max inflight bytes must be >= max message size")
	}

	if c.Logger == nil {
		c.Logger = getLogger()
	}

	if c.ReadOnlyOption == ReadOnlyLeaseBased && !c.CheckQuorum {
		return errors.New("CheckQuorum must be enabled when ReadOnlyOption is ReadOnlyLeaseBased")
	}

	if err := c.validateHeirRaft(); err != nil {
		return err
	}

	return nil
}

// validateHeirRaft checks and defaults the HeirRaft Config surface
// (DESIGN.md §5). With StabilityScorer nil and every HeirRaft flag false --
// the default -- this only fills in tunable defaults that nothing reads yet;
// behaviour stays byte-identical to stock (CLAUDE.md constraint 4).
func (c *Config) validateHeirRaft() error {
	if (c.HeirElection || c.HeirLogPriority || c.GracefulHandover) && c.StabilityScorer == nil {
		return errors.New("HeirElection, HeirLogPriority, and GracefulHandover require a non-nil StabilityScorer")
	}

	if c.HeirISR && !c.HeirElection {
		return errors.New("HeirISR requires HeirElection")
	}

	if c.FreshnessSlack == 0 {
		c.FreshnessSlack = 1
	} else if c.FreshnessSlack < FreshnessSlackStrict {
		return errors.New("FreshnessSlack must be >= 0, or FreshnessSlackStrict")
	}
	if c.HeirSyncGrace == 0 {
		c.HeirSyncGrace = c.ElectionTick
	} else if c.HeirSyncGrace < 0 {
		return errors.New("HeirSyncGrace must be >= 0")
	}
	if c.HeirISRDropTicks == 0 {
		c.HeirISRDropTicks = 2
	} else if c.HeirISRDropTicks < 0 {
		return errors.New("HeirISRDropTicks must be >= 0")
	}
	if c.HysteresisMargin == 0 {
		c.HysteresisMargin = 40
	}
	if c.MinHeirTenure == 0 {
		c.MinHeirTenure = 10
	} else if c.MinHeirTenure < 0 {
		return errors.New("MinHeirTenure must be >= 0")
	}
	if c.HeirTimeout == 0 {
		c.HeirTimeout = 3
		if c.HeirTimeout > c.ElectionTick-1 {
			c.HeirTimeout = c.ElectionTick - 1
		}
	}
	if c.HeirElection {
		if c.HeirTimeout < 2 || c.HeirTimeout >= c.ElectionTick {
			return errors.New("HeirTimeout must be in [2, ElectionTick)")
		}
		if c.HeirTimeout <= c.HeartbeatTick {
			return errors.New("HeirTimeout must be greater than HeartbeatTick")
		}
	} else if c.HeirTimeout < 0 {
		return errors.New("HeirTimeout must be >= 0")
	}
	if c.HeirJitter == 0 {
		c.HeirJitter = 0.1
	} else if c.HeirJitter < 0 || c.HeirJitter > 1 {
		return errors.New("HeirJitter must be in (0,1]")
	}
	if c.NonHeirBackoff == 0 {
		c.NonHeirBackoff = 1.0
	} else if c.NonHeirBackoff < 1 || c.NonHeirBackoff > 2 {
		return errors.New("NonHeirBackoff must be in [1,2]")
	}
	if c.HandoverThreshold == 0 {
		c.HandoverThreshold = 64
	}
	if c.DegradeWindow == 0 {
		c.DegradeWindow = 5
	} else if c.DegradeWindow < 0 {
		return errors.New("DegradeWindow must be >= 0")
	}
	if c.HandoverCooldown == 0 {
		c.HandoverCooldown = 10
	} else if c.HandoverCooldown < 0 {
		return errors.New("HandoverCooldown must be >= 0")
	}
	if c.HeirRTTRank && (!c.HeirElection || c.PeerRTT == nil) {
		return errors.New("HeirRTTRank requires HeirElection and a non-nil PeerRTT")
	}
	if c.HeirRTTMargin == 0 {
		c.HeirRTTMargin = 2 * time.Millisecond
	} else if c.HeirRTTMargin < 0 {
		return errors.New("HeirRTTMargin must be >= 0")
	}

	return nil
}

type raft struct {
	id uint64

	Term uint64
	Vote uint64

	readStates []ReadState

	// the log
	raftLog *raftLog

	maxMsgSize         entryEncodingSize
	maxUncommittedSize entryPayloadSize

	trk tracker.ProgressTracker

	state StateType

	// isLearner is true if the local raft node is a learner.
	isLearner bool

	// msgs contains the list of messages that should be sent out immediately to
	// other nodes.
	//
	// Messages in this list must target other nodes.
	msgs []*pb.Message
	// msgsAfterAppend contains the list of messages that should be sent after
	// the accumulated unstable state (e.g. term, vote, []entry, and snapshot)
	// has been persisted to durable storage. This includes waiting for any
	// unstable state that is already in the process of being persisted (i.e.
	// has already been handed out in a prior Ready struct) to complete.
	//
	// Messages in this list may target other nodes or may target this node.
	//
	// Messages in this list have the type MsgAppResp, MsgVoteResp, or
	// MsgPreVoteResp. See the comment in raft.send for details.
	msgsAfterAppend []*pb.Message

	// the leader id
	lead uint64
	// leadTransferee is id of the leader transfer target when its value is not zero.
	// Follow the procedure defined in raft thesis 3.10.
	leadTransferee uint64
	// Only one conf change may be pending (in the log, but not yet
	// applied) at a time. This is enforced via pendingConfIndex, which
	// is set to a value >= the log index of the latest pending
	// configuration change (if any). Config changes are only allowed to
	// be proposed if the leader's applied index is greater than this
	// value.
	pendingConfIndex uint64
	// disableConfChangeValidation is Config.DisableConfChangeValidation,
	// see there for details.
	disableConfChangeValidation bool
	// an estimate of the size of the uncommitted tail of the Raft log. Used to
	// prevent unbounded log growth. Only maintained by the leader. Reset on
	// term changes.
	uncommittedSize entryPayloadSize

	readOnly *readOnly

	// number of ticks since it reached last electionTimeout when it is leader
	// or candidate.
	// number of ticks since it reached last electionTimeout or received a
	// valid message from current leader when it is a follower.
	electionElapsed int

	// number of ticks since it reached last heartbeatTimeout.
	// only leader keeps heartbeatElapsed.
	heartbeatElapsed int

	checkQuorum bool
	preVote     bool

	heartbeatTimeout int
	electionTimeout  int
	// randomizedElectionTimeout is a random number between
	// [electiontimeout, 2 * electiontimeout - 1]. It gets reset
	// when raft changes its state to follower or candidate.
	randomizedElectionTimeout int
	disableProposalForwarding bool
	stepDownOnRemoval         bool

	tick func()
	step stepFunc

	logger Logger

	// pendingReadIndexMessages is used to store messages of type MsgReadIndex
	// that can't be answered as new leader didn't committed any log in
	// current term. Those will be handled as fast as first log is committed in
	// current term.
	pendingReadIndexMessages []*pb.Message

	traceLogger TraceLogger

	// stabilityScorer is Config.StabilityScorer. nil unless HeirRaft is in
	// use (DESIGN.md §2.1) -- follower response construction must check this
	// for nil rather than assuming any HeirRaft flag implies it's set.
	stabilityScorer stability.Scorer

	// heirElection, freshnessSlack, heirSyncGrace, hysteresisMargin and
	// minHeirTenure mirror the matching Config fields (DESIGN.md §2.3/§5,
	// DESIGN_UPDATE.md D5/D6; freshnessSlack is already resolved to >= 0). heirElection gates whether
	// selectHeir does anything at all; false (the default) makes it a no-op,
	// so r.heir/r.knownHeir stay None forever and the wire format is
	// byte-identical to stock (CLAUDE.md constraint 4).
	heirElection bool
	// heirLease mirrors Config.HeirLease (DESIGN_UPDATE.md D2), forced off
	// under ReadOnlyLeaseBased.
	heirLease bool
	// heirAnnounced is true once this leader has had a heir in the current
	// term, so heirStamp keeps sending (an explicit 0 after a drop).
	heirAnnounced    bool
	freshnessSlack   uint64
	heirSyncGrace    int
	hysteresisMargin uint8
	minHeirTenure    int
	// heirJitter and nonHeirBackoff mirror Config.HeirJitter/NonHeirBackoff
	// (DESIGN.md §2.5, §5): the three-way randomizedElectionTimeout rule in
	// resetRandomizedElectionTimeout consumes these directly.
	heirJitter     float64
	nonHeirBackoff float64
	// heirTimeout mirrors Config.HeirTimeout (DESIGN_UPDATE.md D1).
	heirTimeout int
	// heirSilence counts ticks since this node last heard from a leader
	// (MsgApp/MsgHeartbeat/MsgSnap) or changed term. Unlike electionElapsed
	// it is NOT reset when this node starts a campaign round, so it bounds
	// the heir window: the heir fast path applies only while
	// heirSilence < electionTimeout (DESIGN_UPDATE.md D1/D4).
	heirSilence int

	// heir is this leader's currently designated successor (DESIGN.md §2.3).
	// None when no eligible follower exists. Soft state: cleared in
	// (*raft).reset on every term change, never persisted.
	heir uint64
	// heirTenure counts consecutive heartbeat intervals r.heir has held the
	// role, for the minHeirTenure hysteresis check in selectHeir.
	heirTenure int

	// heirRTTRank, peerRTT and heirRTTMargin mirror the matching Config
	// fields (DESIGN_UPDATE.md E8; heir_rtt.go).
	heirRTTRank   bool
	peerRTT       PeerRTTProvider
	heirRTTMargin time.Duration
	// heirChurn counts every replacement (or loss) of a previously-set heir
	// over this raft instance's lifetime (DESIGN.md §2.3: "heir-churn count
	// is a first-class metric"). Deliberately NOT reset in (*raft).reset --
	// it's a cumulative monitoring counter, not soft state.
	heirChurn uint64
	// gracefulHandoverCount counts every proactive leadership transfer this
	// leader has actually triggered via maybeGracefulHandover (DESIGN.md
	// §2.6), for etcd's etcd_heirraft_graceful_handover_total metric (T5.2).
	// Same precedent as heirChurn: cumulative, monitoring-only, deliberately
	// NOT reset in (*raft).reset.
	gracefulHandoverCount uint64

	// knownHeir is follower-side soft state: the heir the leader last
	// announced (DESIGN.md §2.4). Valid for the whole term -- cleared in
	// (*raft).reset on term change, or by the leader announcing another heir
	// or an explicit 0. No tick-based expiry (DESIGN_UPDATE.md D4).
	knownHeir uint64

	// leaderTicks counts this node's ticks as leader (monotonic, never
	// reset). Followers' Progress.LastAckTick is stamped with it, so ack age
	// is leaderTicks - LastAckTick (DESIGN_UPDATE.md D6).
	leaderTicks uint64

	// gracefulHandover, handoverThreshold, degradeWindow and handoverCooldown
	// mirror the matching Config fields (DESIGN.md §2.6/§5). gracefulHandover
	// gates whether maybeGracefulHandover does anything at all.
	gracefulHandover  bool
	handoverThreshold uint8
	degradeWindow     int
	handoverCooldown  int

	// degradeTicks counts consecutive heartbeat intervals this leader's own
	// stability score has stayed below handoverThreshold (DESIGN.md §2.6
	// anti-flap: a handover is only considered once this reaches
	// degradeWindow). handoverCooldownRemaining is the number of ticks left
	// before another voluntary handover may be triggered, set to
	// handoverCooldown*electionTimeout each time one fires (DESIGN.md §2.6:
	// "at most one voluntary handover per handoverCooldown", preventing
	// ping-pong). Both are leader-only soft state, cleared in (*raft).reset.
	degradeTicks              int
	handoverCooldownRemaining int

	// heirLogPriority mirrors Config.HeirLogPriority (DESIGN.md §2.7):
	// bcastAppend sends to the heir first when set, narrowing its expected
	// log lag at crash time. Dispatch ordering only -- commit rule, quorum
	// semantics and acknowledgement handling are untouched.
	heirLogPriority bool

	// heirISR mirrors Config.HeirISR (O7).
	heirISR bool
	// heirSeq is leader-only soft state: it counts this term's heir
	// announcement changes (bumped by changeHeir on set, change and drop).
	// Cleared in (*raft).reset.
	heirSeq uint64
	// heirISRDropTicks mirrors Config.HeirISRDropTicks (rule R6).
	heirISRDropTicks int
	// heirBlockIdx and heirBlockTicks track rule R6's current lag episode:
	// the first strict-majority-acked index the heir had not acked, and the
	// heartbeat intervals the heir has failed to ack it since. Leader-only;
	// cleared in (*raft).reset and whenever the heir changes.
	// heirISRLagDrops counts R6 drops over this instance's lifetime: like
	// heirChurn, monitoring-only and deliberately NOT reset.
	heirBlockIdx    uint64
	heirBlockTicks  int
	heirISRLagDrops uint64
	// heirISRBlockedIntervals counts heartbeat intervals in which the heir
	// blocked commit (rule R6's blocked condition); lifetime, not reset.
	heirISRBlockedIntervals uint64
	// isrBelief is follower-side state: the newest heir announcement adopted
	// (highest seq of the newest term seen). Deliberately NOT cleared in
	// (*raft).reset, so it survives term changes; it is volatile, so a
	// restart (newRaft) starts from zero.
	isrBelief heirBelief
}

// heirBelief is a follower's record of the leader's latest heir announcement
// (O7): the term it was made in, its sequence number and the announced heir.
type heirBelief struct {
	term, seq, heir uint64
}

func newRaft(c *Config) *raft {
	if err := c.validate(); err != nil {
		panic(err.Error())
	}
	raftlog := newLogWithSize(c.Storage, c.Logger, entryEncodingSize(c.MaxCommittedSizePerReady))
	hs, cs, err := c.Storage.InitialState()
	if err != nil {
		panic(err) // TODO(bdarnell)
	}

	r := &raft{
		id:                          c.ID,
		lead:                        None,
		isLearner:                   false,
		raftLog:                     raftlog,
		maxMsgSize:                  entryEncodingSize(c.MaxSizePerMsg),
		maxUncommittedSize:          entryPayloadSize(c.MaxUncommittedEntriesSize),
		trk:                         tracker.MakeProgressTracker(c.MaxInflightMsgs, c.MaxInflightBytes),
		electionTimeout:             c.ElectionTick,
		heartbeatTimeout:            c.HeartbeatTick,
		logger:                      c.Logger,
		checkQuorum:                 c.CheckQuorum,
		preVote:                     c.PreVote,
		readOnly:                    newReadOnly(c.ReadOnlyOption),
		disableProposalForwarding:   c.DisableProposalForwarding,
		disableConfChangeValidation: c.DisableConfChangeValidation,
		stepDownOnRemoval:           c.StepDownOnRemoval,
		traceLogger:                 c.TraceLogger,
		stabilityScorer:             c.StabilityScorer,
		heirElection:                c.HeirElection,
		heirISR:                     c.HeirISR,
		heirISRDropTicks:            c.HeirISRDropTicks,
		heirLease:                   c.HeirLease && c.ReadOnlyOption != ReadOnlyLeaseBased,
		freshnessSlack:              resolveFreshnessSlack(c.FreshnessSlack),
		heirSyncGrace:               c.HeirSyncGrace,
		hysteresisMargin:            c.HysteresisMargin,
		minHeirTenure:               c.MinHeirTenure,
		heirJitter:                  c.HeirJitter,
		heirTimeout:                 c.HeirTimeout,
		nonHeirBackoff:              c.NonHeirBackoff,
		gracefulHandover:            c.GracefulHandover,
		handoverThreshold:           c.HandoverThreshold,
		degradeWindow:               c.DegradeWindow,
		handoverCooldown:            c.HandoverCooldown,
		heirLogPriority:             c.HeirLogPriority,
		heirRTTRank:                 c.HeirRTTRank,
		peerRTT:                     c.PeerRTT,
		heirRTTMargin:               c.HeirRTTMargin,
	}

	traceInitState(r)

	lastID := r.raftLog.lastEntryID()
	cfg, trk, err := confchange.Restore(confchange.Changer{
		Tracker:   r.trk,
		LastIndex: lastID.index,
	}, cs)
	if err != nil {
		panic(err)
	}
	assertConfStatesEquivalent(r.logger, cs, r.switchToConfig(cfg, trk))

	if !IsEmptyHardState(hs) {
		r.loadState(hs)
	}
	if c.Applied > 0 {
		raftlog.appliedTo(c.Applied, 0 /* size */)
	}
	r.becomeFollower(r.Term, None)

	var nodesStrs []string
	for _, n := range r.trk.VoterNodes() {
		nodesStrs = append(nodesStrs, fmt.Sprintf("%x", n))
	}

	// TODO(pav-kv): it should be ok to simply print %+v for lastID.
	r.logger.Infof("newRaft %x [peers: [%s], term: %d, commit: %d, applied: %d, lastindex: %d, lastterm: %d]",
		r.id, strings.Join(nodesStrs, ","), r.Term, r.raftLog.committed, r.raftLog.applied, lastID.index, lastID.term)
	if c.HeirLease && c.ReadOnlyOption == ReadOnlyLeaseBased {
		r.logger.Warningf("%x HeirLease disabled: incompatible with ReadOnlyLeaseBased (lease reads rely on the full CheckQuorum lease)", r.id)
	}
	return r
}

func (r *raft) hasLeader() bool { return r.lead != None }

func (r *raft) softState() SoftState {
	ss := SoftState{Lead: r.lead, RaftState: r.state}
	if r.heirISR {
		ss.Heir, ss.HeirSeq = r.heir, r.heirSeq
	}
	return ss
}

func (r *raft) hardState() *pb.HardState {
	return &pb.HardState{
		Term:   new(r.Term),
		Vote:   new(r.Vote),
		Commit: new(r.raftLog.committed),
	}
}

// send schedules persisting state to a stable storage and AFTER that
// sending the message (as part of next Ready message processing).
func (r *raft) send(m *pb.Message) {
	if m.GetFrom() == None {
		m.From = new(r.id)
	}
	if m.GetType() == pb.MsgVote || m.GetType() == pb.MsgVoteResp || m.GetType() == pb.MsgPreVote || m.GetType() == pb.MsgPreVoteResp {
		if m.GetTerm() == 0 {
			// All {pre-,}campaign messages need to have the term set when
			// sending.
			// - MsgVote: m.Term is the term the node is campaigning for,
			//   non-zero as we increment the term when campaigning.
			// - MsgVoteResp: m.Term is the new r.Term if the MsgVote was
			//   granted, non-zero for the same reason MsgVote is
			// - MsgPreVote: m.Term is the term the node will campaign,
			//   non-zero as we use m.Term to indicate the next term we'll be
			//   campaigning for
			// - MsgPreVoteResp: m.Term is the term received in the original
			//   MsgPreVote if the pre-vote was granted, non-zero for the
			//   same reasons MsgPreVote is
			r.logger.Panicf("term should be set when sending %s", m.GetType())
		}
	} else {
		if m.GetTerm() != 0 {
			r.logger.Panicf("term should not be set when sending %s (was %d)", m.GetType(), m.GetTerm())
		}
		// do not attach term to MsgProp, MsgReadIndex
		// proposals are a way to forward to the leader and
		// should be treated as local message.
		// MsgReadIndex is also forwarded to leader.
		if m.GetType() != pb.MsgProp && m.GetType() != pb.MsgReadIndex {
			m.Term = new(r.Term)
		}
	}
	if m.GetType() == pb.MsgAppResp || m.GetType() == pb.MsgVoteResp || m.GetType() == pb.MsgPreVoteResp {
		// If async storage writes are enabled, messages added to the msgs slice
		// are allowed to be sent out before unstable state (e.g. log entry
		// writes and election votes) have been durably synced to the local
		// disk.
		//
		// For most message types, this is not an issue. However, response
		// messages that relate to "voting" on either leader election or log
		// appends require durability before they can be sent. It would be
		// incorrect to publish a vote in an election before that vote has been
		// synced to stable storage locally. Similarly, it would be incorrect to
		// acknowledge a log append to the leader before that entry has been
		// synced to stable storage locally.
		//
		// Per the Raft thesis, section 3.8 Persisted state and server restarts:
		//
		// > Raft servers must persist enough information to stable storage to
		// > survive server restarts safely. In particular, each server persists
		// > its current term and vote; this is necessary to prevent the server
		// > from voting twice in the same term or replacing log entries from a
		// > newer leader with those from a deposed leader. Each server also
		// > persists new log entries before they are counted towards the entries’
		// > commitment; this prevents committed entries from being lost or
		// > “uncommitted” when servers restart
		//
		// To enforce this durability requirement, these response messages are
		// queued to be sent out as soon as the current collection of unstable
		// state (the state that the response message was predicated upon) has
		// been durably persisted. This unstable state may have already been
		// passed to a Ready struct whose persistence is in progress or may be
		// waiting for the next Ready struct to begin being written to Storage.
		// These messages must wait for all of this state to be durable before
		// being published.
		//
		// Rejected responses (m.Reject == true) present an interesting case
		// where the durability requirement is less unambiguous. A rejection may
		// be predicated upon unstable state. For instance, a node may reject a
		// vote for one peer because it has already begun syncing its vote for
		// another peer. Or it may reject a vote from one peer because it has
		// unstable log entries that indicate that the peer is behind on its
		// log. In these cases, it is likely safe to send out the rejection
		// response immediately without compromising safety in the presence of a
		// server restart. However, because these rejections are rare and
		// because the safety of such behavior has not been formally verified,
		// we err on the side of safety and omit a `&& !m.Reject` condition
		// above.
		r.msgsAfterAppend = append(r.msgsAfterAppend, m)
		traceSendMessage(r, m)
	} else {
		if m.GetTo() == r.id {
			r.logger.Panicf("message should not be self-addressed when sending %s", m.GetType())
		}
		r.msgs = append(r.msgs, m)
		traceSendMessage(r, m)
	}
}

// sendAppend sends an append RPC with new entries (if any) and the
// current commit index to the given peer.
func (r *raft) sendAppend(to uint64) {
	r.maybeSendAppend(to, true)
}

// maybeSendAppend sends an append RPC with new entries to the given peer,
// if necessary. Returns true if a message was sent. The sendIfEmpty
// argument controls whether messages with no entries will be sent
// ("empty" messages are useful to convey updated Commit indexes, but
// are undesirable when we're sending multiple messages in a batch).
//
// TODO(pav-kv): make invocation of maybeSendAppend stateless. The Progress
// struct contains all the state necessary for deciding whether to send a
// message.
func (r *raft) maybeSendAppend(to uint64, sendIfEmpty bool) bool {
	pr := r.trk.Progress[to]
	if pr.IsPaused() {
		return false
	}

	prevIndex := pr.Next - 1
	prevTerm, err := r.raftLog.term(prevIndex)
	if err != nil {
		// The log probably got truncated at >= pr.Next, so we can't catch up the
		// follower log anymore. Send a snapshot instead.
		return r.maybeSendSnapshot(to, pr)
	}

	var ents []*pb.Entry
	// In a throttled StateReplicate only send empty MsgApp, to ensure progress.
	// Otherwise, if we had a full Inflights and all inflight messages were in
	// fact dropped, replication to that follower would stall. Instead, an empty
	// MsgApp will eventually reach the follower (heartbeats responses prompt the
	// leader to send an append), allowing it to be acked or rejected, both of
	// which will clear out Inflights.
	if pr.State != tracker.StateReplicate || !pr.Inflights.Full() {
		ents, err = r.raftLog.entries(pr.Next, r.maxMsgSize)
	}
	if len(ents) == 0 && !sendIfEmpty {
		return false
	}
	// TODO(pav-kv): move this check up to where err is returned.
	if err != nil { // send a snapshot if we failed to get the entries
		return r.maybeSendSnapshot(to, pr)
	}

	// Send the actual MsgApp otherwise, and update the progress accordingly.
	r.send(&pb.Message{
		To:      new(to),
		Type:    pb.MsgApp.Enum(),
		Index:   new(prevIndex),
		LogTerm: new(prevTerm),
		Entries: ents,
		Commit:  new(r.raftLog.committed),
		Heir:    r.heirStamp(),
		HeirSeq: r.heirSeqStamp(),
	})
	pr.SentEntries(len(ents), uint64(payloadsSize(ents)))
	pr.SentCommit(r.raftLog.committed)
	return true
}

// maybeSendSnapshot fetches a snapshot from Storage, and sends it to the given
// node. Returns true iff the snapshot message has been emitted successfully.
func (r *raft) maybeSendSnapshot(to uint64, pr *tracker.Progress) bool {
	if !pr.RecentActive {
		r.logger.Debugf("ignore sending snapshot to %x since it is not recently active", to)
		return false
	}

	snapshot, err := r.raftLog.snapshot()
	if err != nil {
		if err == ErrSnapshotTemporarilyUnavailable {
			r.logger.Debugf("%x failed to send snapshot to %x because snapshot is temporarily unavailable", r.id, to)
			return false
		}
		panic(err) // TODO(bdarnell)
	}
	if IsEmptySnap(snapshot) {
		panic("need non-empty snapshot")
	}
	sindex, sterm := snapshot.GetMetadata().GetIndex(), snapshot.GetMetadata().GetTerm()
	r.logger.Debugf("%x [firstindex: %d, commit: %d] sent snapshot[index: %d, term: %d] to %x [%s]",
		r.id, r.raftLog.firstIndex(), r.raftLog.committed, sindex, sterm, to, pr)
	pr.BecomeSnapshot(sindex)
	r.logger.Debugf("%x paused sending replication messages to %x [%s]", r.id, to, pr)

	r.send(&pb.Message{To: new(to), Type: pb.MsgSnap.Enum(), Snapshot: snapshot})
	return true
}

// sendHeartbeat sends a heartbeat RPC to the given peer.
func (r *raft) sendHeartbeat(to uint64, ctx []byte) {
	pr := r.trk.Progress[to]
	// Attach the commit as min(to.matched, r.committed).
	// When the leader sends out heartbeat message,
	// the receiver(follower) might not be matched with the leader
	// or it might not have all the committed entries.
	// The leader MUST NOT forward the follower's commit to
	// an unmatched index.
	commit := min(pr.Match, r.raftLog.committed)
	r.send(&pb.Message{
		To:      new(to),
		Type:    pb.MsgHeartbeat.Enum(),
		Commit:  new(commit),
		Context: ctx,
		Heir:    r.heirStamp(),
		HeirSeq: r.heirSeqStamp(),
	})
	pr.SentCommit(commit)
}

// bcastAppend sends RPC, with entries to all peers that are not up-to-date
// according to the progress recorded in r.trk.
func (r *raft) bcastAppend() {
	// DESIGN.md §2.7: when HeirLogPriority is set, send to the heir first --
	// dispatch ordering only, so this narrows the heir's expected log lag at
	// crash time without touching commit rule, quorum semantics, or
	// acknowledgement handling. Zero effect when unset or no heir is
	// selected (CLAUDE.md constraint 4: byte-identical to stock).
	if r.heirLogPriority && r.heir != None {
		if _, ok := r.trk.Progress[r.heir]; ok {
			r.sendAppend(r.heir)
		}
	}
	r.trk.Visit(func(id uint64, _ *tracker.Progress) {
		if id == r.id {
			return
		}
		if r.heirLogPriority && id == r.heir {
			return
		}
		r.sendAppend(id)
	})
}

// bcastHeartbeat sends RPC, without entries to all the peers.
func (r *raft) bcastHeartbeat() {
	r.bcastHeartbeatWithCtx(r.readOnly.heartbeatCtx())
}

func (r *raft) bcastHeartbeatWithCtx(ctx []byte) {
	r.trk.Visit(func(id uint64, _ *tracker.Progress) {
		if id == r.id {
			return
		}
		r.sendHeartbeat(id, ctx)
	})
}

func (r *raft) appliedTo(index uint64, size entryEncodingSize) {
	oldApplied := r.raftLog.applied
	newApplied := max(index, oldApplied)
	r.raftLog.appliedTo(newApplied, size)

	if r.trk.Config.AutoLeave && newApplied >= r.pendingConfIndex && r.state == StateLeader {
		// If the current (and most recent, at least for this leader's term)
		// configuration should be auto-left, initiate that now. We use a
		// nil Data which unmarshals into an empty ConfChangeV2 and has the
		// benefit that appendEntry can never refuse it based on its size
		// (which registers as zero).
		m, err := confChangeToMsg(nil)
		if err != nil {
			panic(err)
		}
		// NB: this proposal can't be dropped due to size, but can be
		// dropped if a leadership transfer is in progress. We'll keep
		// checking this condition on each applied entry, so either the
		// leadership transfer will succeed and the new leader will leave
		// the joint configuration, or the leadership transfer will fail,
		// and we will propose the config change on the next advance.
		if err := r.Step(m); err != nil {
			r.logger.Debugf("not initiating automatic transition out of joint configuration %s: %v", r.trk.Config, err)
		} else {
			r.logger.Infof("initiating automatic transition out of joint configuration %s", r.trk.Config)
		}
	}
}

func (r *raft) appliedSnap(snap *pb.Snapshot) {
	index := snap.GetMetadata().GetIndex()
	r.raftLog.stableSnapTo(index)
	r.appliedTo(index, 0 /* size */)
}

// maybeCommit attempts to advance the commit index. Returns true if the commit
// index changed (in which case the caller should call r.bcastAppend). This can
// only be called in StateLeader.
func (r *raft) maybeCommit() bool {
	defer traceCommit(r)

	return r.raftLog.maybeCommit(entryID{term: r.Term, index: r.committedIndex()})
}

func (r *raft) reset(term uint64) {
	if r.Term != term {
		r.Term = term
		r.Vote = None
	}
	r.lead = None

	// HeirRaft soft state (DESIGN.md §2.3/§2.4): both the leader's designated
	// heir and a follower's belief about who the heir is are lost on every
	// term change. heirChurn is deliberately left untouched -- it's a
	// cumulative metric, not soft state. Cleared BEFORE the timeout draw
	// below, so the new term's timeout never uses the old term's heir
	// (DESIGN_UPDATE.md D4 follow-up, 2026-09-28).
	r.heir = None
	r.heirSeq = 0 // isrBelief is deliberately kept (see its doc comment)
	r.heirBlockIdx, r.heirBlockTicks = 0, 0
	r.heirTenure = 0
	r.heirAnnounced = false
	r.knownHeir = None
	r.heirSilence = 0
	r.degradeTicks = 0
	r.handoverCooldownRemaining = 0

	r.electionElapsed = 0
	r.heartbeatElapsed = 0
	r.resetRandomizedElectionTimeout()

	r.abortLeaderTransfer()

	r.trk.ResetVotes()
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		*pr = tracker.Progress{
			Match:     0,
			Next:      r.raftLog.lastIndex() + 1,
			Inflights: tracker.NewInflights(r.trk.MaxInflight, r.trk.MaxInflightBytes),
			IsLearner: pr.IsLearner,
		}
		if id == r.id {
			pr.Match = r.raftLog.lastIndex()
		}
	})

	r.pendingConfIndex = 0
	r.uncommittedSize = 0
	r.readOnly = newReadOnly(r.readOnly.option)

}

func (r *raft) appendEntry(es ...*pb.Entry) (accepted bool) {
	li := r.raftLog.lastIndex()
	cloned := make([]*pb.Entry, len(es))
	for i := range es {
		// TODO: Consider whether cloning/copying is necessary at all, and aim to eliminate it if possible.
		cloned[i] = proto.Clone(es[i]).(*pb.Entry)
		cloned[i].Term = new(r.Term)
		cloned[i].Index = new(li + 1 + uint64(i))
	}
	// Track the size of this uncommitted proposal.
	if !r.increaseUncommittedSize(cloned) {
		r.logger.Warningf(
			"%x appending new entries to log would exceed uncommitted entry size limit; dropping proposal",
			r.id,
		)
		// Drop the proposal.
		return false
	}

	traceReplicate(r, cloned...)

	// use latest "last" index after truncate/append
	li = r.raftLog.append(cloned...)
	// The leader needs to self-ack the entries just appended once they have
	// been durably persisted (since it doesn't send an MsgApp to itself). This
	// response message will be added to msgsAfterAppend and delivered back to
	// this node after these entries have been written to stable storage. When
	// handled, this is roughly equivalent to:
	//
	//  r.trk.Progress[r.id].MaybeUpdate(e.Index)
	//  if r.maybeCommit() {
	//  	r.bcastAppend()
	//  }
	r.send(&pb.Message{To: new(r.id), Type: pb.MsgAppResp.Enum(), Index: new(li)})
	return true
}

// tickElection is run by followers and candidates after r.electionTimeout.
func (r *raft) tickElection() {
	r.electionElapsed++
	r.heirSilence++

	if r.promotable() && r.pastElectionTimeout() {
		r.electionElapsed = 0
		if err := r.Step(&pb.Message{From: new(r.id), Type: pb.MsgHup.Enum()}); err != nil {
			r.logger.Debugf("error occurred during election: %v", err)
		}
	}
}

// tickHeartbeat is run by leaders to send a MsgBeat after r.heartbeatTimeout.
func (r *raft) tickHeartbeat() {
	r.leaderTicks++
	r.heartbeatElapsed++
	r.electionElapsed++

	// Heir selection and the self-degradation check must run before the
	// CheckQuorum branch below (T5.2, real bug found via live 3-node
	// cluster testing, 2026-07-31, RESEARCH_LOG.md): CheckQuorum (vanilla
	// raft, stepLeader's MsgCheckQuorum case) periodically zeroes every
	// Progress.RecentActive as its own bookkeeping for the next CheckQuorum
	// window. With etcd's real defaults (HeartbeatTick=1, so
	// heartbeatElapsed hits its threshold on literally every tick), that
	// reset coincides with a selectHeir call once every
	// electionTimeout/heartbeatTimeout ticks. Running CheckQuorum first
	// used to make selectHeir read the just-zeroed RecentActive on that
	// tick, treating a perfectly healthy heir as suddenly ineligible and
	// replacing it unconditionally -- bypassing hysteresis/tenure via the
	// "heir became ineligible" branch, then reselecting it the very next
	// tick once fresh responses arrived. Running heir selection first means
	// it always sees the prior interval's settled RecentActive state.
	//
	// This block deliberately only peeks at the heartbeatElapsed condition
	// (read-only, no reset here) and doesn't send anything itself -- the
	// actual heartbeat broadcast (MsgBeat) stays at its original position
	// below, gated on a state check performed *after* CheckQuorum, so a
	// leader that steps down via CheckQuorum on this exact tick still sends
	// no trailing heartbeat (vanilla raft's existing, correct behaviour --
	// first attempt at this fix moved the whole heartbeat block up and
	// broke that invariant, caught by testdata/checkquorum.txt).
	if r.state == StateLeader && r.heartbeatElapsed >= r.heartbeatTimeout {
		r.maybeDropLaggingHeir()
		r.selectHeir()
		r.maybeGracefulHandover()
	}

	if r.electionElapsed >= r.electionTimeout {
		r.electionElapsed = 0
		if r.checkQuorum {
			if err := r.Step(&pb.Message{From: new(r.id), Type: pb.MsgCheckQuorum.Enum()}); err != nil {
				r.logger.Debugf("error occurred during checking sending heartbeat: %v", err)
			}
		}
		// If current leader cannot transfer leadership in electionTimeout, it becomes leader again.
		if r.state == StateLeader && r.leadTransferee != None {
			r.abortLeaderTransfer()
		}
	}

	if r.state != StateLeader {
		return
	}

	if r.heartbeatElapsed >= r.heartbeatTimeout {
		r.heartbeatElapsed = 0
		if err := r.Step(&pb.Message{From: new(r.id), Type: pb.MsgBeat.Enum()}); err != nil {
			r.logger.Debugf("error occurred during checking sending heartbeat: %v", err)
		}
	}
}

func (r *raft) becomeFollower(term uint64, lead uint64) {
	r.step = stepFollower
	r.reset(term)
	r.tick = r.tickElection
	r.lead = lead
	r.state = StateFollower
	r.logger.Infof("%x became follower at term %d", r.id, r.Term)

	traceBecomeFollower(r)
}

func (r *raft) becomeCandidate() {
	// TODO(xiangli) remove the panic when the raft implementation is stable
	if r.state == StateLeader {
		panic("invalid transition [leader -> candidate]")
	}
	r.step = stepCandidate
	r.reset(r.Term + 1)
	r.tick = r.tickElection
	r.Vote = r.id
	r.state = StateCandidate
	r.logger.Infof("%x became candidate at term %d", r.id, r.Term)

	traceBecomeCandidate(r)
}

func (r *raft) becomePreCandidate() {
	// TODO(xiangli) remove the panic when the raft implementation is stable
	if r.state == StateLeader {
		panic("invalid transition [leader -> pre-candidate]")
	}
	// Becoming a pre-candidate changes our step functions and state,
	// but doesn't change anything else. In particular it does not increase
	// r.Term or change r.Vote.
	r.step = stepCandidate
	r.trk.ResetVotes()
	r.tick = r.tickElection
	r.lead = None
	r.state = StatePreCandidate

	// becomePreCandidate does not call reset(), so a PreCandidate round
	// that stalls would otherwise retry on whatever timeout was last drawn.
	// The heir redraws each round instead: another short heir draw while
	// inside the heir window (DESIGN_UPDATE.md D1 fast retry), or the
	// stock fallback once it has passed.
	if r.heirElection && r.currentHeir() == r.id {
		r.resetRandomizedElectionTimeout()
	}

	r.logger.Infof("%x became pre-candidate at term %d", r.id, r.Term)
}

func (r *raft) becomeLeader() {
	// TODO(xiangli) remove the panic when the raft implementation is stable
	if r.state == StateFollower {
		panic("invalid transition [follower -> leader]")
	}
	r.step = stepLeader
	r.reset(r.Term)
	r.tick = r.tickHeartbeat
	r.lead = r.id
	r.state = StateLeader
	// Followers enter replicate mode when they've been successfully probed
	// (perhaps after having received a snapshot as a result). The leader is
	// trivially in this state. Note that r.reset() has initialized this
	// progress with the last index already.
	pr := r.trk.Progress[r.id]
	pr.BecomeReplicate()
	// The leader always has RecentActive == true; MsgCheckQuorum makes sure to
	// preserve this.
	pr.RecentActive = true

	// Conservatively set the pendingConfIndex to the last index in the
	// log. There may or may not be a pending config change, but it's
	// safe to delay any future proposals until we commit all our
	// pending log entries, and scanning the entire tail of the log
	// could be expensive.
	r.pendingConfIndex = r.raftLog.lastIndex()

	traceBecomeLeader(r)
	emptyEnt := &pb.Entry{Data: nil}
	if !r.appendEntry(emptyEnt) {
		// This won't happen because we just called reset() above.
		r.logger.Panic("empty entry was dropped")
	}
	// The payloadSize of an empty entry is 0 (see TestPayloadSizeOfEmptyEntry),
	// so the preceding log append does not count against the uncommitted log
	// quota of the new leader. In other words, after the call to appendEntry,
	// r.uncommittedSize is still 0.
	r.logger.Infof("%x became leader at term %d", r.id, r.Term)
}

func (r *raft) hup(t CampaignType) {
	if r.state == StateLeader {
		r.logger.Debugf("%x ignoring MsgHup because already leader", r.id)
		return
	}

	if !r.promotable() {
		r.logger.Warningf("%x is unpromotable and can not campaign", r.id)
		return
	}
	if r.hasUnappliedConfChanges() {
		r.logger.Warningf("%x cannot campaign at term %d since there are still pending configuration changes to apply", r.id, r.Term)
		return
	}

	r.logger.Infof("%x is starting a new election at term %d", r.id, r.Term)
	r.campaign(t)
}

// errBreak is a sentinel error used to break a callback-based loop.
var errBreak = errors.New("break")

func (r *raft) hasUnappliedConfChanges() bool {
	if r.raftLog.applied >= r.raftLog.committed { // in fact applied == committed
		return false
	}
	found := false
	// Scan all unapplied committed entries to find a config change. Paginate the
	// scan, to avoid a potentially unlimited memory spike.
	lo, hi := r.raftLog.applied+1, r.raftLog.committed+1
	// Reuse the maxApplyingEntsSize limit because it is used for similar purposes
	// (limiting the read of unapplied committed entries) when raft sends entries
	// via the Ready struct for application.
	// TODO(pavelkalinnikov): find a way to budget memory/bandwidth for this scan
	// outside the raft package.
	pageSize := r.raftLog.maxApplyingEntsSize
	if err := r.raftLog.scan(lo, hi, pageSize, func(ents []*pb.Entry) error {
		for i := range ents {
			if ents[i].GetType() == pb.EntryConfChange || ents[i].GetType() == pb.EntryConfChangeV2 {
				found = true
				return errBreak
			}
		}
		return nil
	}); err != nil && err != errBreak {
		r.logger.Panicf("error scanning unapplied entries [%d, %d): %v", lo, hi, err)
	}
	return found
}

// campaign transitions the raft instance to candidate state. This must only be
// called after verifying that this is a legitimate transition.
func (r *raft) campaign(t CampaignType) {
	if !r.promotable() {
		// This path should not be hit (callers are supposed to check), but
		// better safe than sorry.
		r.logger.Warningf("%x is unpromotable; campaign() should have been called", r.id)
	}
	var term uint64
	var voteMsg pb.MessageType
	if t == campaignPreElection {
		r.becomePreCandidate()
		voteMsg = pb.MsgPreVote
		// PreVote RPCs are sent for the next term before we've incremented r.Term.
		term = r.Term + 1
	} else {
		r.becomeCandidate()
		voteMsg = pb.MsgVote
		term = r.Term
	}
	var ids []uint64
	{
		idMap := r.trk.Voters.IDs()
		ids = make([]uint64, 0, len(idMap))
		for id := range idMap {
			ids = append(ids, id)
		}
		slices.Sort(ids)
	}
	for _, id := range ids {
		if id == r.id {
			// The candidate votes for itself and should account for this self
			// vote once the vote has been durably persisted (since it doesn't
			// send a MsgVote to itself). This response message will be added to
			// msgsAfterAppend and delivered back to this node after the vote
			// has been written to stable storage.
			r.send(&pb.Message{To: new(id), Term: new(term), Type: voteRespMsgType(voteMsg).Enum()})
			continue
		}
		// TODO(pav-kv): it should be ok to simply print %+v for the lastEntryID.
		last := r.raftLog.lastEntryID()
		r.logger.Infof("%x [logterm: %d, index: %d] sent %s request to %x at term %d",
			r.id, last.term, last.index, voteMsg, id, r.Term)

		var ctx []byte
		if t == campaignTransfer {
			ctx = []byte(t)
		}
		r.send(&pb.Message{To: new(id), Term: new(term), Type: voteMsg.Enum(), Index: new(last.index), LogTerm: new(last.term), Context: ctx})
	}
}

func (r *raft) poll(id uint64, t pb.MessageType, v bool) (granted int, rejected int, result quorum.VoteResult) {
	if v {
		r.logger.Infof("%x received %s from %x at term %d", r.id, t, id, r.Term)
	} else {
		r.logger.Infof("%x received %s rejection from %x at term %d", r.id, t, id, r.Term)
	}
	r.trk.RecordVote(id, v)
	return r.trk.TallyVotes()
}

// Step advances the state machine using the given message.
//
// Callers must treat m as immutable after passing it to Step. Mutating it
// concurrently can lead to unexpected behavior.
func (r *raft) Step(m *pb.Message) error {
	// m should never be nil
	if m == nil {
		return errors.New("nil message")
	}
	traceReceiveMessage(r, m)

	// Handle the message term, which may result in our stepping down to a follower.
	switch {
	case m.GetTerm() == 0:
		// local message
	case m.GetTerm() > r.Term:
		if m.GetType() == pb.MsgVote || m.GetType() == pb.MsgPreVote {
			force := bytes.Equal(m.GetContext(), []byte(campaignTransfer))
			inLease := r.checkQuorum && r.lead != None && r.electionElapsed < r.electionTimeout
			if inLease && r.heirLeaseExempt(m) {
				inLease = false
			}
			if !force && inLease {
				// If a server receives a RequestVote request within the minimum election timeout
				// of hearing from a current leader, it does not update its term or grant its vote
				last := r.raftLog.lastEntryID()
				// TODO(pav-kv): it should be ok to simply print the %+v of the lastEntryID.
				r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] ignored %s from %x [logterm: %d, index: %d] at term %d: lease is not expired (remaining ticks: %d)",
					r.id, last.term, last.index, r.Vote, m.GetType(), m.GetFrom(), m.GetLogTerm(), m.GetIndex(), r.Term, r.electionTimeout-r.electionElapsed)
				return nil
			}
		}
		switch {
		case m.GetType() == pb.MsgPreVote:
			// Never change our term in response to a PreVote
		case m.GetType() == pb.MsgPreVoteResp && !m.GetReject():
			// We send pre-vote requests with a term in our future. If the
			// pre-vote is granted, we will increment our term when we get a
			// quorum. If it is not, the term comes from the node that
			// rejected our vote so we should become a follower at the new
			// term.
		default:
			r.logger.Infof("%x [term: %d] received a %s message with higher term from %x [term: %d]",
				r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm())
			if m.GetType() == pb.MsgApp || m.GetType() == pb.MsgHeartbeat || m.GetType() == pb.MsgSnap {
				r.becomeFollower(m.GetTerm(), m.GetFrom())
			} else {
				r.becomeFollower(m.GetTerm(), None)
			}
		}

	case m.GetTerm() < r.Term:
		if (r.checkQuorum || r.preVote) && (m.GetType() == pb.MsgHeartbeat || m.GetType() == pb.MsgApp) {
			// We have received messages from a leader at a lower term. It is possible
			// that these messages were simply delayed in the network, but this could
			// also mean that this node has advanced its term number during a network
			// partition, and it is now unable to either win an election or to rejoin
			// the majority on the old term. If checkQuorum is false, this will be
			// handled by incrementing term numbers in response to MsgVote with a
			// higher term, but if checkQuorum is true we may not advance the term on
			// MsgVote and must generate other messages to advance the term. The net
			// result of these two features is to minimize the disruption caused by
			// nodes that have been removed from the cluster's configuration: a
			// removed node will send MsgVotes (or MsgPreVotes) which will be ignored,
			// but it will not receive MsgApp or MsgHeartbeat, so it will not create
			// disruptive term increases, by notifying leader of this node's activeness.
			// The above comments also true for Pre-Vote
			//
			// When follower gets isolated, it soon starts an election ending
			// up with a higher term than leader, although it won't receive enough
			// votes to win the election. When it regains connectivity, this response
			// with "pb.MsgAppResp" of higher term would force leader to step down.
			// However, this disruption is inevitable to free this stuck node with
			// fresh election. This can be prevented with Pre-Vote phase.
			r.send(&pb.Message{To: m.From, Type: pb.MsgAppResp.Enum()})
		} else if m.GetType() == pb.MsgPreVote {
			// Before Pre-Vote enable, there may have candidate with higher term,
			// but less log. After update to Pre-Vote, the cluster may deadlock if
			// we drop messages with a lower term.
			last := r.raftLog.lastEntryID()
			// TODO(pav-kv): it should be ok to simply print %+v of the lastEntryID.
			r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] rejected %s from %x [logterm: %d, index: %d] at term %d",
				r.id, last.term, last.index, r.Vote, m.GetType(), m.GetFrom(), m.GetLogTerm(), m.GetIndex(), r.Term)
			r.send(&pb.Message{To: m.From, Term: new(r.Term), Type: pb.MsgPreVoteResp.Enum(), Reject: new(true)})
		} else if m.GetType() == pb.MsgStorageAppendResp {
			if m.GetIndex() != 0 {
				// Don't consider the appended log entries to be stable because
				// they may have been overwritten in the unstable log during a
				// later term. See the comment in newStorageAppendResp for more
				// about this race.
				r.logger.Infof("%x [term: %d] ignored entry appends from a %s message with lower term [term: %d]",
					r.id, r.Term, m.GetType(), m.GetTerm())
			}
			if m.GetSnapshot() != nil {
				// Even if the snapshot applied under a different term, its
				// application is still valid. Snapshots carry committed
				// (term-independent) state.
				r.appliedSnap(m.GetSnapshot())
			}
		} else {
			// ignore other cases
			r.logger.Infof("%x [term: %d] ignored a %s message with lower term from %x [term: %d]",
				r.id, r.Term, m.GetType(), m.GetFrom(), m.GetTerm())
		}
		return nil
	}

	switch m.GetType() {
	case pb.MsgHup:
		if r.preVote {
			r.hup(campaignPreElection)
		} else {
			r.hup(campaignElection)
		}

	case pb.MsgStorageAppendResp:
		if m.GetIndex() != 0 {
			r.raftLog.stableTo(entryID{term: m.GetLogTerm(), index: m.GetIndex()})
		}
		if m.GetSnapshot() != nil {
			r.appliedSnap(m.GetSnapshot())
		}

	case pb.MsgStorageApplyResp:
		if len(m.GetEntries()) > 0 {
			index := m.GetEntries()[len(m.GetEntries())-1].GetIndex()
			r.appliedTo(index, entsSize(m.GetEntries()))
			r.reduceUncommittedSize(payloadsSize(m.GetEntries()))
		}

	case pb.MsgVote, pb.MsgPreVote:
		// We can vote if this is a repeat of a vote we've already cast...
		canVote := r.Vote == m.GetFrom() ||
			// ...we haven't voted and we don't think there's a leader yet in this term...
			(r.Vote == None && r.lead == None) ||
			// ...or this is a PreVote for a future term...
			(m.GetType() == pb.MsgPreVote && m.GetTerm() > r.Term)
		// ...and we believe the candidate is up to date.
		lastID := r.raftLog.lastEntryID()
		candLastID := entryID{term: m.GetLogTerm(), index: m.GetIndex()}
		upToDate := r.raftLog.isUpToDate(candLastID)
		relaxed := false
		if canVote && !upToDate {
			relaxed = r.isrHeirGrant(m, candLastID)
		}
		if canVote && (upToDate || relaxed) {
			// Note: it turns out that that learners must be allowed to cast votes.
			// This seems counter- intuitive but is necessary in the situation in which
			// a learner has been promoted (i.e. is now a voter) but has not learned
			// about this yet.
			// For example, consider a group in which id=1 is a learner and id=2 and
			// id=3 are voters. A configuration change promoting 1 can be committed on
			// the quorum `{2,3}` without the config change being appended to the
			// learner's log. If the leader (say 2) fails, there are de facto two
			// voters remaining. Only 3 can win an election (due to its log containing
			// all committed entries), but to do so it will need 1 to vote. But 1
			// considers itself a learner and will continue to do so until 3 has
			// stepped up as leader, replicates the conf change to 1, and 1 applies it.
			// Ultimately, by receiving a request to vote, the learner realizes that
			// the candidate believes it to be a voter, and that it should act
			// accordingly. The candidate's config may be stale, too; but in that case
			// it won't win the election, at least in the absence of the bug discussed
			// in:
			// https://github.com/etcd-io/etcd/issues/7625#issuecomment-488798263.
			if relaxed {
				r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] cast %s for %x [logterm: %d, index: %d] at term %d via heir-isr relaxed check",
					r.id, lastID.term, lastID.index, r.Vote, m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term)
			} else {
				r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] cast %s for %x [logterm: %d, index: %d] at term %d",
					r.id, lastID.term, lastID.index, r.Vote, m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term)
			}
			// When responding to Msg{Pre,}Vote messages we include the term
			// from the message, not the local term. To see why, consider the
			// case where a single node was previously partitioned away and
			// it's local term is now out of date. If we include the local term
			// (recall that for pre-votes we don't update the local term), the
			// (pre-)campaigning node on the other end will proceed to ignore
			// the message (it ignores all out of date messages).
			// The term in the original message and current local term are the
			// same in the case of regular votes, but different for pre-votes.
			r.send(&pb.Message{To: m.From, Term: m.Term, Type: voteRespMsgType(m.GetType()).Enum()})
			if m.GetType() == pb.MsgVote {
				// Only record real votes.
				r.electionElapsed = 0
				r.Vote = m.GetFrom()
			}
		} else {
			r.logger.Infof("%x [logterm: %d, index: %d, vote: %x] rejected %s from %x [logterm: %d, index: %d] at term %d",
				r.id, lastID.term, lastID.index, r.Vote, m.GetType(), m.GetFrom(), candLastID.term, candLastID.index, r.Term)
			r.send(&pb.Message{To: m.From, Term: new(r.Term), Type: voteRespMsgType(m.GetType()).Enum(), Reject: new(true)})
		}

	default:
		err := r.step(r, m)
		if err != nil {
			return err
		}
	}
	return nil
}

type stepFunc func(r *raft, m *pb.Message) error

func stepLeader(r *raft, m *pb.Message) error {
	// These message types do not require any progress for m.From.
	switch m.GetType() {
	case pb.MsgBeat:
		r.bcastHeartbeat()
		return nil
	case pb.MsgCheckQuorum:
		if !r.trk.QuorumActive() {
			r.logger.Warningf("%x stepped down to follower since quorum is not active", r.id)
			r.becomeFollower(r.Term, None)
		}
		// Mark everyone (but ourselves) as inactive in preparation for the next
		// CheckQuorum.
		r.trk.Visit(func(id uint64, pr *tracker.Progress) {
			if id != r.id {
				pr.RecentActive = false
			}
		})
		return nil
	case pb.MsgProp:
		if len(m.GetEntries()) == 0 {
			r.logger.Panicf("%x stepped empty MsgProp", r.id)
		}
		if r.trk.Progress[r.id] == nil {
			// If we are not currently a member of the range (i.e. this node
			// was removed from the configuration while serving as leader),
			// drop any new proposals.
			return ErrProposalDropped
		}
		if r.leadTransferee != None {
			r.logger.Debugf("%x [term %d] transfer leadership to %x is in progress; dropping proposal", r.id, r.Term, r.leadTransferee)
			return ErrProposalDropped
		}

		for i := range m.GetEntries() {
			e := m.GetEntries()[i]
			var cc pb.ConfChangeI
			if e.GetType() == pb.EntryConfChange {
				ccc := &pb.ConfChange{}
				if err := proto.Unmarshal(e.GetData(), ccc); err != nil {
					panic(err)
				}
				cc = ccc
			} else if e.GetType() == pb.EntryConfChangeV2 {
				ccc := &pb.ConfChangeV2{}
				if err := proto.Unmarshal(e.GetData(), ccc); err != nil {
					panic(err)
				}
				cc = ccc
			}
			if cc != nil {
				alreadyPending := r.pendingConfIndex > r.raftLog.applied
				alreadyJoint := len(r.trk.Config.Voters[1]) > 0
				wantsLeaveJoint := len(cc.AsV2().Changes) == 0

				var failedCheck string
				if alreadyPending {
					failedCheck = fmt.Sprintf("possible unapplied conf change at index %d (applied to %d)", r.pendingConfIndex, r.raftLog.applied)
				} else if alreadyJoint && !wantsLeaveJoint {
					failedCheck = "must transition out of joint config first"
				} else if !alreadyJoint && wantsLeaveJoint {
					failedCheck = "not in joint state; refusing empty conf change"
				}

				if failedCheck != "" && !r.disableConfChangeValidation {
					r.logger.Infof("%x ignoring conf change %s at config %s: %s", r.id, DescribeConfChange(cc), r.trk.Config, failedCheck)
					m.GetEntries()[i] = &pb.Entry{Type: pb.EntryNormal.Enum()}
				} else {
					r.pendingConfIndex = r.raftLog.lastIndex() + uint64(i) + 1
					traceChangeConfEvent(cc, r)
				}
			}
		}

		if !r.appendEntry(m.GetEntries()...) {
			return ErrProposalDropped
		}
		r.bcastAppend()
		return nil
	case pb.MsgReadIndex:
		// only one voting member (the leader) in the cluster
		if r.trk.IsSingleton() {
			if resp := r.responseToReadIndexReq(m, r.raftLog.committed); resp.GetTo() != None {
				r.send(resp)
			}
			return nil
		}

		// Postpone read only request when this leader has not committed
		// any log entry at its term.
		if !r.committedEntryInCurrentTerm() {
			r.pendingReadIndexMessages = append(r.pendingReadIndexMessages, m)
			return nil
		}

		sendMsgReadIndexResponse(r, m)

		return nil
	case pb.MsgForgetLeader:
		return nil // noop on leader
	}

	// All other message types require a progress for m.From (pr).
	pr := r.trk.Progress[m.GetFrom()]
	if pr == nil {
		r.logger.Debugf("%x no progress available for %x", r.id, m.GetFrom())
		return nil
	}
	switch m.GetType() {
	case pb.MsgAppResp:
		// NB: this code path is also hit from (*raft).advance, where the leader steps
		// an MsgAppResp to acknowledge the appended entries in the last Ready.

		pr.RecentActive = true
		pr.LastAckTick = r.leaderTicks
		if m.Stability != nil {
			pr.StabilityScore = uint8(m.GetStability())
			pr.ScoreReported = true
		}

		if m.GetReject() {
			// RejectHint is the suggested next base entry for appending (i.e.
			// we try to append entry RejectHint+1 next), and LogTerm is the
			// term that the follower has at index RejectHint. Older versions
			// of this library did not populate LogTerm for rejections and it
			// is zero for followers with an empty log.
			//
			// Under normal circumstances, the leader's log is longer than the
			// follower's and the follower's log is a prefix of the leader's
			// (i.e. there is no divergent uncommitted suffix of the log on the
			// follower). In that case, the first probe reveals where the
			// follower's log ends (RejectHint=follower's last index) and the
			// subsequent probe succeeds.
			//
			// However, when networks are partitioned or systems overloaded,
			// large divergent log tails can occur. The naive attempt, probing
			// entry by entry in decreasing order, will be the product of the
			// length of the diverging tails and the network round-trip latency,
			// which can easily result in hours of time spent probing and can
			// even cause outright outages. The probes are thus optimized as
			// described below.
			r.logger.Debugf("%x received MsgAppResp(rejected, hint: (index %d, term %d)) from %x for index %d",
				r.id, m.GetRejectHint(), m.GetLogTerm(), m.GetFrom(), m.GetIndex())
			nextProbeIdx := m.GetRejectHint()
			if m.GetLogTerm() > 0 {
				// If the follower has an uncommitted log tail, we would end up
				// probing one by one until we hit the common prefix.
				//
				// For example, if the leader has:
				//
				//   idx        1 2 3 4 5 6 7 8 9
				//              -----------------
				//   term (L)   1 3 3 3 5 5 5 5 5
				//   term (F)   1 1 1 1 2 2
				//
				// Then, after sending an append anchored at (idx=9,term=5) we
				// would receive a RejectHint of 6 and LogTerm of 2. Without the
				// code below, we would try an append at index 6, which would
				// fail again.
				//
				// However, looking only at what the leader knows about its own
				// log and the rejection hint, it is clear that a probe at index
				// 6, 5, 4, 3, and 2 must fail as well:
				//
				// For all of these indexes, the leader's log term is larger than
				// the rejection's log term. If a probe at one of these indexes
				// succeeded, its log term at that index would match the leader's,
				// i.e. 3 or 5 in this example. But the follower already told the
				// leader that it is still at term 2 at index 6, and since the
				// log term only ever goes up (within a log), this is a contradiction.
				//
				// At index 1, however, the leader can draw no such conclusion,
				// as its term 1 is not larger than the term 2 from the
				// follower's rejection. We thus probe at 1, which will succeed
				// in this example. In general, with this approach we probe at
				// most once per term found in the leader's log.
				//
				// There is a similar mechanism on the follower (implemented in
				// handleAppendEntries via a call to findConflictByTerm) that is
				// useful if the follower has a large divergent uncommitted log
				// tail[1], as in this example:
				//
				//   idx        1 2 3 4 5 6 7 8 9
				//              -----------------
				//   term (L)   1 3 3 3 3 3 3 3 7
				//   term (F)   1 3 3 4 4 5 5 5 6
				//
				// Naively, the leader would probe at idx=9, receive a rejection
				// revealing the log term of 6 at the follower. Since the leader's
				// term at the previous index is already smaller than 6, the leader-
				// side optimization discussed above is ineffective. The leader thus
				// probes at index 8 and, naively, receives a rejection for the same
				// index and log term 5. Again, the leader optimization does not improve
				// over linear probing as term 5 is above the leader's term 3 for that
				// and many preceding indexes; the leader would have to probe linearly
				// until it would finally hit index 3, where the probe would succeed.
				//
				// Instead, we apply a similar optimization on the follower. When the
				// follower receives the probe at index 8 (log term 3), it concludes
				// that all of the leader's log preceding that index has log terms of
				// 3 or below. The largest index in the follower's log with a log term
				// of 3 or below is index 3. The follower will thus return a rejection
				// for index=3, log term=3 instead. The leader's next probe will then
				// succeed at that index.
				//
				// [1]: more precisely, if the log terms in the large uncommitted
				// tail on the follower are larger than the leader's. At first,
				// it may seem unintuitive that a follower could even have such
				// a large tail, but it can happen:
				//
				// 1. Leader appends (but does not commit) entries 2 and 3, crashes.
				//   idx        1 2 3 4 5 6 7 8 9
				//              -----------------
				//   term (L)   1 2 2     [crashes]
				//   term (F)   1
				//   term (F)   1
				//
				// 2. a follower becomes leader and appends entries at term 3.
				//              -----------------
				//   term (x)   1 2 2     [down]
				//   term (F)   1 3 3 3 3
				//   term (F)   1
				//
				// 3. term 3 leader goes down, term 2 leader returns as term 4
				//    leader. It commits the log & entries at term 4.
				//
				//              -----------------
				//   term (L)   1 2 2 2
				//   term (x)   1 3 3 3 3 [down]
				//   term (F)   1
				//              -----------------
				//   term (L)   1 2 2 2 4 4 4
				//   term (F)   1 3 3 3 3 [gets probed]
				//   term (F)   1 2 2 2 4 4 4
				//
				// 4. the leader will now probe the returning follower at index
				//    7, the rejection points it at the end of the follower's log
				//    which is at a higher log term than the actually committed
				//    log.
				nextProbeIdx, _ = r.raftLog.findConflictByTerm(m.GetRejectHint(), m.GetLogTerm())
			}
			if pr.MaybeDecrTo(m.GetIndex(), nextProbeIdx) {
				r.logger.Debugf("%x decreased progress of %x to [%s]", r.id, m.GetFrom(), pr)
				if pr.State == tracker.StateReplicate {
					pr.BecomeProbe()
				}
				r.sendAppend(m.GetFrom())
			}
		} else {
			// We want to update our tracking if the response updates our
			// matched index or if the response can move a probing peer back
			// into StateReplicate (see heartbeat_rep_recovers_from_probing.txt
			// for an example of the latter case).
			// NB: the same does not make sense for StateSnapshot - if `m.Index`
			// equals pr.Match we know we don't m.Index+1 in our log, so moving
			// back to replicating state is not useful; besides pr.PendingSnapshot
			// would prevent it.
			// O7 heirraft-isr: record the heir announcement seq this
			// follower echoed, before any commit attempt below. Monotone: a
			// delayed response never lowers it.
			ackChanged := false
			if r.heirISR {
				if s := m.GetBeliefSeq(); !pr.HeirAcked || s > pr.HeirAckSeq {
					pr.HeirAcked = true
					pr.HeirAckSeq = max(pr.HeirAckSeq, s)
					ackChanged = true
				}
			}
			if pr.MaybeUpdate(m.GetIndex()) || (pr.Match == m.GetIndex() && pr.State == tracker.StateProbe) {
				switch {
				case pr.State == tracker.StateProbe:
					pr.BecomeReplicate()
				case pr.State == tracker.StateSnapshot && pr.Match+1 >= r.raftLog.firstIndex():
					// Note that we don't take into account PendingSnapshot to
					// enter this branch. No matter at which index a snapshot
					// was actually applied, as long as this allows catching up
					// the follower from the log, we will accept it. This gives
					// systems more flexibility in how they implement snapshots;
					// see the comments on PendingSnapshot.
					r.logger.Debugf("%x recovered from needing snapshot, resumed sending replication messages to %x [%s]", r.id, m.GetFrom(), pr)
					// Transition back to replicating state via probing state
					// (which takes the snapshot into account). If we didn't
					// move to replicating state, that would only happen with
					// the next round of appends (but there may not be a next
					// round for a while, exposing an inconsistent RaftStatus).
					pr.BecomeProbe()
					pr.BecomeReplicate()
				case pr.State == tracker.StateReplicate:
					pr.Inflights.FreeLE(m.GetIndex())
				}

				if r.maybeCommit() {
					// committed index has progressed for the term, so it is safe
					// to respond to pending read index requests
					releasePendingReadIndexMessages(r)
					r.bcastAppend()
				} else if r.id != m.GetFrom() && pr.CanBumpCommit(r.raftLog.committed) {
					// This node may be missing the latest commit index, so send it.
					// NB: this is not strictly necessary because the periodic heartbeat
					// messages deliver commit indices too. However, a message sent now
					// may arrive earlier than the next heartbeat fires.
					r.sendAppend(m.GetFrom())
				}
				// We've updated flow control information above, which may
				// allow us to send multiple (size-limited) in-flight messages
				// at once (such as when transitioning from probe to
				// replicate, or when freeTo() covers multiple messages). If
				// we have more entries to send, send as many messages as we
				// can (without sending empty messages for the commit index)
				if r.id != m.GetFrom() {
					for r.maybeSendAppend(m.GetFrom(), false /* sendIfEmpty */) {
					}
				}
				// Transfer leadership is in progress.
				if m.GetFrom() == r.leadTransferee && pr.Match == r.raftLog.lastIndex() {
					r.logger.Infof("%x sent MsgTimeoutNow to %x after received MsgAppResp", r.id, m.GetFrom())
					r.sendTimeoutNow(m.GetFrom())
				}
			} else if ackChanged && r.maybeCommit() {
				// O7 heirraft-isr: only the echoed announcement seq changed
				// (Match did not move), which can still complete a strict
				// quorum. Same follow-up as the commit branch above.
				releasePendingReadIndexMessages(r)
				r.bcastAppend()
			}
		}
	case pb.MsgHeartbeatResp:
		pr.RecentActive = true
		pr.LastAckTick = r.leaderTicks
		pr.MsgAppFlowPaused = false
		if m.Stability != nil {
			pr.StabilityScore = uint8(m.GetStability())
			pr.ScoreReported = true
		}

		// NB: if the follower is paused (full Inflights), this will still send an
		// empty append, allowing it to recover from situations in which all the
		// messages that filled up Inflights in the first place were dropped. Note
		// also that the outgoing heartbeat already communicated the commit index.
		//
		// If the follower is fully caught up but also in StateProbe (as can happen
		// if ReportUnreachable was called), we also want to send an append (it will
		// be empty) to allow the follower to transition back to StateReplicate once
		// it responds.
		//
		// Note that StateSnapshot typically satisfies pr.Match < lastIndex, but
		// `pr.Paused()` is always true for StateSnapshot, so sendAppend is a
		// no-op.
		if pr.Match < r.raftLog.lastIndex() || pr.State == tracker.StateProbe {
			r.sendAppend(m.GetFrom())
		} else if r.heirISR && (!pr.HeirAcked || pr.HeirAckSeq != r.heirSeq) {
			// O7 heirraft-isr: this follower has not echoed the current heir
			// announcement seq (the announcement or its echo may have been
			// lost); resend via an empty MsgApp, once per heartbeat round.
			r.sendAppend(m.GetFrom())
		}

		if r.readOnly.option != ReadOnlySafe || len(m.GetContext()) == 0 {
			return nil
		}

		r.readOnly.recvAck(m.GetFrom(), m.GetContext())
		rss := r.readOnly.maybeAdvance(r.trk.Voters)
		for _, rs := range rss {
			if resp := r.responseToReadIndexReq(rs.req, rs.index); resp.GetTo() != None {
				r.send(resp)
			}
		}
	case pb.MsgSnapStatus:
		if pr.State != tracker.StateSnapshot {
			return nil
		}
		if !m.GetReject() {
			pr.BecomeProbe()
			r.logger.Debugf("%x snapshot succeeded, resumed sending replication messages to %x [%s]", r.id, m.GetFrom(), pr)
		} else {
			// NB: the order here matters or we'll be probing erroneously from
			// the snapshot index, but the snapshot never applied.
			pr.PendingSnapshot = 0
			pr.BecomeProbe()
			r.logger.Debugf("%x snapshot failed, resumed sending replication messages to %x [%s]", r.id, m.GetFrom(), pr)
		}
		// If snapshot finish, wait for the MsgAppResp from the remote node before sending
		// out the next MsgApp.
		// If snapshot failure, wait for a heartbeat interval before next try
		pr.MsgAppFlowPaused = true
	case pb.MsgUnreachable:
		// During optimistic replication, if the remote becomes unreachable,
		// there is huge probability that a MsgApp is lost.
		if pr.State == tracker.StateReplicate {
			pr.BecomeProbe()
		}
		r.logger.Debugf("%x failed to send message to %x because it is unreachable [%s]", r.id, m.GetFrom(), pr)
	case pb.MsgTransferLeader:
		if pr.IsLearner {
			r.logger.Debugf("%x is learner. Ignored transferring leadership", r.id)
			return nil
		}
		leadTransferee := m.GetFrom()
		lastLeadTransferee := r.leadTransferee
		if lastLeadTransferee != None {
			if lastLeadTransferee == leadTransferee {
				r.logger.Infof("%x [term %d] transfer leadership to %x is in progress, ignores request to same node %x",
					r.id, r.Term, leadTransferee, leadTransferee)
				return nil
			}
			r.abortLeaderTransfer()
			r.logger.Infof("%x [term %d] abort previous transferring leadership to %x", r.id, r.Term, lastLeadTransferee)
		}
		if leadTransferee == r.id {
			r.logger.Debugf("%x is already leader. Ignored transferring leadership to self", r.id)
			return nil
		}
		// Transfer leadership to third party.
		r.logger.Infof("%x [term %d] starts to transfer leadership to %x", r.id, r.Term, leadTransferee)
		// Transfer leadership should be finished in one electionTimeout, so reset r.electionElapsed.
		r.electionElapsed = 0
		r.leadTransferee = leadTransferee
		if pr.Match == r.raftLog.lastIndex() {
			r.sendTimeoutNow(leadTransferee)
			r.logger.Infof("%x sends MsgTimeoutNow to %x immediately as %x already has up-to-date log", r.id, leadTransferee, leadTransferee)
		} else {
			r.sendAppend(leadTransferee)
		}
	}
	return nil
}

// stepCandidate is shared by StateCandidate and StatePreCandidate; the difference is
// whether they respond to MsgVoteResp or MsgPreVoteResp.
func stepCandidate(r *raft, m *pb.Message) error {
	// Only handle vote responses corresponding to our candidacy (while in
	// StateCandidate, we may get stale MsgPreVoteResp messages in this term from
	// our pre-candidate state).
	var myVoteRespType pb.MessageType
	if r.state == StatePreCandidate {
		myVoteRespType = pb.MsgPreVoteResp
	} else {
		myVoteRespType = pb.MsgVoteResp
	}
	switch m.GetType() {
	case pb.MsgProp:
		r.logger.Infof("%x no leader at term %d; dropping proposal", r.id, r.Term)
		return ErrProposalDropped
	case pb.MsgApp:
		r.becomeFollower(m.GetTerm(), m.GetFrom()) // always m.Term == r.Term
		r.handleAppendEntries(m)
		r.redrawAfterHeirAnnouncement()
	case pb.MsgHeartbeat:
		r.becomeFollower(m.GetTerm(), m.GetFrom()) // always m.Term == r.Term
		r.handleHeartbeat(m)
		r.redrawAfterHeirAnnouncement()
	case pb.MsgSnap:
		r.becomeFollower(m.GetTerm(), m.GetFrom()) // always m.Term == r.Term
		r.handleSnapshot(m)
	case myVoteRespType:
		gr, rj, res := r.poll(m.GetFrom(), m.GetType(), !m.GetReject())
		r.logger.Infof("%x has received %d %s votes and %d vote rejections", r.id, gr, m.GetType(), rj)
		switch res {
		case quorum.VoteWon:
			if r.state == StatePreCandidate {
				r.campaign(campaignElection)
			} else {
				r.becomeLeader()
				r.bcastAppend()
			}
		case quorum.VoteLost:
			// pb.MsgPreVoteResp contains future term of pre-candidate
			// m.Term > r.Term; reuse r.Term
			r.becomeFollower(r.Term, None)
		}
	case pb.MsgTimeoutNow:
		r.logger.Debugf("%x [term %d state %v] ignored MsgTimeoutNow from %x", r.id, r.Term, r.state, m.GetFrom())
	}
	return nil
}

func stepFollower(r *raft, m *pb.Message) error {
	switch m.GetType() {
	case pb.MsgProp:
		if r.lead == None {
			r.logger.Infof("%x no leader at term %d; dropping proposal", r.id, r.Term)
			return ErrProposalDropped
		} else if r.disableProposalForwarding {
			r.logger.Infof("%x not forwarding to leader %x at term %d; dropping proposal", r.id, r.lead, r.Term)
			return ErrProposalDropped
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgApp:
		r.electionElapsed = 0
		r.lead = m.GetFrom()
		r.handleAppendEntries(m) // also updates knownHeir via recordHeir
		// A stable follower's randomizedElectionTimeout is otherwise never
		// recomputed after the initial becomeFollower call (vanilla Raft:
		// electionElapsed is simply reset against the same fixed target
		// every heartbeat). HeirRaft needs the bias to react to the
		// follower's current heir belief, which can only have just changed
		// via the recordHeir call above -- so recompute it here, but only
		// when HeirElection is on, to keep vanilla/disabled behaviour
		// byte-identical (DESIGN.md §2.5, CLAUDE.md constraint 4).
		if r.heirElection {
			// A live leader: the heir window starts over.
			r.heirSilence = 0
			r.resetRandomizedElectionTimeout()
		}
	case pb.MsgHeartbeat:
		r.electionElapsed = 0
		r.lead = m.GetFrom()
		r.handleHeartbeat(m) // also updates knownHeir via recordHeir
		if r.heirElection {
			r.heirSilence = 0
			r.resetRandomizedElectionTimeout()
		}
	case pb.MsgSnap:
		r.electionElapsed = 0
		r.lead = m.GetFrom()
		r.heirSilence = 0
		r.handleSnapshot(m)
	case pb.MsgTransferLeader:
		if r.lead == None {
			r.logger.Infof("%x no leader at term %d; dropping leader transfer msg", r.id, r.Term)
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgForgetLeader:
		if r.readOnly.option == ReadOnlyLeaseBased {
			r.logger.Error("ignoring MsgForgetLeader due to ReadOnlyLeaseBased")
			return nil
		}
		if r.lead != None {
			r.logger.Infof("%x forgetting leader %x at term %d", r.id, r.lead, r.Term)
			r.lead = None
		}
	case pb.MsgTimeoutNow:
		r.logger.Infof("%x [term %d] received MsgTimeoutNow from %x and starts an election to get leadership.", r.id, r.Term, m.GetFrom())
		// Leadership transfers never use pre-vote even if r.preVote is true; we
		// know we are not recovering from a partition so there is no need for the
		// extra round trip.
		r.hup(campaignTransfer)
	case pb.MsgReadIndex:
		if r.lead == None {
			r.logger.Infof("%x no leader at term %d; dropping index reading msg", r.id, r.Term)
			return nil
		}
		m.To = new(r.lead)
		r.send(m)
	case pb.MsgReadIndexResp:
		if len(m.GetEntries()) != 1 {
			r.logger.Errorf("%x invalid format of MsgReadIndexResp from %x, entries count: %d", r.id, m.GetFrom(), len(m.GetEntries()))
			return nil
		}
		r.readStates = append(r.readStates, ReadState{Index: m.GetIndex(), RequestCtx: m.GetEntries()[0].GetData()})
	}
	return nil
}

// logSliceFromMsgApp extracts the appended logSlice from a MsgApp message.
func logSliceFromMsgApp(m *pb.Message) logSlice {
	// TODO(pav-kv): consider also validating the logSlice here.
	return logSlice{
		term:    m.GetTerm(),
		prev:    entryID{term: m.GetLogTerm(), index: m.GetIndex()},
		entries: m.GetEntries(),
	}
}

// stabilityStamp returns the current stability score to attach to an
// outgoing MsgAppResp/MsgHeartbeatResp, or nil if no StabilityScorer is
// configured. nil (rather than a zero score) keeps the message wire-identical
// to stock when HeirRaft is off (T4.2's disabled-mode guarantee).
func (r *raft) stabilityStamp() *uint32 {
	if r.stabilityScorer == nil {
		return nil
	}
	return new(uint32(r.stabilityScorer.Score()))
}

// heirStamp returns the leader's currently designated heir to attach to an
// outgoing MsgHeartbeat/MsgApp. Once this leader has announced a heir in
// the current term, it is always set -- an explicit 0 after the heir is
// dropped -- so followers drop a heir the leader dropped (DESIGN_UPDATE.md
// D4). Before any heir this term, and always with HeirElection off, it is
// nil, keeping messages identical to stock (DESIGN.md §2.4; upstream
// conformance tests compare exact messages).
func (r *raft) heirStamp() *uint64 {
	if !r.heirElection || (r.heir == None && !r.heirAnnounced) {
		return nil
	}
	return new(r.heir)
}

// heirSeqStamp returns the leader's heir announcement sequence for an
// outgoing MsgHeartbeat/MsgApp (O7), or nil with HeirISR off or before the
// first announcement change of this term, keeping messages stock-identical.
func (r *raft) heirSeqStamp() *uint64 {
	if !r.heirISR || r.heirSeq == 0 {
		return nil
	}
	return new(r.heirSeq)
}

// beliefSeqStamp returns the follower's current-term heir belief seq to echo
// on a MsgAppResp (O7), or nil with HeirISR off, no belief for the current
// term, or seq 0.
func (r *raft) beliefSeqStamp() *uint64 {
	if !r.heirISR || r.isrBelief.term != r.Term || r.isrBelief.seq == 0 {
		return nil
	}
	return new(r.isrBelief.seq)
}

// selectHeir runs the leader-side heir-selection algorithm once per
// heartbeat interval (DESIGN.md §2.3, revised by DESIGN_UPDATE.md D5/D6):
//
//  1. Sample every voter follower: in sync this interval iff it acked
//     within electionTimeout, has reported a score this term, holds every
//     committed entry (Match >= committed), and trails the freshest live
//     follower by at most freshnessSlack entries. Freshness is a gate, not
//     a weight: a stale heir cannot win a Raft election.
//  2. The current heir is kept until it has been out of sync continuously
//     for heirSyncGrace ticks, so one slow ack never causes churn.
//  3. A follower can become heir once in sync in heirEntryNeeded of its
//     last heirEntryWindow samples. Among those: highest score, then lowest
//     ID. A kept heir is replaced by a challenger only past the score
//     hysteresis margin and minimum tenure.
//  4. Nobody eligible: no heir, so every node runs stock timers (D3).
//
// A no-op when HeirElection is off.
func (r *raft) selectHeir() {
	if !r.heirElection {
		return
	}
	voters := r.trk.Config.Voters.IDs()
	ackWindow := uint64(r.electionTimeout)
	acked := func(pr *tracker.Progress) bool {
		return r.leaderTicks-pr.LastAckTick <= ackWindow
	}

	// Freshest live follower (a follower silent for over ET does not set
	// the bar: its Match says nothing about the log others must beat).
	var maxMatch uint64
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if _, ok := voters[id]; ok && id != r.id && acked(pr) && pr.Match > maxMatch {
			maxMatch = pr.Match
		}
	})
	committed := r.raftLog.committed

	var bestID uint64
	var bestScore uint8
	found := false
	var candidates []heirCandidate // eligible followers, for HeirRTTRank
	r.trk.Visit(func(id uint64, pr *tracker.Progress) {
		if _, ok := voters[id]; !ok || id == r.id {
			return
		}
		inSync := acked(pr) && pr.ScoreReported &&
			pr.Match >= committed && pr.Match+r.freshnessSlack >= maxMatch
		pr.HeirSyncHistory = (pr.HeirSyncHistory << 1) & (1<<heirEntryWindow - 1)
		if inSync {
			pr.HeirSyncHistory |= 1
			pr.HeirOutOfSyncTicks = 0
		} else {
			pr.HeirOutOfSyncTicks += r.heartbeatTimeout
		}
		if bits.OnesCount8(pr.HeirSyncHistory) < heirEntryNeeded {
			return
		}
		if r.heirRTTRank {
			candidates = append(candidates, heirCandidate{id: id, score: pr.StabilityScore})
		}
		// Visit iterates in ascending ID order, so strict > keeps the
		// lowest ID on a score tie.
		if !found || pr.StabilityScore > bestScore {
			bestID, bestScore, found = id, pr.StabilityScore, true
		}
	})

	curPr := r.trk.Progress[r.heir]
	_, curVoter := voters[r.heir]
	keep := r.heir != None && curPr != nil && curVoter && curPr.HeirOutOfSyncTicks < r.heirSyncGrace
	if r.heirRTTRank {
		r.selectHeirByRTT(candidates, bestScore, keep)
		return
	}
	if !keep {
		// R5: with HeirISR on, a candidate that fails isrCanSetHeir is not
		// set (changeHeir would drop it anyway; this keeps the normal path
		// off the warning).
		if found && r.isrCanSetHeir(bestID) {
			r.changeHeir(bestID)
		} else {
			r.changeHeir(None)
		}
		return
	}
	if !found || bestID == r.heir {
		return
	}
	// A challenger outscores the kept heir. As in v1, tenure only
	// accumulates in rounds where a challenger exists.
	if int(bestScore) >= int(curPr.StabilityScore)+int(r.hysteresisMargin) && r.heirTenure >= r.minHeirTenure &&
		r.isrCanSetHeir(bestID) {
		r.changeHeir(bestID)
		return
	}
	r.heirTenure++
}

// redrawAfterHeirAnnouncement recomputes the election timeout after a
// (pre-)candidate falls back to follower on hearing the leader:
// becomeFollower's reset() drew with the heir belief cleared, and
// handleAppendEntries/handleHeartbeat then restored it from the message.
// Without this a heir that campaigned during a brief leader pause (more
// common with D1's short heir timeout) would run a stock timer until the
// next heartbeat. No-op when HeirElection is off (byte-identical to stock).
func (r *raft) redrawAfterHeirAnnouncement() {
	if r.heirElection {
		r.resetRandomizedElectionTimeout()
	}
}

// heirLeaseExempt reports whether a (Pre)Vote may skip the CheckQuorum lease
// (DESIGN_UPDATE.md D2): it comes from the heir the leader announced to this
// voter, and this voter has itself not heard from the leader for
// heirLeaseThreshold ticks. A heir whose link to the leader alone is bad is still
// ignored by voters that hear the leader, so it cannot depose a healthy
// leader; the early vote needs a majority that saw the silence. Only the
// anti-disruption lease is shortened: canVote (one vote per term) and the
// log up-to-date check below are untouched.
func (r *raft) heirLeaseExempt(m *pb.Message) bool {
	return r.heirLease && r.currentHeir() != None && m.GetFrom() == r.currentHeir() &&
		r.electionElapsed >= r.heirLeaseThreshold()
}

// heirLeaseThreshold is how many ticks of its own leader silence a voter
// needs before exempting the heir: heirTimeout-1, never below 2. The heir
// fires after heirTimeout ticks of ITS OWN silence, and a voter whose tick
// phase lags can still be one tick short; without the allowance 4/10 heir
// PreVotes in the 2026-09-28 smoke test were refused and cost a ~300 ms
// retry. The floor keeps "the voter itself missed at least two heartbeats".
func (r *raft) heirLeaseThreshold() int {
	if t := r.heirTimeout - 1; t > 2 {
		return t
	}
	return 2
}

// heirDraw returns the heir's next randomized election timeout, counted
// from now (electionElapsed is 0 at every draw site). DESIGN_UPDATE.md D1:
//
//   - Inside the heir window: heirTimeout + rand[0, jitter] ticks, jitter at
//     least one tick unless capped by electionTimeout-1-heirTimeout (0 when
//     heirTimeout = electionTimeout-1) -- as long as firing then
//     still falls inside the window (heirSilence + draw < electionTimeout).
//   - Otherwise the heir is an ordinary node: it fires at the total silence
//     T a stock draw from [electionTimeout, 2*electionTimeout) gives, i.e.
//     T - heirSilence ticks from now (at least 1). Its worst case therefore
//     equals stock's instead of adding a full ET on top of the heir window.
func (r *raft) heirDraw() int {
	jitter := int(r.heirJitter * float64(r.electionTimeout))
	if jitter < 1 {
		jitter = 1
	}
	if maxJitter := r.electionTimeout - 1 - r.heirTimeout; jitter > maxJitter {
		jitter = maxJitter
	}
	if d := r.heirTimeout + globalRand.Intn(jitter+1); r.heirSilence+d < r.electionTimeout {
		return d
	}
	t := r.electionTimeout + globalRand.Intn(r.electionTimeout)
	if d := t - r.heirSilence; d > 1 {
		return d
	}
	return 1
}

// resolveFreshnessSlack maps a validated Config.FreshnessSlack to entries.
func resolveFreshnessSlack(v int) uint64 {
	if v == FreshnessSlackStrict {
		return 0
	}
	return uint64(v)
}

// changeHeir sets the leader's designated heir, resetting tenure and
// counting churn for every actual change other than the very first pick
// (DESIGN.md §2.3: churn is a first-class metric of the mechanism's own
// instability, so going from "no heir" to a first heir doesn't count, but
// losing or replacing one does).
//
// With HeirISR on (rule R5), a heir that fails isrCanSetHeir is never set:
// the call behaves as changeHeir(None) instead, whoever the caller is.
func (r *raft) changeHeir(id uint64) {
	if r.heirISR && id != None && !r.isrCanSetHeir(id) {
		var match uint64
		if pr := r.trk.Progress[id]; pr != nil {
			match = pr.Match
		}
		r.logger.Warningf("%x heir-isr: refusing heir %x (match %d, committed %d, own-term commit %v); dropping heir instead",
			r.id, id, match, r.raftLog.committed, r.isrCommitIsOwnTerm())
		id = None
	}
	if r.heir == id {
		return
	}
	if r.heir != None {
		r.heirChurn++
		r.logger.Infof("%x heir changed from %x to %x", r.id, r.heir, id)
	} else {
		r.logger.Infof("%x heir set to %x", r.id, id)
	}
	r.heir = id
	if r.heirISR {
		r.heirSeq++
	}
	r.heirBlockIdx, r.heirBlockTicks = 0, 0
	r.heirTenure = 0
	if id != None {
		r.heirAnnounced = true
	}
	if r.heirISR && r.state == StateLeader {
		// Announce now (empty MsgApp to caught-up followers) so they echo
		// the new seq without waiting for a proposal; the strict commit
		// rule would otherwise stall an idle leader.
		r.bcastAppend()
	}
}

// maybeGracefulHandover triggers a proactive leadership transfer to the
// heir once this leader's own stability score has stayed below
// HandoverThreshold for DegradeWindow consecutive heartbeat intervals, an
// eligible heir exists with a comfortable score margin, no transfer is
// already in flight, and the cooldown from any previous voluntary handover
// has elapsed (DESIGN.md §2.6). It reuses the existing MsgTransferLeader
// step path verbatim via r.Step -- the same path the public
// TransferLeadership API drives -- rather than duplicating any of that
// logic (existing abort-on-timeout handling in tickHeartbeat therefore
// applies unchanged if this handover doesn't complete in time).
//
// The "threshold + margin" eligibility bar reuses HysteresisMargin (DESIGN.md
// §5): there's no separate handover-specific margin tunable, and the
// intent is the same one HysteresisMargin already serves for heir
// selection -- don't act on a candidate that only barely clears the bar.
func (r *raft) maybeGracefulHandover() {
	if !r.gracefulHandover {
		return
	}
	if r.handoverCooldownRemaining > 0 {
		r.handoverCooldownRemaining--
	}

	// Degraded: weighted score below threshold, or any single signal
	// critical (DESIGN_UPDATE.md D7).
	critical := false
	if cr, ok := r.stabilityScorer.(stability.CriticalReporter); ok {
		critical = cr.Critical()
	}
	if r.stabilityScorer.Score() >= r.handoverThreshold && !critical {
		r.degradeTicks = 0
		return
	}
	r.degradeTicks++
	if r.degradeTicks < r.degradeWindow {
		return
	}
	if r.handoverCooldownRemaining > 0 || r.leadTransferee != None {
		return
	}

	// Hand over only to a heir that was in sync in the latest sample
	// (DESIGN_UPDATE.md D5/D6), not merely one still inside its grace period.
	heirPr := r.trk.Progress[r.heir]
	if r.heir == None || heirPr == nil || heirPr.HeirSyncHistory&1 == 0 ||
		int(heirPr.StabilityScore) < int(r.handoverThreshold)+int(r.hysteresisMargin) {
		return
	}

	r.handoverCooldownRemaining = r.handoverCooldown * r.electionTimeout
	r.gracefulHandoverCount++
	if err := r.Step(&pb.Message{From: new(r.heir), Type: pb.MsgTransferLeader.Enum()}); err != nil {
		r.logger.Warningf("%x graceful handover to %x failed: %v", r.id, r.heir, err)
	}
}

// recordHeir updates follower-side soft state from an incoming
// MsgHeartbeat/MsgApp's Heir field (DESIGN.md §2.4). A nil field (HeirElection
// off, or an old-version leader) leaves existing state untouched; an
// explicit 0 clears it.
func (r *raft) recordHeir(m *pb.Message) {
	if m.Heir == nil {
		return
	}
	r.knownHeir = m.GetHeir()
}

// adoptHeirBelief records the leader's heir announcement from an incoming
// MsgApp/MsgHeartbeat (O7) if it is newer than the current belief: a newer
// term, or the same term with a higher sequence. Messages of other terms are
// ignored. It runs before any log check, so a rejected MsgApp still adopts.
func (r *raft) adoptHeirBelief(m *pb.Message) {
	if !r.heirISR || m.GetTerm() != r.Term {
		return
	}
	b := r.isrBelief
	if b.term < m.GetTerm() || (b.term == m.GetTerm() && m.GetHeirSeq() > b.seq) {
		r.isrBelief = heirBelief{term: m.GetTerm(), seq: m.GetHeirSeq(), heir: m.GetHeir()}
	}
}

// currentHeir returns the follower's belief about the heir for this term,
// or None if none is known (DESIGN_UPDATE.md D4: no tick-based expiry).
func (r *raft) currentHeir() uint64 {
	return r.knownHeir
}

func (r *raft) handleAppendEntries(m *pb.Message) {
	r.adoptHeirBelief(m)
	r.recordHeir(m)

	// TODO(pav-kv): construct logSlice up the stack next to receiving the
	// message, and validate it before taking any action (e.g. bumping term).
	a := logSliceFromMsgApp(m)

	if a.prev.index < r.raftLog.committed {
		r.send(&pb.Message{To: m.From, Type: pb.MsgAppResp.Enum(), Index: new(r.raftLog.committed), Stability: r.stabilityStamp(), BeliefSeq: r.beliefSeqStamp()})
		return
	}
	if mlastIndex, ok := r.raftLog.maybeAppend(a, m.GetCommit()); ok {
		r.send(&pb.Message{To: m.From, Type: pb.MsgAppResp.Enum(), Index: new(mlastIndex), Stability: r.stabilityStamp(), BeliefSeq: r.beliefSeqStamp()})
		return
	}
	r.logger.Debugf("%x [logterm: %d, index: %d] rejected MsgApp [logterm: %d, index: %d] from %x",
		r.id, r.raftLog.zeroTermOnOutOfBounds(r.raftLog.term(m.GetIndex())), m.GetIndex(), m.GetLogTerm(), m.GetIndex(), m.GetFrom())

	// Our log does not match the leader's at index m.Index. Return a hint to the
	// leader - a guess on the maximal (index, term) at which the logs match. Do
	// this by searching through the follower's log for the maximum (index, term)
	// pair with a term <= the MsgApp's LogTerm and an index <= the MsgApp's
	// Index. This can help skip all indexes in the follower's uncommitted tail
	// with terms greater than the MsgApp's LogTerm.
	//
	// See the other caller for findConflictByTerm (in stepLeader) for a much more
	// detailed explanation of this mechanism.

	// NB: m.Index >= raftLog.committed by now (see the early return above), and
	// raftLog.lastIndex() >= raftLog.committed by invariant, so min of the two is
	// also >= raftLog.committed. Hence, the findConflictByTerm argument is within
	// the valid interval, which then will return a valid (index, term) pair with
	// a non-zero term (unless the log is empty). However, it is safe to send a zero
	// LogTerm in this response in any case, so we don't verify it here.
	hintIndex := min(m.GetIndex(), r.raftLog.lastIndex())
	hintIndex, hintTerm := r.raftLog.findConflictByTerm(hintIndex, m.GetLogTerm())
	r.send(&pb.Message{
		To:         m.From,
		Type:       pb.MsgAppResp.Enum(),
		Index:      new(m.GetIndex()),
		Reject:     new(true),
		RejectHint: new(hintIndex),
		LogTerm:    new(hintTerm),
		Stability:  r.stabilityStamp(),
		BeliefSeq:  r.beliefSeqStamp(),
	})
}

func (r *raft) handleHeartbeat(m *pb.Message) {
	r.adoptHeirBelief(m)
	r.recordHeir(m)
	r.raftLog.commitTo(m.GetCommit())
	r.send(&pb.Message{To: m.From, Type: pb.MsgHeartbeatResp.Enum(), Context: m.GetContext(), Stability: r.stabilityStamp()})
}

func (r *raft) handleSnapshot(m *pb.Message) {
	// MsgSnap messages should always carry a non-nil Snapshot, but err on the
	// side of safety and treat a nil Snapshot as a zero-valued Snapshot.
	s := m.GetSnapshot()
	s = pb.EnsureSnapshot(s)
	sindex, sterm := s.GetMetadata().GetIndex(), s.GetMetadata().GetTerm()
	if r.restore(s) {
		r.logger.Infof("%x [commit: %d] restored snapshot [index: %d, term: %d]",
			r.id, r.raftLog.committed, sindex, sterm)
		r.send(&pb.Message{To: m.From, Type: pb.MsgAppResp.Enum(), Index: new(r.raftLog.lastIndex()), BeliefSeq: r.beliefSeqStamp()})
	} else {
		r.logger.Infof("%x [commit: %d] ignored snapshot [index: %d, term: %d]",
			r.id, r.raftLog.committed, sindex, sterm)
		r.send(&pb.Message{To: m.From, Type: pb.MsgAppResp.Enum(), Index: new(r.raftLog.committed), BeliefSeq: r.beliefSeqStamp()})
	}
}

// restore recovers the state machine from a snapshot. It restores the log and the
// configuration of state machine. If this method returns false, the snapshot was
// ignored, either because it was obsolete or because of an error.
func (r *raft) restore(s *pb.Snapshot) bool {
	if s.GetMetadata().GetIndex() <= r.raftLog.committed {
		return false
	}
	if r.state != StateFollower {
		// This is defense-in-depth: if the leader somehow ended up applying a
		// snapshot, it could move into a new term without moving into a
		// follower state. This should never fire, but if it did, we'd have
		// prevented damage by returning early, so log only a loud warning.
		//
		// At the time of writing, the instance is guaranteed to be in follower
		// state when this method is called.
		r.logger.Warningf("%x attempted to restore snapshot as leader; should never happen", r.id)
		r.becomeFollower(r.Term+1, None)
		return false
	}

	// More defense-in-depth: throw away snapshot if recipient is not in the
	// config. This shouldn't ever happen (at the time of writing) but lots of
	// code here and there assumes that r.id is in the progress tracker.
	found := false
	cs := s.GetMetadata().GetConfState()
	cs = pb.EnsureConfState(cs)

	for _, set := range [][]uint64{
		cs.Voters,
		cs.Learners,
		cs.VotersOutgoing,
		// `LearnersNext` doesn't need to be checked. According to the rules, if a peer in
		// `LearnersNext`, it has to be in `VotersOutgoing`.
	} {
		for _, id := range set {
			if id == r.id {
				found = true
				break
			}
		}
		if found {
			break
		}
	}
	if !found {
		r.logger.Warningf(
			"%x attempted to restore snapshot but it is not in the ConfState %v; should never happen",
			r.id, cs,
		)
		return false
	}

	// Now go ahead and actually restore.

	id := entryID{term: s.GetMetadata().GetTerm(), index: s.GetMetadata().GetIndex()}
	if r.raftLog.matchTerm(id) {
		// TODO(pav-kv): can print %+v of the id, but it will change the format.
		last := r.raftLog.lastEntryID()
		r.logger.Infof("%x [commit: %d, lastindex: %d, lastterm: %d] fast-forwarded commit to snapshot [index: %d, term: %d]",
			r.id, r.raftLog.committed, last.index, last.term, id.index, id.term)
		r.raftLog.commitTo(s.GetMetadata().GetIndex())
		return false
	}

	r.raftLog.restore(s)

	// Reset the configuration and add the (potentially updated) peers in anew.
	r.trk = tracker.MakeProgressTracker(r.trk.MaxInflight, r.trk.MaxInflightBytes)
	cfg, trk, err := confchange.Restore(confchange.Changer{
		Tracker:   r.trk,
		LastIndex: r.raftLog.lastIndex(),
	}, cs)

	if err != nil {
		// This should never happen. Either there's a bug in our config change
		// handling or the client corrupted the conf change.
		panic(fmt.Sprintf("unable to restore config %+v: %s", cs, err))
	}

	assertConfStatesEquivalent(r.logger, cs, r.switchToConfig(cfg, trk))

	last := r.raftLog.lastEntryID()
	r.logger.Infof("%x [commit: %d, lastindex: %d, lastterm: %d] restored snapshot [index: %d, term: %d]",
		r.id, r.raftLog.committed, last.index, last.term, id.index, id.term)
	return true
}

// promotable indicates whether state machine can be promoted to leader,
// which is true when its own id is in progress list.
func (r *raft) promotable() bool {
	pr := r.trk.Progress[r.id]
	return pr != nil && !pr.IsLearner && !r.raftLog.hasNextOrInProgressSnapshot()
}

func (r *raft) applyConfChange(cc *pb.ConfChangeV2) *pb.ConfState {
	cfg, trk, err := func() (tracker.Config, tracker.ProgressMap, error) {
		changer := confchange.Changer{
			Tracker:   r.trk,
			LastIndex: r.raftLog.lastIndex(),
		}
		if cc.LeaveJoint() {
			return changer.LeaveJoint()
		} else if autoLeave, ok := cc.EnterJoint(); ok {
			return changer.EnterJoint(autoLeave, cc.Changes...)
		}
		return changer.Simple(cc.Changes...)
	}()

	if err != nil {
		// TODO(tbg): return the error to the caller.
		panic(err)
	}

	return r.switchToConfig(cfg, trk)
}

// switchToConfig reconfigures this node to use the provided configuration. It
// updates the in-memory state and, when necessary, carries out additional
// actions such as reacting to the removal of nodes or changed quorum
// requirements.
//
// The inputs usually result from restoring a ConfState or applying a ConfChange.
func (r *raft) switchToConfig(cfg tracker.Config, trk tracker.ProgressMap) *pb.ConfState {
	traceConfChangeEvent(cfg, r)

	r.trk.Config = cfg
	r.trk.Progress = trk

	r.logger.Infof("%x switched to configuration %s", r.id, r.trk.Config)
	cs := r.trk.ConfState()
	pr, ok := r.trk.Progress[r.id]

	// Update whether the node itself is a learner, resetting to false when the
	// node is removed.
	r.isLearner = ok && pr.IsLearner

	if (!ok || r.isLearner) && r.state == StateLeader {
		// This node is leader and was removed or demoted, step down if requested.
		//
		// We prevent demotions at the time writing but hypothetically we handle
		// them the same way as removing the leader.
		//
		// TODO(tbg): ask follower with largest Match to TimeoutNow (to avoid
		// interruption). This might still drop some proposals but it's better than
		// nothing.
		if r.stepDownOnRemoval {
			r.becomeFollower(r.Term, None)
		}
		return cs
	}

	// The remaining steps only make sense if this node is the leader and there
	// are other nodes.
	if r.state != StateLeader || len(cs.Voters) == 0 {
		return cs
	}

	if r.maybeCommit() {
		// If the configuration change means that more entries are committed now,
		// broadcast/append to everyone in the updated config.
		r.bcastAppend()
	} else {
		// Otherwise, still probe the newly added replicas; there's no reason to
		// let them wait out a heartbeat interval (or the next incoming
		// proposal).
		r.trk.Visit(func(id uint64, _ *tracker.Progress) {
			if id == r.id {
				return
			}
			r.maybeSendAppend(id, false /* sendIfEmpty */)
		})
	}
	// If the leadTransferee was removed or demoted, abort the leadership transfer.
	if _, tOK := r.trk.Config.Voters.IDs()[r.leadTransferee]; !tOK && r.leadTransferee != 0 {
		r.abortLeaderTransfer()
	}

	return cs
}

func (r *raft) loadState(state *pb.HardState) {
	if state.GetCommit() < r.raftLog.committed || state.GetCommit() > r.raftLog.lastIndex() {
		r.logger.Panicf("%x state.commit %d is out of range [%d, %d]", r.id, state.GetCommit(), r.raftLog.committed, r.raftLog.lastIndex())
	}
	r.raftLog.committed = state.GetCommit()
	r.Term = state.GetTerm()
	r.Vote = state.GetVote()
}

// pastElectionTimeout returns true if r.electionElapsed is greater
// than or equal to the randomized election timeout in
// [electiontimeout, 2 * electiontimeout - 1].
func (r *raft) pastElectionTimeout() bool {
	return r.electionElapsed >= r.randomizedElectionTimeout
}

// resetRandomizedElectionTimeout draws this node's next randomized election
// timeout. Vanilla Raft always draws uniformly from
// [electionTimeout, 2*electionTimeout). HeirRaft biases the draw by this
// node's belief about the heir for this term, read via currentHeir
// (DESIGN_UPDATE.md D1/D3):
//
//   - This node believes it is the heir: heirDraw, i.e. HeirTimeout ticks
//     plus a small jitter, below electionTimeout (default 3-4 ticks), with a
//     fallback to the stock total silence once the heir window has passed.
//   - This node knows of a different live heir: NonHeirBackoff*T + rand(T).
//     At the default NonHeirBackoff of 1.0 this is exactly stock's [T, 2T).
//   - No heir known, or HeirElection is off: exactly vanilla Raft, so
//     behaviour is byte-identical when HeirRaft is disabled (CLAUDE.md
//     constraint 4).
func (r *raft) resetRandomizedElectionTimeout() {
	if r.heirElection {
		switch heir := r.currentHeir(); {
		case heir == r.id:
			r.randomizedElectionTimeout = r.heirDraw()
			return
		case heir != None:
			backoff := int(r.nonHeirBackoff * float64(r.electionTimeout))
			r.randomizedElectionTimeout = backoff + globalRand.Intn(r.electionTimeout)
			return
		}
	}
	r.randomizedElectionTimeout = r.electionTimeout + globalRand.Intn(r.electionTimeout)
}

func (r *raft) sendTimeoutNow(to uint64) {
	r.send(&pb.Message{To: new(to), Type: pb.MsgTimeoutNow.Enum()})
}

func (r *raft) abortLeaderTransfer() {
	r.leadTransferee = None
}

// committedEntryInCurrentTerm return true if the peer has committed an entry in its term.
func (r *raft) committedEntryInCurrentTerm() bool {
	// NB: r.Term is never 0 on a leader, so if zeroTermOnOutOfBounds returns 0,
	// we won't see it as a match with r.Term.
	return r.raftLog.zeroTermOnOutOfBounds(r.raftLog.term(r.raftLog.committed)) == r.Term
}

// responseToReadIndexReq constructs a response for `req`. If `req` comes from the peer
// itself, a blank value will be returned.
func (r *raft) responseToReadIndexReq(req *pb.Message, readIndex uint64) *pb.Message {
	if req.GetFrom() == None || req.GetFrom() == r.id {
		r.readStates = append(r.readStates, ReadState{
			Index:      readIndex,
			RequestCtx: req.GetEntries()[0].GetData(),
		})
		return &pb.Message{}
	}
	return &pb.Message{
		Type:    pb.MsgReadIndexResp.Enum(),
		To:      req.From,
		Index:   new(readIndex),
		Entries: req.GetEntries(),
	}
}

// increaseUncommittedSize computes the size of the proposed entries and
// determines whether they would push leader over its maxUncommittedSize limit.
// If the new entries would exceed the limit, the method returns false. If not,
// the increase in uncommitted entry size is recorded and the method returns
// true.
//
// Empty payloads are never refused. This is used both for appending an empty
// entry at a new leader's term, as well as leaving a joint configuration.
func (r *raft) increaseUncommittedSize(ents []*pb.Entry) bool {
	s := payloadsSize(ents)
	if r.uncommittedSize > 0 && s > 0 && r.uncommittedSize+s > r.maxUncommittedSize {
		// If the uncommitted tail of the Raft log is empty, allow any size
		// proposal. Otherwise, limit the size of the uncommitted tail of the
		// log and drop any proposal that would push the size over the limit.
		// Note the added requirement s>0 which is used to make sure that
		// appending single empty entries to the log always succeeds, used both
		// for replicating a new leader's initial empty entry, and for
		// auto-leaving joint configurations.
		return false
	}
	r.uncommittedSize += s
	return true
}

// reduceUncommittedSize accounts for the newly committed entries by decreasing
// the uncommitted entry size limit.
func (r *raft) reduceUncommittedSize(s entryPayloadSize) {
	if s > r.uncommittedSize {
		// uncommittedSize may underestimate the size of the uncommitted Raft
		// log tail but will never overestimate it. Saturate at 0 instead of
		// allowing overflow.
		r.uncommittedSize = 0
	} else {
		r.uncommittedSize -= s
	}
}

func releasePendingReadIndexMessages(r *raft) {
	if len(r.pendingReadIndexMessages) == 0 {
		// Fast path for the common case to avoid a call to storage.LastIndex()
		// via committedEntryInCurrentTerm.
		return
	}
	if !r.committedEntryInCurrentTerm() {
		r.logger.Error("pending MsgReadIndex should be released only after first commit in current term")
		return
	}

	msgs := r.pendingReadIndexMessages
	r.pendingReadIndexMessages = nil

	for _, m := range msgs {
		sendMsgReadIndexResponse(r, m)
	}
}

func sendMsgReadIndexResponse(r *raft, m *pb.Message) {
	// thinking: use an internally defined context instead of the user given context.
	// We can express this in terms of the term and index instead of a user-supplied value.
	// This would allow multiple reads to piggyback on the same message.
	switch r.readOnly.option {
	// If more than the local vote is needed, go through a full broadcast.
	case ReadOnlySafe:
		r.readOnly.addRequest(r.raftLog.committed, m)
		// The local node automatically acks the request.
		r.readOnly.recvAck(r.id, r.readOnly.heartbeatCtx())
		r.bcastHeartbeat()
	case ReadOnlyLeaseBased:
		if resp := r.responseToReadIndexReq(m, r.raftLog.committed); resp.GetTo() != None {
			r.send(resp)
		}
	}
}
