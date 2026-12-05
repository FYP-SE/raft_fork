# O7 (heirraft-isr) TLA+ bounded model check

Status: step 1 of the O7 work (2026-11-30). Bounded model checking with TLC,
**not a proof**. Source rule: `research-plan-docs/HEIRRAFT_DESIGN_REVIEW.md`
§3.3 O7.

## What was modelled

Extension of the existing etcd raft spec (`etcdraft.tla`), selected by the
constant `HeirMode`; `"off"` leaves every heir variable unchanged, so the stock
spec's behaviour is unchanged (all `UNCHANGED` lists now include `heirVars`).

New state: `heir[i]`, `heirSeq[i]` (leader), `knownHeir[i] = [term, seq, heir]`
(every server; kept across restart), `ackedHeir[i][j] = [seq, heir]` (leader's
record of the newest announcement j acknowledged in a successful MsgAppResp).

- Heir announcement: every AppendEntries/heartbeat carries `mheir, mheirSeq`.
  A follower adopts it if it is from its current term and newer (term, seq).
  Adoption also happens on a log-check rejection (leader never learns it).
  Every MsgAppResp echoes the follower's belief.
- Rule (1): commit index i needs a majority **and** the current heir's ack
  (`heir = Nil`: majority only).
- Rule (2): a voter grants its believed heir when the candidate's last log term
  and the voter's last log term both equal the announcement's term, even if the
  voter's log is longer. Others: unchanged log check.
- Heir change `SetHeir(i, h)`: only `Match[h] >= commitIndex`, only after the
  leader's commitIndex points at an own-term entry (`HeirOwnTermGuard`).
  `DropHeir(i)`: heir := Nil (no-heir window). The adaptive ack-time trigger
  (N consecutive misses) is abstracted as "may happen at any time", which
  covers every trigger policy.
- Leader crash: `Restart` (volatile state lost, durable log/term/vote/commit kept).
- Message loss: any message may be dropped.

Commit-quorum variants (`HeirMode`):

| mode | extra condition on each quorum member q (q ≠ leader) |
|---|---|
| `naive` | none (rule 1 + rule 2 + heir change only) |
| `doc` | the heir q last acknowledged is Nil or has acked i (the review's candidate fix) |
| `strict` | q has acknowledged the leader's **current** announcement (seq) |

Invariants: `LogInv`, `MoreThanOneLeaderInv`, `ElectionSafetyInv`,
`LogMatchingInv`, `QuorumLogInv`, `LeaderCompletenessInv`,
`CommittedIsDurableInv` (existing); `NoCommittedLossInv` (new: every entry any
server committed is held by every higher-term leader; same as Leader
Completeness but fails cleanly instead of erroring on a short log);
`HeirHoldsCommittedInv` (new: the leader's current heir holds the leader's
committed prefix). `BelievedHeirHoldsCommittedInv` (diagnostic) is defined but
not checked.

## Files

- `etcdraft.tla` — spec with the O7 extension.
- `MCetcdraft.tla` — adds `NextO7` (reduced next-state relation), `O7MidInit`,
  bounds (`HeirChangeLimit`, `MaxInFlight`, `O7LeaderCrashOnly`, `O7Directed`,
  `O7FullAppend`). Stock `MCetcdraft.cfg` runs with `HeirMode = "off"`.
- `MCheir_<mode>.cfg` — from the bootstrap state (does not finish on the laptop).
- `MCheir_<mode>_mid.cfg` — from `O7MidInit` (exhaustive BFS runs below).
- `MCheirWitness.tla`, `MCheirWitness_<plan>_<mode>.cfg` — witness traces.
- `o7_traces/` — TLC output of the violating witness runs.

Command (tla2tools v1.8.0 nightly build 2026.11.28 + CommunityModules):

```
java -XX:+UseParallelGC -Xmx3g -cp tla2tools.jar:CommunityModules-deps.jar \
  tlc2.TLC -workers 4 -config <cfg> <MCetcdraft.tla | MCheirWitness.tla>
```

## Results

Laptop runs, 2026-11-30 (6 GB RAM, 3 GB Java heap, 4 workers). Bounds for
the BFS runs: 3 servers, `O7MidInit`, terms ≤ 3, 1 new client entry,
≤ 2 heir announcements per term, ≤ 2 messages in flight, leader-only crash,
election only after the leader is gone, whole-suffix AppendEntries.

| run | result |
|---|---|
| witness naive5 (5 servers), naive | plan executable; `NoCommittedLossInv` violated at the last step (S2 elected by S4, S5 via rule 2, lacks the committed entry) |
| witness naive5, doc | plan executable, no violation (entry not committed: S4's acked heir S2 lacks it) |
| witness naive5, strict | plan executable, no violation |
| witness gap3 (3 servers), naive | `NoCommittedLossInv` violated |
| witness gap3, doc | **`NoCommittedLossInv` violated**: the review's candidate fix is not sufficient |
| witness gap3, strict | plan executable, no violation |
| BFS naive (mid) | **violation found by TLC itself**: depth 26, 12,171,883 distinct states, 24 min 35 s. Shortest trace: heir S2 announced to S3; heir changed to S3; entry committed by {S1, S3} with S3's ack still carrying belief S2; leader crash; S3 grants S2 under rule 2; S2 lacks the entry (`o7_traces/bfs_mid_naive.txt`) |
| BFS strict (mid) | **not finished** (stopped by hand, laptop overheating): level 25 reached, 10,712,508 distinct states, 2,780,454 still queued, no violation so far. Below the depth of the naive counterexample, so not yet evidence |
| BFS doc (mid) | not run |

Why the doc fix fails (gap3, verified by TLC on the witness): S3 acks entry
e while there is no heir (leader records "S3 acked heir Nil"). The leader
announces heir S2; S3 adopts it but its ack is lost. The leader drops S2
(no-heir window) and commits e with {S1, S3}: the doc rule is satisfied
because S3's last *acknowledged* heir is Nil. The leader crashes, S3 grants
S2 under rule 2, S2 lacks e. The leader only knows a lower bound of a
follower's belief, so a rule based on the last acknowledged heir is unsafe.

Strict rule, safety argued (not proved): a follower's belief can only be the
leader's current announcement or an older one (seq is monotone). Strict counts
q only if q has acknowledged the current seq, so at commit time every counted
q believes the current heir, which acked the entry (rule 1). A later heir is
chosen only with Match ≥ commitIndex, so it holds the entry too.
Expected cost (hypothesis): commits pause ~1 RTT after every heir change or
drop until a majority acknowledges the new announcement.

Server run pending: `HEAP=32g WORKERS=10 CAP_HOURS=16 ./run_o7_tlc.sh`
(witnesses, then BFS strict, then BFS doc; 42 GB / 12-core server).

## What was NOT checked

- Not a proof; only the bounds above. No TLAPS/Apalache.
- 3-node exhaustive runs only; 5 nodes only on the witness trace.
- Exhaustive runs start from `O7MidInit` (term-2 leader, one own-term entry
  committed everywhere), not from bootstrap; bootstrap-start BFS reached depth
  ~20 in 10 min without finishing.
- Pruned: no message duplication, no snapshots, no leader step-down
  (CheckQuorum), no membership change, AppendEntries only as whole suffix,
  ≤ 2 messages in flight, only the term-2 leader crashes, only one other server
  campaigns and only after the leader is gone, terms ≤ 3, one new client entry,
  ≤ 2 heir announcements per term.
- PreVote, leases, leadership transfer, heir RTT/stability scoring not modelled.
- Follower crash with loss of unpersisted entries not explored (leader-only crash).
- Liveness (e.g. commit stalls while a dead heir is not yet dropped) not checked.
- Model ≠ code: the Go implementation must match these rules (to be checked
  by unit tests in step 2, possibly trace validation).
