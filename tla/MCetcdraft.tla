---------- MODULE MCetcdraft ----------
\* Copyright 2024 The etcd Authors
\*
\* Licensed under the Apache License, Version 2.0 (the "License");
\* you may not use this file except in compliance with the License.
\* You may obtain a copy of the License at
\*
\*     http://www.apache.org/licenses/LICENSE-2.0
\*
\* Unless required by applicable law or agreed to in writing, software
\* distributed under the License is distributed on an "AS IS" BASIS,
\* WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
\* See the License for the specific language governing permissions and
\* limitations under the License.
\*

EXTENDS etcdraft

CONSTANT ReconfigurationLimit
ASSUME ReconfigurationLimit \in Nat

CONSTANT MaxTermLimit
ASSUME MaxTermLimit \in Nat

\* Limit on client requests
CONSTANT RequestLimit
ASSUME RequestLimit \in Nat

etcd == INSTANCE etcdraft

\* Application uses Node (instead of RawNode) will have multiple ConfigEntry entries appended to log in bootstrapping.
BootstrapLog ==
    LET prevConf(y) == IF Len(y) = 0 THEN {} ELSE y[Len(y)].value.newconf
    IN FoldSeq(LAMBDA x, y: Append(y, [ term  |-> 1, type |-> ConfigEntry, value |-> [ newconf |-> prevConf(y) \union {x}, learners |-> {} ] ]), <<>>, SetToSeq(InitServer))

\* etcd is bootstrapped in two ways.
\* 1. bootstrap a cluster for the first time: server vars are initialized with term 1 and pre-inserted log entries for initial configuration.
\* 2. adding a new member: server vars are initialized with all state 0
\* 3. restarting an existing member: all states are loaded from durable storage
etcdInitServerVars  == /\ currentTerm = [i \in Server |-> IF i \in InitServer THEN 1 ELSE 0]
                       /\ state       = [i \in Server |-> Follower]
                       /\ votedFor    = [i \in Server |-> Nil]
etcdInitLogVars     == /\ log          = [i \in Server |-> IF i \in InitServer THEN BootstrapLog ELSE <<>>]
                       /\ commitIndex  = [i \in Server |-> IF i \in InitServer THEN Cardinality(InitServer) ELSE 0]
etcdInitConfigVars  == /\ config = [i \in Server |-> [ jointConfig |-> IF i \in InitServer THEN <<InitServer, {}>> ELSE <<{}, {}>>, learners |-> {}]]
                       /\ reconfigCount = 0 \* the bootstrap configuraitons are not counted

\* This file controls the constants as seen below.
\* In addition to basic settings of how many nodes are to be model checked,
\* the model allows to place additional limitations on the state space of the program.

\* Limit the # of reconfigurations to ReconfigurationLimit
MCAddNewServer(i, j) ==
    /\ reconfigCount < ReconfigurationLimit
    /\ etcd!AddNewServer(i, j)
MCDeleteServer(i, j) ==
    /\ reconfigCount < ReconfigurationLimit
    /\ etcd!DeleteServer(i, j)
MCAddLearner(i, j) ==
    /\ reconfigCount < ReconfigurationLimit
    /\ etcd!AddLearner(i, j)

\* Limit the terms that can be reached. Needs to be set to at least 3 to
\* evaluate all relevant states. If set to only 2, the candidate_quorum
\* constraint below is too restrictive.
MCTimeout(i) ==
    \* Limit the term of each server to reduce state space
    /\ currentTerm[i] < MaxTermLimit
    \* Limit max number of simultaneous candidates
    \* We made several restrictions to the state space of Raft. However since we
    \* made these restrictions, Deadlocks can occur at places that Raft would in
    \* real-world deployments handle graciously.
    \* One example of this is if a Quorum of nodes becomes Candidate but can not
    \* timeout anymore since we constrained the terms. Then, an artificial Deadlock
    \* is reached. We solve this below. If TermLimit is set to any number >2, this is
    \* not an issue since breadth-first search will make sure that a similar
    \* situation is simulated at term==1 which results in a term increase to 2.
    /\ Cardinality({ s \in GetConfig(i) : state[s] = Candidate}) < 1
    /\ etcd!Timeout(i)

\* Limit number of requests (new entries) that can be made
MCClientRequest(i, v) ==
    \* Allocation-free variant of Len(SelectSeq(log[i], LAMBDA e: e.contentType = TypeEntry)) < RequestLimit
    /\ FoldSeq(LAMBDA e, count: IF e.type = ValueEntry THEN count + 1 ELSE count, 0, log[i]) < RequestLimit
    /\ etcd!ClientRequest(i, v)

\* Limit how many identical append entries messages each node can send to another
\* Limit number of duplicate messages sent to the same server
MCSend(msg) ==
    \* One AppendEntriesRequest per node-pair at a time:
    \* a) No AppendEntries request from i to j.
    /\ ~ \E n \in DOMAIN messages \union DOMAIN pendingMessages:
        /\ n.mdest = msg.mdest
        /\ n.msource = msg.msource
        /\ n.mterm = msg.mterm
        /\ n.mtype = AppendEntriesRequest
        /\ msg.mtype = AppendEntriesRequest
    \* b) No (corresponding) AppendEntries response from j to i.
    /\ ~ \E n \in DOMAIN messages \union DOMAIN pendingMessages:
        /\ n.mdest = msg.msource
        /\ n.msource = msg.mdest
        /\ n.mterm = msg.mterm
        /\ n.mtype = AppendEntriesResponse
        /\ msg.mtype = AppendEntriesRequest
    /\ etcd!Send(msg)

\* O7: bound heir announcements per leader term
CONSTANT HeirChangeLimit
ASSUME HeirChangeLimit \in Nat

MCSetHeir(i, h) ==
    /\ heirSeq[i] < HeirChangeLimit
    /\ etcd!SetHeir(i, h)
MCDropHeir(i) ==
    /\ heirSeq[i] < HeirChangeLimit
    /\ etcd!DropHeir(i)

\* O7 models run on a fixed membership (no reconfiguration actions).
mc_etcdSpecStatic ==
    /\ Init
    /\ [][Next]_vars

\* O7Directed (counterexample hunting only; prunes behaviours, never adds
\* any, so a violation found is a real behaviour of the unpruned model):
\* only s1 may time out in term 1 and only s2 in term 2; only s1 may crash.
CONSTANT O7Directed
O7First  == CHOOSE x \in InitServer : TRUE
O7Second == CHOOSE x \in InitServer \ {O7First} : TRUE
O7TimeoutAllowed(i) ==
    O7Directed => \/ currentTerm[i] = 1 /\ i = O7First
                  \/ /\ currentTerm[i] = 2 /\ i = O7Second
                     \* no election while the term-2 leader is alive
                     /\ \A k \in Server : state[k] # Leader
MCTimeoutO7(i) ==
    /\ O7TimeoutAllowed(i)
    /\ MCTimeout(i)

\* Crash/restart: leaders only when O7LeaderCrashOnly, else any server.
CONSTANT O7LeaderCrashOnly
MCRestart(i) ==
    /\ O7LeaderCrashOnly => state[i] = Leader
    /\ O7Directed => i = O7First
    /\ etcd!Restart(i)

\* O7FullAppend: AppendEntries always carries the whole suffix to the
\* leader's last entry (prunes partial-range sends).
CONSTANT O7FullAppend

\* State constraint: bound messages in flight (sent or pending).
CONSTANT MaxInFlight
O7Constraint ==
    BagCardinality(messages) + BagCardinality(pendingMessages) <= MaxInFlight

\* O7 reduced next-state relation (state-space bound): all NextAsync
\* actions except SendSnapshot and StepDownToFollower, plus crash/restart
\* of any server and message loss. No message duplication.
NextO7 ==
    \/ \E i,j \in Server : etcd!RequestVote(i, j)
    \/ \E i \in Server : etcd!BecomeLeader(i)
    \/ \E i \in Server : ClientRequest(i, 0)
    \/ \E i \in Server : etcd!AdvanceCommitIndex(i)
    \/ \E i,j \in Server : \E b,e \in matchIndex[i][j]+1..Len(log[i])+1 :
           /\ O7FullAppend => e = Len(log[i]) + 1
           /\ etcd!AppendEntries(i, j, <<b,e>>)
    \/ \E i \in Server : etcd!AppendEntriesToSelf(i)
    \/ \E i,j \in Server : etcd!Heartbeat(i, j)
    \/ \E m \in DOMAIN messages : etcd!Receive(m)
    \/ \E i \in Server : MCTimeoutO7(i)
    \/ \E i \in Server : etcd!Ready(i)
    \/ \E i, h \in Server : SetHeir(i, h)
    \/ \E i \in Server : DropHeir(i)
    \/ \E i \in Server : MCRestart(i)
    \/ \E m \in DOMAIN messages : etcd!DropMessage(m)

\* O7 mid-run initial state (bounded-depth aid): O7First is leader of term 2
\* and its first own-term entry (index n+1, n = bootstrap entries) is
\* replicated, persisted and known committed on every server; followers
\* have accepted the term-2 "no heir" announcement (seq 0). This state is
\* reachable from the bootstrap state (election of O7First in term 2,
\* one client request, replication, commit, heartbeats), so every
\* behaviour from it is a behaviour of the full model.
O7MidLog == Append(BootstrapLog, [term |-> 2, type |-> ValueEntry, value |-> [val |-> 0]])
O7MidInit ==
    /\ messages = EmptyBag
    /\ pendingMessages = EmptyBag
    /\ currentTerm = [i \in Server |-> 2]
    /\ state = [i \in Server |-> IF i = O7First THEN Leader ELSE Follower]
    /\ votedFor = [i \in Server |-> O7First]
    /\ log = [i \in Server |-> O7MidLog]
    /\ commitIndex = [i \in Server |-> Len(O7MidLog)]
    /\ votesResponded = [i \in Server |-> IF i = O7First THEN Server ELSE {}]
    /\ votesGranted = [i \in Server |-> IF i = O7First THEN Server ELSE {}]
    /\ matchIndex = [i \in Server |-> [j \in Server |-> IF i = O7First THEN Len(O7MidLog) ELSE 0]]
    /\ pendingConfChangeIndex = [i \in Server |-> 0]
    /\ config = [i \in Server |-> [jointConfig |-> <<InitServer, {}>>, learners |-> {}]]
    /\ reconfigCount = 0
    /\ durableState = [i \in Server |-> [currentTerm |-> 2, votedFor |-> O7First,
                         log |-> Len(O7MidLog), commitIndex |-> Len(O7MidLog),
                         config |-> [jointConfig |-> <<InitServer, {}>>, learners |-> {}]]]
    /\ heir = [i \in Server |-> Nil]
    /\ heirSeq = [i \in Server |-> 0]
    /\ knownHeir = [i \in Server |-> IF i = O7First THEN [term |-> 0, seq |-> 0, heir |-> Nil]
                                                   ELSE [term |-> 2, seq |-> 0, heir |-> Nil]]
    /\ ackedHeir = [i \in Server |-> [j \in Server |->
                         IF i = O7First /\ j # O7First THEN [seq |-> 0, heir |-> Nil] ELSE NoAck]]

mc_etcdSpecO7Mid ==
    /\ O7MidInit
    /\ [][NextO7]_vars

mc_etcdSpecO7 ==
    /\ Init
    /\ [][NextO7]_vars

mc_etcdSpec ==   
    /\ Init
    /\ [][NextDynamic]_vars

\* Symmetry set over possible servers. May dangerous and is only enabled
\* via the Symmetry option in cfg file.
Symmetry == Permutations(Server)

\* Include all variables in the view, which is similar to defining no view.
View == << vars >>

----

===================================