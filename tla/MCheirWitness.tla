--------------------------- MODULE MCheirWitness ---------------------------
\* HeirRaft O7 witness traces. Each plan is a fixed sequence of actions of
\* the O7 model (NextO7); TLC checks that every step is a legal NextO7 step
\* from O7MidInit and checks all safety invariants in every state. If a plan
\* finishes, WitnessIncomplete is reported violated (that is the "plan was
\* executable" signal). A safety invariant reported first means the plan
\* reaches a real safety violation under the chosen HeirMode.
\*
\* Plans:
\*   "naive5": 5 servers. Design-review counterexample for a naive heir
\*             change: heir S2 -> S3; S4 acked the new entry while still
\*             believing S2; S5 never heard of the change; leader crashes;
\*             S4 and S5 grant S2 under rule (2); S2 lacks the entry.
\*   "gap3"  : 3 servers. S3 acks entry e while the heir is Nil, then learns
\*             heir S2 (its ack of that is lost); the leader drops S2 again
\*             (no-heir window) and commits e with {S1, S3}; leader crashes;
\*             S3 grants S2 under rule (2); S2 lacks e.

EXTENDS MCetcdraft

CONSTANT WitnessPlan

VARIABLE step

S1 == O7First
S2 == O7Second
S3 == CHOOSE x \in InitServer \ {S1, S2} : TRUE
S4 == CHOOSE x \in InitServer \ {S1, S2, S3} : TRUE
S5 == CHOOSE x \in InitServer \ {S1, S2, S3, S4} : TRUE

RecvAt(dst, src, t) ==
    \E m \in DOMAIN messages :
        /\ m.mdest = dst /\ m.msource = src /\ m.mtype = t
        /\ Receive(m)
DropAt(dst, src, t) ==
    \E m \in DOMAIN messages :
        /\ m.mdest = dst /\ m.msource = src /\ m.mtype = t
        /\ DropMessage(m)
AEtail(i, j) == AppendEntries(i, j, <<Len(log[i]), Len(log[i]) + 1>>)

AEReq  == AppendEntriesRequest
AEResp == AppendEntriesResponse
RVReq  == RequestVoteRequest
RVResp == RequestVoteResponse

\* Plan Naive5 (one action per step):
\*       \* heir S2 announced to S4, S5 and acknowledged
\*       SetHeir(S1, S2), Heartbeat(S1, S4), Heartbeat(S1, S5), Ready(S1),
\*       RecvAt(S4, S1, AEReq), RecvAt(S5, S1, AEReq), Ready(S4), Ready(S5),
\*       RecvAt(S1, S4, AEResp), RecvAt(S1, S5, AEResp),
\*       \* new entry e reaches S4 while S4 still believes S2
\*       ClientRequest(S1, 0), AEtail(S1, S4), Ready(S1),
\*       RecvAt(S4, S1, AEReq), RecvAt(S4, S1, AEReq), Ready(S4), RecvAt(S1, S4, AEResp),
\*       \* heir change S2 -> S3; e reaches S3 (which learns it is heir)
\*       SetHeir(S1, S3), AEtail(S1, S3), AppendEntriesToSelf(S1), Ready(S1),
\*       RecvAt(S3, S1, AEReq), RecvAt(S3, S1, AEReq), Ready(S3),
\*       RecvAt(S1, S3, AEResp), RecvAt(S1, S1, AEResp),
\*       \* commit e with {S1, S3, S4}, persist, leader crash
\*       AdvanceCommitIndex(S1), Ready(S1), Restart(S1),
\*       \* S2 campaigns; S4 and S5 grant under rule (2)
\*       Timeout(S2), RequestVote(S2, S2), RequestVote(S2, S4), RequestVote(S2, S5), Ready(S2),
\*       RecvAt(S4, S2, RVReq), RecvAt(S4, S2, RVReq), RecvAt(S5, S2, RVReq), RecvAt(S5, S2, RVReq),
\*       Ready(S4), Ready(S5),
\*       RecvAt(S2, S2, RVResp), RecvAt(S2, S4, RVResp), RecvAt(S2, S5, RVResp),
\*       BecomeLeader(S2)
Naive5Len == 44
Naive5Step(k) ==
    CASE k = 1 -> SetHeir(S1, S2)
      [] k = 2 -> Heartbeat(S1, S4)
      [] k = 3 -> Heartbeat(S1, S5)
      [] k = 4 -> Ready(S1)
      [] k = 5 -> RecvAt(S4, S1, AEReq)
      [] k = 6 -> RecvAt(S5, S1, AEReq)
      [] k = 7 -> Ready(S4)
      [] k = 8 -> Ready(S5)
      [] k = 9 -> RecvAt(S1, S4, AEResp)
      [] k = 10 -> RecvAt(S1, S5, AEResp)
      [] k = 11 -> ClientRequest(S1, 0)
      [] k = 12 -> AEtail(S1, S4)
      [] k = 13 -> Ready(S1)
      [] k = 14 -> RecvAt(S4, S1, AEReq)
      [] k = 15 -> RecvAt(S4, S1, AEReq)
      [] k = 16 -> Ready(S4)
      [] k = 17 -> RecvAt(S1, S4, AEResp)
      [] k = 18 -> SetHeir(S1, S3)
      [] k = 19 -> AEtail(S1, S3)
      [] k = 20 -> AppendEntriesToSelf(S1)
      [] k = 21 -> Ready(S1)
      [] k = 22 -> RecvAt(S3, S1, AEReq)
      [] k = 23 -> RecvAt(S3, S1, AEReq)
      [] k = 24 -> Ready(S3)
      [] k = 25 -> RecvAt(S1, S3, AEResp)
      [] k = 26 -> RecvAt(S1, S1, AEResp)
      [] k = 27 -> AdvanceCommitIndex(S1)
      [] k = 28 -> Ready(S1)
      [] k = 29 -> Restart(S1)
      [] k = 30 -> Timeout(S2)
      [] k = 31 -> RequestVote(S2, S2)
      [] k = 32 -> RequestVote(S2, S4)
      [] k = 33 -> RequestVote(S2, S5)
      [] k = 34 -> Ready(S2)
      [] k = 35 -> RecvAt(S4, S2, RVReq)
      [] k = 36 -> RecvAt(S4, S2, RVReq)
      [] k = 37 -> RecvAt(S5, S2, RVReq)
      [] k = 38 -> RecvAt(S5, S2, RVReq)
      [] k = 39 -> Ready(S4)
      [] k = 40 -> Ready(S5)
      [] k = 41 -> RecvAt(S2, S2, RVResp)
      [] k = 42 -> RecvAt(S2, S4, RVResp)
      [] k = 43 -> RecvAt(S2, S5, RVResp)
      [] k = 44 -> BecomeLeader(S2)


\* Plan Gap3 (one action per step):
\*       \* e reaches S3 while there is no heir; ack recorded (seq 0, Nil)
\*       ClientRequest(S1, 0), AEtail(S1, S3), Ready(S1),
\*       RecvAt(S3, S1, AEReq), RecvAt(S3, S1, AEReq), Ready(S3), RecvAt(S1, S3, AEResp),
\*       \* heir S2 announced; S3 adopts it, its ack is lost
\*       SetHeir(S1, S2), Heartbeat(S1, S3), Ready(S1),
\*       RecvAt(S3, S1, AEReq), Ready(S3), DropAt(S1, S3, AEResp),
\*       \* heir dropped (no-heir window); commit e with {S1, S3}
\*       DropHeir(S1), AppendEntriesToSelf(S1), Ready(S1), RecvAt(S1, S1, AEResp),
\*       AdvanceCommitIndex(S1), Ready(S1), Restart(S1),
\*       \* S2 campaigns; S3 grants under rule (2)
\*       Timeout(S2), RequestVote(S2, S2), RequestVote(S2, S3), Ready(S2),
\*       RecvAt(S3, S2, RVReq), RecvAt(S3, S2, RVReq), Ready(S3),
\*       RecvAt(S2, S2, RVResp), RecvAt(S2, S3, RVResp),
\*       BecomeLeader(S2)
Gap3Len == 30
Gap3Step(k) ==
    CASE k = 1 -> ClientRequest(S1, 0)
      [] k = 2 -> AEtail(S1, S3)
      [] k = 3 -> Ready(S1)
      [] k = 4 -> RecvAt(S3, S1, AEReq)
      [] k = 5 -> RecvAt(S3, S1, AEReq)
      [] k = 6 -> Ready(S3)
      [] k = 7 -> RecvAt(S1, S3, AEResp)
      [] k = 8 -> SetHeir(S1, S2)
      [] k = 9 -> Heartbeat(S1, S3)
      [] k = 10 -> Ready(S1)
      [] k = 11 -> RecvAt(S3, S1, AEReq)
      [] k = 12 -> Ready(S3)
      [] k = 13 -> DropAt(S1, S3, AEResp)
      [] k = 14 -> DropHeir(S1)
      [] k = 15 -> AppendEntriesToSelf(S1)
      [] k = 16 -> Ready(S1)
      [] k = 17 -> RecvAt(S1, S1, AEResp)
      [] k = 18 -> AdvanceCommitIndex(S1)
      [] k = 19 -> Ready(S1)
      [] k = 20 -> Restart(S1)
      [] k = 21 -> Timeout(S2)
      [] k = 22 -> RequestVote(S2, S2)
      [] k = 23 -> RequestVote(S2, S3)
      [] k = 24 -> Ready(S2)
      [] k = 25 -> RecvAt(S3, S2, RVReq)
      [] k = 26 -> RecvAt(S3, S2, RVReq)
      [] k = 27 -> Ready(S3)
      [] k = 28 -> RecvAt(S2, S2, RVResp)
      [] k = 29 -> RecvAt(S2, S3, RVResp)
      [] k = 30 -> BecomeLeader(S2)


PlanLen == IF WitnessPlan = "naive5" THEN Naive5Len ELSE Gap3Len

\* Step k of the chosen plan.
PlanStep(k) ==
    IF WitnessPlan = "naive5" THEN Naive5Step(k) ELSE Gap3Step(k)

WitnessInit == O7MidInit /\ step = 0

WitnessNext ==
    /\ step < PlanLen
    /\ NextO7
    /\ PlanStep(step + 1)
    /\ step' = step + 1

WitnessSpec == WitnessInit /\ [][WitnessNext]_<<vars, step>>

\* "Violated" = every step of the plan was executable.
WitnessIncomplete == step < PlanLen

=============================================================================
