------------------------ MODULE ProxySessionChannel ------------------------
(*
 * Compact TLA+ model of redis_proxy's cooperative coroutine state machine:
 *   - ClientSession  (src/client_session.cpp): readerLoop, writerLoop,
 *     onBackendReply (D011 direct-write fast path), drain, abort, finishLoop
 *   - BackendChannel (src/backend_channel.cpp): D008 coalesced tryWrite +
 *     writeRemaining, detachOwner, dispatchReply, failConnection, stop,
 *     and idle read_timeout_ms behavior (FixIdleReadTimeout)
 *   - BackendPool    (src/backend_pool.cpp): select(current) channel affinity
 *   - CoroutineSignal(src/coroutine_signal.cpp): sticky pending_ wakeup flag
 *)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
  Sessions,           \* e.g. {"s1", "s2"}
  Channels,           \* e.g. {"c1", "c2"}
  MaxCmdsPerSession,  \* e.g. 2
  MaxOutputItems,     \* e.g. 2 (models max_client_output_bytes backpressure)
  MaxReconnects,      \* e.g. 1 (bounds reconnect cycles)
  FixIdleReadTimeout  \* TRUE = fixed contract; FALSE = reproduces Bug 1 idle read_timeout_ms regression

NoCh == "NONE_CH"
NoSess == "NONE_SESS"

VARIABLES
  sess,            \* [Sessions -> SessionRecord]
  chan,            \* [Channels -> ChannelRecord]
  directWriteViol, \* BOOLEAN: TRUE if D011 fast path races with writerLoop
  spuriousTimeout  \* BOOLEAN: TRUE if idle read_timeout_ms kills a healthy channel/fresh req

vars == <<sess, chan, directWriteViol, spuriousTimeout>>

\* ---------------------------------------------------------------------------
\* Sequence & Queue Helpers
\* ---------------------------------------------------------------------------

RECURSIVE SumWQ(_)
SumWQ(q) == IF q = <<>> THEN 0 ELSE Len(Head(q).cmds) + SumWQ(Tail(q))

RECURSIVE SumPQ(_)
SumPQ(q) == IF q = <<>> THEN 0 ELSE Head(q).rem + SumPQ(Tail(q))

RECURSIVE FilterWQ(_, _)
FilterWQ(q, s) ==
  IF q = <<>> THEN <<>>
  ELSE IF Head(q).owner = s THEN FilterWQ(Tail(q), s)
  ELSE <<Head(q)>> \o FilterWQ(Tail(q), s)

RECURSIVE CountWQ(_, _)
CountWQ(q, s) ==
  IF q = <<>> THEN 0
  ELSE (IF Head(q).owner = s THEN Len(Head(q).cmds) ELSE 0) + CountWQ(Tail(q), s)

RECURSIVE NullPQ(_, _)
NullPQ(q, s) ==
  IF q = <<>> THEN <<>>
  ELSE <<[owner |-> IF Head(q).owner = s THEN NoSess ELSE Head(q).owner,
          rem   |-> Head(q).rem]>> \o NullPQ(Tail(q), s)

RECURSIVE CountPQ(_, _)
CountPQ(q, s) ==
  IF q = <<>> THEN 0
  ELSE (IF Head(q).owner = s THEN Head(q).rem ELSE 0) + CountPQ(Tail(q), s)

RECURSIVE ExtractToks(_)
ExtractToks(q) == IF q = <<>> THEN <<>> ELSE <<Head(q).tok>> \o ExtractToks(Tail(q))

RECURSIVE FlattenBatches(_, _)
FlattenBatches(q, k) ==
  IF k = 0 THEN <<>>
  ELSE LET b == Head(q)
       IN [i \in 1..Len(b.cmds) |-> [owner |-> b.owner, tok |-> b.cmds[i]]]
          \o FlattenBatches(Tail(q), k - 1)

RECURSIVE PendingFromBatches(_, _)
PendingFromBatches(q, k) ==
  IF k = 0 THEN <<>>
  ELSE <<[owner |-> Head(q).owner, rem |-> Len(Head(q).cmds)]>>
       \o PendingFromBatches(Tail(q), k - 1)

IsPrefix(a, b) == Len(a) <= Len(b) /\ \A i \in 1..Len(a) : a[i] = b[i]

Healthy == {c \in Channels : chan[c].state = "Ready"}

\* BackendPool::select(current) (src/backend_pool.cpp:35-45)
Selectable(s) ==
  IF sess[s].backend # NoCh THEN
    IF chan[sess[s].backend].state = "Ready" THEN {sess[s].backend} ELSE {}
  ELSE
    {c \in Healthy : \A c2 \in Healthy : chan[c].queued <= chan[c2].queued}

ChannelOwners(c) ==
  {s \in Sessions : CountWQ(chan[c].wQ, s) > 0 \/ CountPQ(chan[c].pQ, s) > 0}

\* Pure state-update helpers
AbortSessRec(r) ==
  [r EXCEPT !.state = "Aborted", !.backend = NoCh, !.pending = 0,
            !.outQ = <<>>, !.outBytes = 0, !.outSig = TRUE, !.replySig = TRUE]

DetachChanRec(cr, s) ==
  [cr EXCEPT !.wQ = FilterWQ(@, s), !.pQ = NullPQ(@, s),
             !.queued = @ - CountWQ(cr.wQ, s)]

DetachAll(C, s) == [c \in Channels |-> DetachChanRec(C[c], s)]

AbortSet(S) == [s \in Sessions |-> IF s \in S THEN AbortSessRec(sess[s]) ELSE sess[s]]

FinishReaderRec(r) ==
  [r EXCEPT !.rPC = "Done", !.activeLoops = @ - 1,
            !.finished = IF r.activeLoops = 1 THEN TRUE ELSE @]

FinishWriterRec(r) ==
  [r EXCEPT !.wPC = "Done", !.activeLoops = @ - 1,
            !.finished = IF r.activeLoops = 1 THEN TRUE ELSE @]

\* ---------------------------------------------------------------------------
\* Initial State
\* ---------------------------------------------------------------------------

Init ==
  /\ sess = [s \in Sessions |-> [
       state       |-> "Open",    activeLoops |-> 2,
       rPC         |-> "Run",     wPC         |-> "WaitOut",
       backend     |-> NoCh,      pending     |-> 0,
       outQ        |-> <<>>,      wInFlight   |-> <<>>,
       outBytes    |-> 0,         finalErr    |-> "None",
       outSig      |-> FALSE,     replySig    |-> FALSE,
       finished    |-> FALSE,     nextId      |-> 1,
       expected    |-> <<>>,      delivered   |-> <<>>]]
  /\ chan = [c \in Channels |-> [
       state       |-> "Ready",   stopReq     |-> FALSE,
       readerDone  |-> FALSE,     wPC         |-> "WaitWrite",
       wQ          |-> <<>>,      pQ          |-> <<>>,
       queued      |-> 0,         wire        |-> <<>>,
       wSig        |-> FALSE,     reconnects  |-> 0,
       idleAged    |-> FALSE]]
  /\ directWriteViol = FALSE
  /\ spuriousTimeout = FALSE

\* ---------------------------------------------------------------------------
\* ClientSession Actions (src/client_session.cpp)
\* ---------------------------------------------------------------------------

SessionSubmitBatch(s, count) ==
  /\ sess[s].state = "Open" /\ sess[s].rPC = "Run"
  /\ count \in 1..(MaxCmdsPerSession - sess[s].nextId + 1)
  /\ LET cmds == [i \in 1..count |-> [kind |-> "Cmd", id |-> sess[s].nextId + i - 1]]
         pick == Selectable(s)
     IN
     IF pick # {} THEN
       \E c \in pick :
         /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT
              !.wQ       = Append(@, [owner |-> s, cmds |-> cmds]),
              !.queued   = @ + count,
              !.wSig     = TRUE,
              !.idleAged = IF FixIdleReadTimeout THEN FALSE ELSE @]]
         /\ sess' = [sess EXCEPT ![s] = [@ EXCEPT
              !.backend  = c,
              !.pending  = @ + count,
              !.nextId   = @ + count,
              !.expected = @ \o cmds]]
         /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
     ELSE
       /\ sess' = [sess EXCEPT ![s] = FinishReaderRec(AbortSessRec(@))]
       /\ chan' = DetachAll(chan, s)
       /\ UNCHANGED <<directWriteViol, spuriousTimeout>>

SessionLocalValidationError(s) ==
  /\ sess[s].state = "Open" /\ sess[s].rPC = "Run"
  /\ sess[s].nextId <= MaxCmdsPerSession
  /\ LET tok == [kind |-> "LocalErr", id |-> sess[s].nextId]
     IN
     IF sess[s].pending > 0 THEN
       /\ sess' = [sess EXCEPT ![s] = [@ EXCEPT
            !.rPC = "WaitReply", !.nextId = @ + 1, !.expected = Append(@, tok)]]
       /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>
     ELSE IF sess[s].outBytes + 1 > MaxOutputItems THEN
       /\ sess' = [sess EXCEPT ![s] = FinishReaderRec(AbortSessRec(@))]
       /\ chan' = DetachAll(chan, s)
       /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
     ELSE
       /\ sess' = [sess EXCEPT ![s] = [@ EXCEPT
            !.outQ     = Append(@, [tok |-> tok, partial |-> FALSE]),
            !.outBytes = @ + 1, !.outSig = TRUE,
            !.nextId   = @ + 1, !.expected = Append(@, tok)]]
       /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>

SessionReaderWakeForLocalErr(s) ==
  /\ sess[s].rPC = "WaitReply" /\ sess[s].replySig
  /\ IF sess[s].state # "Open" THEN
       /\ sess' = [sess EXCEPT ![s] = FinishReaderRec([@ EXCEPT !.replySig = FALSE])]
       /\ chan' = IF sess[s].activeLoops = 1 THEN DetachAll(chan, s) ELSE chan
       /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
     ELSE IF sess[s].pending = 0 THEN
       LET tok == sess[s].expected[Len(sess[s].expected)]
       IN IF sess[s].outBytes + 1 > MaxOutputItems THEN
            /\ sess' = [sess EXCEPT ![s] = FinishReaderRec(AbortSessRec(@))]
            /\ chan' = DetachAll(chan, s)
            /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
          ELSE
            /\ sess' = [sess EXCEPT ![s] = [@ EXCEPT
                 !.replySig = FALSE, !.rPC = "Run",
                 !.outQ = Append(@, [tok |-> tok, partial |-> FALSE]),
                 !.outBytes = @ + 1, !.outSig = TRUE]]
            /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>
     ELSE
       /\ sess' = [sess EXCEPT ![s].replySig = FALSE]
       /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>

SessionReaderDrain(s, hasErr) ==
  /\ sess[s].state = "Open" /\ sess[s].rPC = "Run"
  /\ sess' = [sess EXCEPT ![s] = FinishReaderRec([@ EXCEPT
       !.state    = "Draining",
       !.finalErr = IF hasErr THEN "Err" ELSE "None",
       !.outSig   = TRUE,
       !.expected = IF hasErr THEN Append(@, [kind |-> "FinalErr", id |-> 0]) ELSE @])]
  /\ chan' = IF sess[s].activeLoops = 1 THEN DetachAll(chan, s) ELSE chan
  /\ UNCHANGED <<directWriteViol, spuriousTimeout>>

SessionReaderAbort(s) ==
  /\ sess[s].state = "Open" /\ sess[s].rPC = "Run"
  /\ sess' = [sess EXCEPT ![s] = FinishReaderRec(AbortSessRec(@))]
  /\ chan' = DetachAll(chan, s)
  /\ UNCHANGED <<directWriteViol, spuriousTimeout>>

SessionReaderExitOnAborted(s) ==
  /\ sess[s].state = "Aborted" /\ sess[s].rPC = "Run"
  /\ sess' = [sess EXCEPT ![s] = FinishReaderRec(@)]
  /\ chan' = IF sess[s].activeLoops = 1 THEN DetachAll(chan, s) ELSE chan
  /\ UNCHANGED <<directWriteViol, spuriousTimeout>>

SessionWriterWake(s) ==
  /\ sess[s].wPC = "WaitOut" /\ sess[s].outSig
  /\ sess' = [sess EXCEPT ![s] = [@ EXCEPT !.outSig = FALSE, !.wPC = "Run"]]
  /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>

SessionWriterStep(s) ==
  /\ sess[s].wPC = "Run"
  /\ IF sess[s].state = "Aborted" THEN
       /\ sess' = [sess EXCEPT ![s] = FinishWriterRec(@)]
       /\ chan' = IF sess[s].activeLoops = 1 THEN DetachAll(chan, s) ELSE chan
       /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
     ELSE IF sess[s].outQ # <<>> THEN
       /\ sess' = [sess EXCEPT ![s] = [@ EXCEPT
            !.wInFlight = ExtractToks(sess[s].outQ), !.outQ = <<>>, !.wPC = "Writing"]]
       /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>
     ELSE IF sess[s].state = "Draining" /\ sess[s].pending = 0 THEN
       IF sess[s].finalErr = "None" THEN
         /\ sess' = [sess EXCEPT ![s] = FinishWriterRec(@)]
         /\ chan' = IF sess[s].activeLoops = 1 THEN DetachAll(chan, s) ELSE chan
         /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
       ELSE IF sess[s].outBytes + 1 > MaxOutputItems THEN
         /\ sess' = [sess EXCEPT ![s] = FinishWriterRec(AbortSessRec([@ EXCEPT !.finalErr = "None"]))]
         /\ chan' = DetachAll(chan, s)
         /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
       ELSE
         /\ sess' = [sess EXCEPT ![s] = [@ EXCEPT
              !.finalErr = "None", !.outBytes = @ + 1, !.outSig = TRUE,
              !.outQ = Append(@, [tok |-> [kind |-> "FinalErr", id |-> 0], partial |-> FALSE])]]
         /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>
     ELSE IF sess[s].outSig THEN
       /\ sess' = [sess EXCEPT ![s].outSig = FALSE]
       /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>
     ELSE
       /\ sess' = [sess EXCEPT ![s].wPC = "WaitOut"]
       /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>

SessionWriterWriteDone(s, ok) ==
  /\ sess[s].wPC = "Writing"
  /\ IF ~ok THEN
       /\ sess' = [sess EXCEPT ![s] = FinishWriterRec(AbortSessRec([@ EXCEPT !.wInFlight = <<>>]))]
       /\ chan' = DetachAll(chan, s)
       /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
     ELSE IF sess[s].state = "Aborted" THEN
       /\ sess' = [sess EXCEPT ![s] = FinishWriterRec([@ EXCEPT !.wInFlight = <<>>])]
       /\ chan' = IF sess[s].activeLoops = 1 THEN DetachAll(chan, s) ELSE chan
       /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
     ELSE
       /\ sess' = [sess EXCEPT ![s] = [@ EXCEPT
            !.delivered = @ \o sess[s].wInFlight,
            !.outBytes  = @ - Len(sess[s].wInFlight),
            !.wInFlight = <<>>, !.wPC = "Run"]]
       /\ UNCHANGED <<chan, directWriteViol, spuriousTimeout>>

\* ---------------------------------------------------------------------------
\* BackendChannel Actions (src/backend_channel.cpp)
\* ---------------------------------------------------------------------------

ChannelWriterWake(c) ==
  /\ chan[c].wPC = "WaitWrite" /\ chan[c].wSig
  /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT !.wSig = FALSE, !.wPC = "Run"]]
  /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>

ChannelWriterIdleOrExit(c) ==
  /\ chan[c].wPC = "Run"
  /\ IF chan[c].state # "Ready" THEN
       /\ chan' = [chan EXCEPT ![c].wPC = "CheckReaderDone"]
       /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>
     ELSE IF chan[c].wQ = <<>> THEN
       /\ chan' = IF chan[c].wSig THEN [chan EXCEPT ![c].wSig = FALSE]
                  ELSE [chan EXCEPT ![c].wPC = "WaitWrite"]
       /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>
     ELSE FALSE

\* D008 coalesced tryWrite (yield-free) + atomic pending_queue_ publish
ChannelWriteCoalesceStart(c, k, partial) ==
  /\ chan[c].state = "Ready" /\ chan[c].wPC = "Run" /\ chan[c].wQ # <<>>
  /\ k \in 1..Len(chan[c].wQ)
  /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT
       !.wQ   = SubSeq(@, k + 1, Len(@)),
       !.pQ   = @ \o PendingFromBatches(chan[c].wQ, k),
       !.wire = @ \o FlattenBatches(chan[c].wQ, k),
       !.wPC  = IF partial THEN "WriteRem" ELSE "Run"]]
  /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>

ChannelWriteRemOk(c) ==
  /\ chan[c].wPC = "WriteRem"
  /\ chan' = [chan EXCEPT ![c].wPC = IF chan[c].state = "Ready" THEN "Run" ELSE "CheckReaderDone"]
  /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>

\* dispatchReply -> ClientSession::onBackendReply (incl. D011 direct-write fast path)
ChannelDispatchReply(c, directMode) ==
  /\ chan[c].state = "Ready" /\ chan[c].wire # <<>> /\ chan[c].pQ # <<>>
  /\ LET tok     == Head(chan[c].wire).tok
         ph      == Head(chan[c].pQ)
         newPQ   == IF ph.rem = 1 THEN Tail(chan[c].pQ)
                    ELSE <<[owner |-> ph.owner, rem |-> ph.rem - 1]>> \o Tail(chan[c].pQ)
         baseCh  == [chan EXCEPT ![c] = [@ EXCEPT
                      !.wire = Tail(@), !.pQ = newPQ, !.queued = @ - 1, !.idleAged = FALSE]]
         owner   == ph.owner
     IN
     IF owner = NoSess THEN
       /\ directMode = "Full"
       /\ chan' = baseCh
       /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>
     ELSE
       LET r       == sess[owner]
           newPend == r.pending - 1
           baseSr  == [r EXCEPT !.pending  = newPend,
                                !.backend  = IF newPend = 0 THEN NoCh ELSE @,
                                !.replySig = IF newPend = 0 THEN TRUE ELSE @]
           \* D011 fast-path guard (ClientSession::onBackendReply: !writer_active_ && client_out_.empty())
           canFast == r.state = "Open" /\ newPend = 0 /\ r.outQ = <<>> /\ r.outBytes = 0
           raced   == r.wInFlight # <<>>
       IN
       IF canFast THEN
         /\ directWriteViol' = (directWriteViol \/ raced)
         /\ UNCHANGED spuriousTimeout
         /\ IF directMode = "Full" THEN
              /\ chan' = baseCh
              /\ sess' = [sess EXCEPT ![owner] = [baseSr EXCEPT !.delivered = Append(@, tok)]]
            ELSE IF directMode = "Partial" THEN
              /\ chan' = baseCh
              /\ sess' = [sess EXCEPT ![owner] = [baseSr EXCEPT
                   !.outQ = Append(@, [tok |-> tok, partial |-> TRUE]),
                   !.outBytes = @ + 1, !.outSig = TRUE]]
            ELSE
              /\ chan' = DetachAll(baseCh, owner)
              /\ sess' = [sess EXCEPT ![owner] = AbortSessRec(baseSr)]
       ELSE
         /\ directMode = "Full"
         /\ UNCHANGED <<directWriteViol, spuriousTimeout>>
         /\ IF r.state = "Aborted" THEN
              /\ chan' = baseCh
              /\ sess' = [sess EXCEPT ![owner] = baseSr]
            ELSE IF r.outBytes + 1 > MaxOutputItems THEN
              /\ chan' = DetachAll(baseCh, owner)
              /\ sess' = [sess EXCEPT ![owner] = AbortSessRec(baseSr)]
            ELSE
              /\ chan' = baseCh
              /\ sess' = [sess EXCEPT ![owner] = [baseSr EXCEPT
                   !.outQ = Append(@, [tok |-> tok, partial |-> FALSE]),
                   !.outBytes = @ + 1, !.outSig = TRUE]]

\* Idle read_timeout_ms model (historical Bug 1 regression, fixed in e0b1832):
\* Channel sits idle long enough for readerLoop's read_timeout_ms to nearly expire.
ChannelIdleAge(c) ==
  /\ chan[c].state = "Ready" /\ chan[c].wQ = <<>> /\ chan[c].pQ = <<>>
  /\ ~chan[c].idleAged /\ chan[c].reconnects < MaxReconnects
  /\ chan' = [chan EXCEPT ![c].idleAged = TRUE]
  /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>

ChannelIdleReadTimeout(c) ==
  /\ chan[c].state = "Ready" /\ chan[c].idleAged /\ chan[c].reconnects < MaxReconnects
  /\ IF FixIdleReadTimeout THEN
       \* Fixed contract: idle timeout does not tear down a healthy channel
       \* and never carries stale idle age onto newly submitted requests.
       /\ chan[c].pQ = <<>>
       /\ chan' = [chan EXCEPT ![c].idleAged = FALSE]
       /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>
     ELSE
       \* Historical Bug 1 (fixed in e0b1832): stale read_timeout_ms fires
       \* failConnection(), killing healthy idle channel or aborting a fresh request!
       /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT
            !.state = "Closing", !.wSig = TRUE, !.wQ = <<>>, !.pQ = <<>>,
            !.queued = 0, !.wire = <<>>, !.reconnects = @ + 1, !.idleAged = FALSE]]
       /\ sess' = AbortSet(ChannelOwners(c))
       /\ spuriousTimeout' = TRUE
       /\ UNCHANGED directWriteViol

ChannelFailConnection(c) ==
  /\ chan[c].state = "Ready" /\ chan[c].reconnects < MaxReconnects
  /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT
       !.state = "Closing", !.wSig = TRUE, !.wQ = <<>>, !.pQ = <<>>,
       !.queued = 0, !.wire = <<>>, !.reconnects = @ + 1, !.idleAged = FALSE]]
  /\ sess' = AbortSet(ChannelOwners(c))
  /\ UNCHANGED <<directWriteViol, spuriousTimeout>>

ChannelRequestStop(c) ==
  /\ ~chan[c].stopReq /\ chan[c].state # "Stopped"
  /\ LET wasReady == chan[c].state = "Ready"
     IN
     /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT
          !.stopReq  = TRUE,
          !.state    = IF wasReady THEN "Closing" ELSE @,
          !.wSig     = TRUE,
          !.wQ       = IF wasReady THEN <<>> ELSE @,
          !.pQ       = IF wasReady THEN <<>> ELSE @,
          !.queued   = IF wasReady THEN 0 ELSE @,
          !.wire     = IF wasReady THEN <<>> ELSE @,
          !.idleAged = FALSE]]
     /\ sess' = IF wasReady THEN AbortSet(ChannelOwners(c)) ELSE sess
     /\ UNCHANGED <<directWriteViol, spuriousTimeout>>

ChannelReaderExit(c) ==
  /\ chan[c].state = "Closing" /\ ~chan[c].readerDone
  /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT !.readerDone = TRUE, !.wSig = TRUE]]
  /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>

ChannelCloseAfterReaderDone(c) ==
  /\ chan[c].state = "Closing"
  /\ IF chan[c].wPC = "CheckReaderDone" THEN
       IF chan[c].readerDone THEN
         /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT
              !.state = IF chan[c].stopReq THEN "Stopped" ELSE "Connecting",
              !.wPC = "Done", !.wSig = FALSE]]
         /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>
       ELSE IF chan[c].wSig THEN
         /\ chan' = [chan EXCEPT ![c].wSig = FALSE]
         /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>
       ELSE
         /\ chan' = [chan EXCEPT ![c].wPC = "WaitReaderDone"]
         /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>
     ELSE IF chan[c].wPC = "WaitReaderDone" /\ chan[c].wSig THEN
       /\ chan' = [chan EXCEPT ![c] = [@ EXCEPT !.wSig = FALSE, !.wPC = "CheckReaderDone"]]
       /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>
     ELSE FALSE

ChannelConnectDone(c) ==
  /\ chan[c].state = "Connecting"
  /\ chan' = IF chan[c].stopReq
             THEN [chan EXCEPT ![c].state = "Stopped"]
             ELSE [chan EXCEPT ![c] = [@ EXCEPT
                    !.state = "Ready", !.readerDone = FALSE,
                    !.wPC = "WaitWrite", !.idleAged = FALSE]]
  /\ UNCHANGED <<sess, directWriteViol, spuriousTimeout>>

\* ---------------------------------------------------------------------------
\* Next-State Relation & Fairness
\* ---------------------------------------------------------------------------

Next ==
  \/ \E s \in Sessions, k \in 1..MaxCmdsPerSession : SessionSubmitBatch(s, k)
  \/ \E s \in Sessions :
       \/ SessionLocalValidationError(s) \/ SessionReaderWakeForLocalErr(s)
       \/ SessionReaderAbort(s)          \/ SessionReaderExitOnAborted(s)
       \/ SessionWriterWake(s)           \/ SessionWriterStep(s)
       \/ \E b \in BOOLEAN : SessionReaderDrain(s, b) \/ SessionWriterWriteDone(s, b)
  \/ \E c \in Channels :
       \/ ChannelWriterWake(c)           \/ ChannelWriterIdleOrExit(c)
       \/ ChannelWriteRemOk(c)           \/ ChannelIdleAge(c)
       \/ ChannelIdleReadTimeout(c)      \/ ChannelFailConnection(c)
       \/ ChannelRequestStop(c)          \/ ChannelReaderExit(c)
       \/ ChannelCloseAfterReaderDone(c) \/ ChannelConnectDone(c)
       \/ \E k \in 1..MaxCmdsPerSession, p \in BOOLEAN : ChannelWriteCoalesceStart(c, k, p)
       \/ \E m \in {"Full", "Partial", "Err"} : ChannelDispatchReply(c, m)

Fairness ==
  /\ \A s \in Sessions :
       /\ WF_vars(SessionReaderWakeForLocalErr(s))
       /\ WF_vars(SessionReaderExitOnAborted(s))
       /\ WF_vars(SessionWriterWake(s))
       /\ WF_vars(SessionWriterStep(s))
       /\ WF_vars(SessionWriterWriteDone(s, TRUE))
  /\ \A c \in Channels :
       /\ WF_vars(ChannelWriterWake(c))
       /\ WF_vars(ChannelWriterIdleOrExit(c))
       /\ WF_vars(\E k \in 1..MaxCmdsPerSession : ChannelWriteCoalesceStart(c, k, FALSE))
       /\ WF_vars(ChannelWriteRemOk(c))
       /\ WF_vars(ChannelDispatchReply(c, "Full"))
       /\ WF_vars(ChannelReaderExit(c))
       /\ WF_vars(ChannelCloseAfterReaderDone(c))
       /\ WF_vars(ChannelConnectDone(c))

Spec == Init /\ [][Next]_vars /\ Fairness

\* ---------------------------------------------------------------------------
\* Safety Invariants (8) & Liveness Properties (2)
\* ---------------------------------------------------------------------------

Inv_ClientReplyStrictFIFO ==
  \A s \in Sessions : IsPrefix(sess[s].delivered, sess[s].expected)

Inv_SessionChannelAffinity ==
  \A s \in Sessions :
    /\ (sess[s].pending > 0 <=> sess[s].backend # NoCh)
    /\ \A c \in Channels :
         (CountWQ(chan[c].wQ, s) + CountPQ(chan[c].pQ, s) > 0)
         => (sess[s].backend = c /\ sess[s].state # "Aborted")
    /\ (sess[s].backend # NoCh =>
         sess[s].pending =
           CountWQ(chan[sess[s].backend].wQ, s) + CountPQ(chan[sess[s].backend].pQ, s))

Inv_QueuedCommandsConservation ==
  \A c \in Channels : chan[c].queued = SumWQ(chan[c].wQ) + SumPQ(chan[c].pQ)

Inv_WireStreamAlignment ==
  \A c \in Channels :
    /\ Len(chan[c].wire) = SumPQ(chan[c].pQ)
    /\ (chan[c].pQ # <<>> /\ Head(chan[c].pQ).owner # NoSess
        => Head(chan[c].wire).owner = Head(chan[c].pQ).owner)

Inv_DirectWriteExclusion ==
  /\ ~directWriteViol
  /\ \A s \in Sessions :
       IF sess[s].state # "Aborted"
       THEN sess[s].outBytes = Len(sess[s].outQ) + Len(sess[s].wInFlight)
       ELSE sess[s].outBytes = 0 /\ sess[s].outQ = <<>>

Inv_NoDanglingOwnerAfterFinish ==
  \A s \in Sessions :
    sess[s].finished =>
      /\ sess[s].activeLoops = 0 /\ sess[s].rPC = "Done" /\ sess[s].wPC = "Done"
      /\ \A c \in Channels : CountWQ(chan[c].wQ, s) = 0 /\ CountPQ(chan[c].pQ, s) = 0

Inv_DrainDeliversAllReplies ==
  \A s \in Sessions :
    (sess[s].finished /\ sess[s].state = "Draining") => (sess[s].delivered = sess[s].expected)

Inv_NoSpuriousIdleTimeout == ~spuriousTimeout

Live_DrainOrAbortTerminates ==
  \A s \in Sessions : (sess[s].state \in {"Draining", "Aborted"}) ~> sess[s].finished

Live_ChannelStopTerminates ==
  \A c \in Channels : chan[c].stopReq ~> (chan[c].state = "Stopped")

=============================================================================
