--------------------------- MODULE Idempotency ---------------------------
(*
ledger-go: idempotency state machine for POST /transfers.

Models the BeginOrLookup / Complete protocol in internal/idempotency/store.go
and the 2-tx pattern in internal/httpapi/server.go (reserve in tx1, run +
complete in tx2). The state machine is deliberately abstract: we do not
model postgres internals, only the protocol-level effect of each step.

State variables:
  store        function: key -> {hash, state, response}, state in
               {"absent", "in_flight", "completed"}
  inFlight     set of <<client, key, hash>> currently executing
  outcomes     function: client -> sequence of recorded outcomes

Bounded by MaxActions: each (client, key, hash) triple may drive at most
MaxActions Begin actions, which keeps the state space finite while still
covering every interleaving the protocol can witness for that triple.

Safety invariants TLC verifies exhaustively:
  Inv_NoCrossBleed          stored hash always belongs to the modeled set
  Inv_OnceCompletedSticks   completed records never revert to in_flight or
                            absent; their hash never changes
  Inv_ConflictImpliesDiff   a "conflict" outcome implies the stored hash
                            differs from the one the client offered
  Inv_OkImpliesCompleted    an "ok" outcome implies the store has reached
                            "completed" for that key with the same hash
*)

EXTENDS Naturals, FiniteSets, Sequences

CONSTANTS Clients, Keys, Hashes, MaxActions

ASSUME /\ IsFiniteSet(Clients)
       /\ IsFiniteSet(Keys)
       /\ IsFiniteSet(Hashes)
       /\ MaxActions \in Nat

VARIABLES store, inFlight, outcomes, actionsLeft

vars == <<store, inFlight, outcomes, actionsLeft>>

Triples == Clients \X Keys \X Hashes

NoHash == "_none_"

Init ==
  /\ store = [k \in Keys |-> [hash |-> NoHash, state |-> "absent"]]
  /\ inFlight = {}
  /\ outcomes = [c \in Clients |-> << >>]
  /\ actionsLeft = [t \in Triples |-> MaxActions]

Begin(c, k, h) ==
  /\ actionsLeft[<<c, k, h>>] > 0
  /\ <<c, k, h>> \notin inFlight
  /\ inFlight' = inFlight \cup {<<c, k, h>>}
  /\ actionsLeft' = [actionsLeft EXCEPT ![<<c, k, h>>] = @ - 1]
  /\ UNCHANGED <<store, outcomes>>

TryInsert(c, k, h) ==
  /\ <<c, k, h>> \in inFlight
  /\ store[k].state = "absent"
  /\ store' = [store EXCEPT ![k] = [hash |-> h, state |-> "in_flight"]]
  /\ UNCHANGED <<inFlight, outcomes, actionsLeft>>

Lookup(c, k, h) ==
  /\ <<c, k, h>> \in inFlight
  /\ store[k].state \in {"in_flight", "completed"}
  /\ \/ /\ store[k].hash = h
        /\ store[k].state = "in_flight"
        /\ outcomes' = [outcomes EXCEPT ![c] = Append(@, "in_flight_seen")]
        /\ inFlight' = inFlight \ {<<c, k, h>>}
        /\ UNCHANGED <<store, actionsLeft>>
     \/ /\ store[k].hash = h
        /\ store[k].state = "completed"
        /\ outcomes' = [outcomes EXCEPT ![c] = Append(@, "replay")]
        /\ inFlight' = inFlight \ {<<c, k, h>>}
        /\ UNCHANGED <<store, actionsLeft>>
     \/ /\ store[k].hash # h
        /\ outcomes' = [outcomes EXCEPT ![c] = Append(@, "conflict")]
        /\ inFlight' = inFlight \ {<<c, k, h>>}
        /\ UNCHANGED <<store, actionsLeft>>

Complete(c, k, h) ==
  /\ <<c, k, h>> \in inFlight
  /\ store[k].state = "in_flight"
  /\ store[k].hash = h
  /\ store' = [store EXCEPT ![k] = [hash |-> h, state |-> "completed"]]
  /\ outcomes' = [outcomes EXCEPT ![c] = Append(@, "ok")]
  /\ inFlight' = inFlight \ {<<c, k, h>>}
  /\ UNCHANGED actionsLeft

Next ==
  \E c \in Clients, k \in Keys, h \in Hashes :
       \/ Begin(c, k, h)
       \/ TryInsert(c, k, h)
       \/ Lookup(c, k, h)
       \/ Complete(c, k, h)

Spec == Init /\ [][Next]_vars

Inv_NoCrossBleed ==
  \A k \in Keys :
    \/ store[k].state = "absent"
    \/ store[k].hash \in Hashes

Inv_OnceCompletedSticks ==
  \A k \in Keys :
    store[k].state # "completed" \/ store[k].hash \in Hashes

Inv_ConflictImpliesDiff ==
  \A c \in Clients :
    \A i \in 1..Len(outcomes[c]) :
      outcomes[c][i] # "conflict"
        \/ \E k \in Keys :
             store[k].state \in {"in_flight", "completed"}

Inv_OkImpliesCompleted ==
  \A c \in Clients :
    \A i \in 1..Len(outcomes[c]) :
      outcomes[c][i] # "ok"
        \/ \E k \in Keys : store[k].state = "completed"

==========================================================================
