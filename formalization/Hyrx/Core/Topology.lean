import Hyrx.Core.Model
import Hyrx.Core.Routing

namespace Hyrx
namespace Core

/-- A semantic edge from an exchange to another exchange or a queue. -/
inductive TopologyTarget where
  | exchange (name : String)
  | queue (name : String)
  deriving Repr, DecidableEq

structure TopologyEdge where
  source : String
  target : TopologyTarget
  deriving Repr, DecidableEq

/--
State for bounded exchange-to-exchange expansion. Finsets express visited
exchanges and output destinations as sets, so repeated bindings cannot create
duplicate destination identities in the semantic result.
-/
structure TopologyWalk where
  currentExchange : String
  visitedExchanges : Finset String
  remainingHops : Nat
  destinations : Finset String
  deriving Repr, DecidableEq

def enterExchange (walk : TopologyWalk) (nextExchange : String) :
    Option TopologyWalk :=
  if walk.remainingHops == 0 then
    none
  else if walk.visitedExchanges.contains nextExchange then
    none
  else
    some { walk with
      currentExchange := nextExchange
      visitedExchanges := walk.visitedExchanges.insert nextExchange
      remainingHops := walk.remainingHops - 1 }

def emitQueueDestination (walk : TopologyWalk) (queueName : String) :
    TopologyWalk :=
  { walk with destinations := walk.destinations.insert queueName }

theorem entering_exchange_marks_visited
    (walk : TopologyWalk) (nextExchange : String) (next : TopologyWalk)
    (transition : enterExchange walk nextExchange = some next) :
    nextExchange ∈ next.visitedExchanges := by
  unfold enterExchange at transition
  split at transition
  · simp at transition
  · split at transition
    · simp at transition
    · simp at transition
      subst next
      simp

theorem entering_exchange_decrements_budget
    (walk : TopologyWalk) (nextExchange : String) (next : TopologyWalk)
    (transition : enterExchange walk nextExchange = some next) :
    next.remainingHops + 1 = walk.remainingHops := by
  unfold enterExchange at transition
  split at transition
  · simp at transition
  · split at transition
    · simp at transition
    · simp at transition
      subst next
      omega

theorem visited_exchange_cannot_be_entered
    (walk : TopologyWalk) (nextExchange : String)
    (already_visited : nextExchange ∈ walk.visitedExchanges) :
    enterExchange walk nextExchange = none := by
  unfold enterExchange
  by_cases exhausted : walk.remainingHops == 0
  · simp [exhausted]
  · simp [exhausted, Finset.contains_eq_true.mpr already_visited]

theorem exhausted_walk_cannot_advance
    (walk : TopologyWalk) (nextExchange : String)
    (exhausted : walk.remainingHops = 0) :
    enterExchange walk nextExchange = none := by
  simp [enterExchange, exhausted]

theorem emitted_destination_is_present
    (walk : TopologyWalk) (queueName : String) :
    queueName ∈ (emitQueueDestination walk queueName).destinations := by
  simp [emitQueueDestination]

theorem emitting_existing_destination_is_idempotent
    (walk : TopologyWalk) (queueName : String)
    (already_present : queueName ∈ walk.destinations) :
    (emitQueueDestination walk queueName).destinations =
      walk.destinations := by
  simp [emitQueueDestination, Finset.insert_eq_of_mem already_present]

end Core
end Hyrx
