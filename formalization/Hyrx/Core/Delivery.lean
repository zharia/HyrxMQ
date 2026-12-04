import Hyrx.Core.Model

namespace Hyrx
namespace Core

inductive RequeuePlacement where
  | front
  | back
  deriving Repr, DecidableEq

def reinsert (ready : List Message) (message : Message)
    (placement : RequeuePlacement) : List Message :=
  match placement with
  | .front => message :: ready
  | .back => ready ++ [message]

def CanReject (queue : QueueState) (tag : Nat) (message : Message) : Prop :=
  (tag, message) ∈ queue.unacked

def rejectDelivery (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement) : QueueState :=
  { queue with
    ready :=
      if shouldRequeue then reinsert queue.ready message placement
      else queue.ready
    unacked := queue.unacked.filter fun entry => entry.1 != tag }

theorem reject_without_requeue_preserves_ready
    (queue : QueueState) (tag : Nat) (message : Message)
    (placement : RequeuePlacement) :
    (rejectDelivery queue tag message false placement).ready = queue.ready := by
  simp [rejectDelivery]

theorem reject_requeue_front
    (queue : QueueState) (tag : Nat) (message : Message) :
    (rejectDelivery queue tag message true .front).ready =
      message :: queue.ready := by
  simp [rejectDelivery, reinsert]

theorem reject_requeue_back
    (queue : QueueState) (tag : Nat) (message : Message) :
    (rejectDelivery queue tag message true .back).ready =
      queue.ready ++ [message] := by
  simp [rejectDelivery, reinsert]

theorem reject_preserves_next_tag
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement) :
    (rejectDelivery queue tag message shouldRequeue placement).nextTag =
      queue.nextTag := by
  rfl

theorem dequeue_uses_next_tag
    (queue : QueueState) (message : Message) (remaining : List Message)
    (head_eq : queue.ready = message :: remaining) :
    (dequeue queue).map (fun result => result.1.tag) = some queue.nextTag := by
  simp [dequeue, head_eq]

theorem dequeue_increments_next_tag
    (queue : QueueState) (message : Message) (remaining : List Message)
    (head_eq : queue.ready = message :: remaining) :
    (dequeue queue).map (fun result => result.2.nextTag) =
      some (queue.nextTag + 1) := by
  simp [dequeue, head_eq]

end Core
end Hyrx
