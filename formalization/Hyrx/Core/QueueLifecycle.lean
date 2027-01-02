import Hyrx.Core.Model
import Hyrx.Core.Delivery

namespace Hyrx
namespace Core

/-- Purge removes pending messages but leaves claimed deliveries untouched. -/
def purgeReady (queue : QueueState) : QueueState :=
  { queue with ready := [] }

theorem purge_preserves_unacked (queue : QueueState) :
    (purgeReady queue).unacked = queue.unacked := rfl

theorem purge_preserves_delivery_counter (queue : QueueState) :
    (purgeReady queue).nextTag = queue.nextTag := rfl

theorem purge_clears_ready (queue : QueueState) :
    (purgeReady queue).ready = [] := rfl

/-- Queue deletion is a lifecycle transition, distinct from purge. -/
structure QueueLifecycleState where
  queue : QueueState
  deleted : Bool
  deriving Repr, DecidableEq

def deleteQueue (state : QueueLifecycleState) : QueueLifecycleState :=
  { state with
    queue := { state.queue with ready := [], unacked := [] }
    deleted := true }

theorem delete_marks_deleted (state : QueueLifecycleState) :
    (deleteQueue state).deleted = true := rfl

theorem delete_releases_ready (state : QueueLifecycleState) :
    (deleteQueue state).queue.ready = [] := rfl

theorem delete_releases_unacked (state : QueueLifecycleState) :
    (deleteQueue state).queue.unacked = [] := rfl

/-- Drop-head removes only the oldest pending message, never an unacked one. -/
def dropOldestReady (ready : List Message) : List Message :=
  match ready with
  | [] => []
  | _ :: rest => rest

theorem drop_head_empty (ready : List Message) (empty : ready = []) :
    dropOldestReady ready = [] := by
  simp [dropOldestReady, empty]

theorem drop_head_nonempty
    (message : Message) (remaining : List Message) :
    dropOldestReady (message :: remaining) = remaining := rfl

/-- The native Core reject path places a requeued message before the normal ready backlog. -/
def rejectAtHead (queue : QueueState) (tag : Nat) (message : Message) :
    QueueState :=
  rejectDelivery queue tag message true .front

theorem reject_at_head_prepends_ready
    (queue : QueueState) (tag : Nat) (message : Message) :
    (rejectAtHead queue tag message).ready = message :: queue.ready := by
  simp [rejectAtHead, rejectDelivery, reinsert]

theorem reject_at_head_preserves_counter
    (queue : QueueState) (tag : Nat) (message : Message) :
    (rejectAtHead queue tag message).nextTag = queue.nextTag := rfl

/-- A bulk requeue preserves the original delivery order and precedes the
    ready backlog that remained in the queue. -/
def requeueBatchAhead (queue : QueueState) (messages : List Message) : QueueState :=
  { queue with ready := messages ++ queue.ready }

theorem requeue_batch_preserves_order
    (queue : QueueState) (messages : List Message) :
    (requeueBatchAhead queue messages).ready = messages ++ queue.ready := by
  simp [requeueBatchAhead]

end Core
end Hyrx
