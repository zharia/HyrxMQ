import Std

/-!
# Hyrx Core semantic model

This module defines a small, executable mathematical model of selected Hyrx
Core semantics. It is deliberately independent of Mojo implementation details,
AMQP frames, transports, operating-system resources, and broker lifecycle.

The model is a specification artefact. It is not, by itself, a refinement proof
of the Mojo implementation.
-/

namespace Hyrx
namespace Core

/-- Abstract message identity. The implementation currently uses UInt64;
    the model uses Nat so identity semantics are not conflated with finite-width
    allocation and wraparound policy. -/
abbrev MessageId := Nat

/-- Canonical semantic message value. -/
structure Message where
  id : MessageId
  payload : List UInt8
  routingKey : String
  headers : List (String × String)
  deriving Repr, DecidableEq

/-- A binding associates a routing key with a logical destination. -/
structure Binding where
  destination : String
  routingKey : String
  deriving Repr, DecidableEq

/-- Initial exact-key matching. Topic, fanout, headers and alternate-exchange
    semantics are separate extensions, not implied by this definition. -/
def bindingMatches (message : Message) (binding : Binding) : Bool :=
  message.routingKey == binding.routingKey

/-- Matching bindings, preserving binding-list order. -/
def matchingBindings (message : Message) (bindings : List Binding) : List Binding :=
  bindings.filter (bindingMatches message)

/-- A routed copy records its logical destination and complete message. -/
structure RoutedMessage where
  destination : String
  message : Message
  deriving Repr, DecidableEq

/-- Reference routing semantics: one copy per matching binding.
    Destination deduplication is a separate refinement obligation. -/
def route (message : Message) (bindings : List Binding) : List RoutedMessage :=
  (matchingBindings message bindings).map fun binding =>
    { destination := binding.destination, message := message }

/-- Routing preserves canonical message identity in every routed copy. -/
theorem route_preserves_message_identity
    (message : Message) (bindings : List Binding) :
    ∀ routed ∈ route message bindings, routed.message.id = message.id := by
  intro routed _membership
  rfl

/-- Routing preserves the complete source message value. -/
theorem route_preserves_message_value
    (message : Message) (bindings : List Binding) :
    ∀ routed ∈ route message bindings, routed.message = message := by
  intro routed _membership
  rfl

/-- A delivery token is distinct from the message it identifies. -/
structure Delivery where
  tag : Nat
  messageId : MessageId
  deriving Repr, DecidableEq

/-- Abstract queue state. Ready messages are in FIFO order; unacked entries
    record messages still owned by the queue but claimed by delivery tags. -/
structure QueueState where
  ready : List Message
  unacked : List (Nat × Message)
  nextTag : Nat
  deriving Repr, DecidableEq

/-- Empty queue with the first delivery tag set to zero. -/
def emptyQueue : QueueState :=
  { ready := [], unacked := [], nextTag := 0 }

/-- Append a message to the tail of the ready sequence. -/
def enqueue (queue : QueueState) (message : Message) : QueueState :=
  { queue with ready := queue.ready ++ [message] }

/-- Dequeue the head message, move it into the unacked collection, and
    allocate the next delivery tag. -/
def dequeue (queue : QueueState) : Option (Delivery × QueueState) :=
  match queue.ready with
  | [] => none
  | message :: remaining =>
      let tag := queue.nextTag
      let nextQueue : QueueState :=
        { queue with
          ready := remaining
          unacked := queue.unacked ++ [(tag, message)]
          nextTag := tag + 1 }
      some ({ tag := tag, messageId := message.id }, nextQueue)

/-- Acknowledge a delivery tag by removing its unacked entry.
    Unknown tags leave the queue unchanged. -/
def acknowledge (queue : QueueState) (tag : Nat) : QueueState :=
  { queue with
    unacked := queue.unacked.filter fun entry => entry.1 != tag }

/-- Enqueue increases ready depth by exactly one. -/
theorem enqueue_increases_ready_depth
    (queue : QueueState) (message : Message) :
    (enqueue queue message).ready.length = queue.ready.length + 1 := by
  simp [enqueue]

/-- Dequeue returns the message at the head of the FIFO ready sequence. -/
theorem dequeue_returns_fifo_head
    (queue : QueueState) (message : Message) (remaining : List Message)
    (head_eq : queue.ready = message :: remaining) :
    (dequeue queue).map (fun result => result.1.messageId) = some message.id := by
  simp [dequeue, head_eq]

/-- Dequeue records the FIFO head under the allocated delivery tag. -/
theorem dequeue_records_fifo_head
    (queue : QueueState) (message : Message) (remaining : List Message)
    (head_eq : queue.ready = message :: remaining) :
    (dequeue queue).map (fun result => result.2.unacked) =
      some (queue.unacked ++ [(queue.nextTag, message)]) := by
  simp [dequeue, head_eq]

/-- Acknowledgement does not alter ready messages. -/
theorem acknowledge_preserves_ready
    (queue : QueueState) (tag : Nat) :
    (acknowledge queue tag).ready = queue.ready := by
  rfl

/-- Acknowledgement does not alter the next delivery-tag counter. -/
theorem acknowledge_preserves_next_tag
    (queue : QueueState) (tag : Nat) :
    (acknowledge queue tag).nextTag = queue.nextTag := by
  rfl

end Core
end Hyrx
