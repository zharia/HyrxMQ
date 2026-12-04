import Hyrx.Core.Model
import Hyrx.Core.Delivery
import Hyrx.Core.Invariants

namespace Hyrx
namespace Core

/--
A valid acknowledgement is defined only when the delivery tag is currently
outstanding. Unknown tags are rejected without changing state.
-/
def acknowledgeValid (queue : QueueState) (tag : Nat) : Option QueueState :=
  if h : ∃ entry ∈ queue.unacked, entry.1 = tag then
    some (acknowledge queue tag)
  else
    none

/--
A valid rejection requires the exact tag/message pair to be outstanding.
This prevents a caller from rejecting a different message under a valid tag.
-/
def rejectValid (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement) : Option QueueState :=
  if h : CanReject queue tag message then
    some (rejectDelivery queue tag message shouldRequeue placement)
  else
    none

/-- The raw acknowledgement filter retains exactly nonmatching entries. -/
theorem acknowledge_unacked_characterization
    (queue : QueueState) (tag : Nat) (entry : Nat × Message) :
    entry ∈ (acknowledge queue tag).unacked ↔
      entry ∈ queue.unacked ∧ entry.1 ≠ tag := by
  simp [acknowledge, List.mem_filter]

/-- Acknowledgement removes every occurrence of its tag from the resulting state. -/
theorem acknowledge_removes_tag
    (queue : QueueState) (tag : Nat) (entry : Nat × Message)
    (membership : entry ∈ (acknowledge queue tag).unacked) :
    entry.1 ≠ tag :=
  (acknowledge_unacked_characterization queue tag entry).mp membership |>.2

/-- Every nonmatching outstanding entry survives acknowledgement. -/
theorem acknowledge_preserves_other_entry
    (queue : QueueState) (tag : Nat) (entry : Nat × Message)
    (membership : entry ∈ queue.unacked) (different : entry.1 ≠ tag) :
    entry ∈ (acknowledge queue tag).unacked :=
  (acknowledge_unacked_characterization queue tag entry).mpr
    ⟨membership, different⟩

/-- The successful acknowledgement result is exactly the specified transition. -/
theorem acknowledgeValid_success
    (queue : QueueState) (tag : Nat)
    (present : ∃ entry ∈ queue.unacked, entry.1 = tag) :
    acknowledgeValid queue tag = some (acknowledge queue tag) := by
  simp [acknowledgeValid, present]

/-- An unknown delivery tag yields no acknowledgement transition. -/
theorem acknowledgeValid_unknown
    (queue : QueueState) (tag : Nat)
    (absent : ¬ ∃ entry ∈ queue.unacked, entry.1 = tag) :
    acknowledgeValid queue tag = none := by
  simp [acknowledgeValid, absent]

/--
Under QueueInvariant, at most one outstanding entry carries a given tag.
Together with the presence premise, this characterises a valid acknowledgement
as removing exactly one outstanding delivery.
-/
theorem acknowledge_tag_unique
    (queue : QueueState) (tag : Nat)
    (invariant : QueueInvariant queue)
    (first : Nat × Message) (first_mem : first ∈ queue.unacked)
    (first_tag : first.1 = tag)
    (second : Nat × Message) (second_mem : second ∈ queue.unacked)
    (second_tag : second.1 = tag) :
    first = second := by
  exact invariant.1 first first_mem second second_mem (by omega)

/-- A valid rejection result is exactly the specified rejection transition. -/
theorem rejectValid_success
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (valid : CanReject queue tag message) :
    rejectValid queue tag message shouldRequeue placement =
      some (rejectDelivery queue tag message shouldRequeue placement) := by
  simp [rejectValid, valid]

/-- A mismatched or unknown tag/message pair yields no rejection transition. -/
theorem rejectValid_invalid
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (invalid : ¬ CanReject queue tag message) :
    rejectValid queue tag message shouldRequeue placement = none := by
  simp [rejectValid, invalid]

/-- Rejection retains exactly the outstanding entries with other tags. -/
theorem reject_unacked_characterization
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (entry : Nat × Message) :
    entry ∈ (rejectDelivery queue tag message shouldRequeue placement).unacked ↔
      entry ∈ queue.unacked ∧ entry.1 ≠ tag := by
  simp [rejectDelivery, List.mem_filter]

/-- Valid rejection removes the target tag from outstanding ownership. -/
theorem reject_removes_tag
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (entry : Nat × Message)
    (membership :
      entry ∈ (rejectDelivery queue tag message shouldRequeue placement).unacked) :
    entry.1 ≠ tag :=
  (reject_unacked_characterization queue tag message shouldRequeue placement entry).mp
    membership |>.2

/-- Rejection preserves every outstanding entry whose tag is not the target. -/
theorem reject_preserves_other_entry
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (entry : Nat × Message) (membership : entry ∈ queue.unacked)
    (different : entry.1 ≠ tag) :
    entry ∈ (rejectDelivery queue tag message shouldRequeue placement).unacked :=
  (reject_unacked_characterization queue tag message shouldRequeue placement entry).mpr
    ⟨membership, different⟩

/--
Under QueueInvariant, the valid tag/message pair is the unique outstanding
entry with that tag. This rules out collateral removal by the tag filter.
-/
theorem reject_target_unique
    (queue : QueueState) (tag : Nat) (message : Message)
    (invariant : QueueInvariant queue)
    (target_mem : (tag, message) ∈ queue.unacked)
    (entry : Nat × Message) (entry_mem : entry ∈ queue.unacked)
    (entry_tag : entry.1 = tag) :
    entry = (tag, message) := by
  have same := invariant.1 entry entry_mem (tag, message) target_mem (by omega)
  exact same

/-- A successful acknowledgement leaves the ready sequence unchanged. -/
theorem acknowledgeValid_success_preserves_ready
    (queue : QueueState) (tag : Nat)
    (present : ∃ entry ∈ queue.unacked, entry.1 = tag) :
    (acknowledgeValid queue tag).map QueueState.ready = some queue.ready := by
  simp [acknowledgeValid_success queue tag present, acknowledge]

/-- A successful acknowledgement leaves the delivery-tag allocator unchanged. -/
theorem acknowledgeValid_success_preserves_nextTag
    (queue : QueueState) (tag : Nat)
    (present : ∃ entry ∈ queue.unacked, entry.1 = tag) :
    (acknowledgeValid queue tag).map QueueState.nextTag = some queue.nextTag := by
  simp [acknowledgeValid_success queue tag present, acknowledge]

/-- A valid acknowledgement's resulting queue remains well-formed. -/
theorem acknowledgeValid_success_preserves_invariant
    (queue : QueueState) (tag : Nat)
    (present : ∃ entry ∈ queue.unacked, entry.1 = tag)
    (invariant : QueueInvariant queue) :
    QueueInvariant (acknowledge queue tag) :=
  acknowledge_preserves_queue_invariant queue tag invariant

/-- A successful rejection changes ready state only according to its requeue policy. -/
theorem rejectValid_success_ready
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (valid : CanReject queue tag message) :
    (rejectValid queue tag message shouldRequeue placement).map QueueState.ready =
      some (if shouldRequeue then reinsert queue.ready message placement else queue.ready) := by
  simp [rejectValid_success queue tag message shouldRequeue placement valid,
    rejectDelivery]

/-- A successful rejection leaves the tag allocator unchanged. -/
theorem rejectValid_success_preserves_nextTag
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (valid : CanReject queue tag message) :
    (rejectValid queue tag message shouldRequeue placement).map QueueState.nextTag =
      some queue.nextTag := by
  simp [rejectValid_success queue tag message shouldRequeue placement valid,
    rejectDelivery]

/-- A valid rejection's resulting queue remains well-formed. -/
theorem rejectValid_success_preserves_invariant
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (valid : CanReject queue tag message)
    (invariant : QueueInvariant queue) :
    QueueInvariant (rejectDelivery queue tag message shouldRequeue placement) :=
  reject_preserves_queue_invariant queue tag message shouldRequeue placement invariant

/--
The rejection target is absent after a valid rejection. The uniqueness
invariant is what makes this a single-delivery removal rather than a
many-entry tag filter.
-/
theorem rejectValid_success_target_absent
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (valid : CanReject queue tag message)
    (invariant : QueueInvariant queue) :
    (tag, message) ∉
      (rejectDelivery queue tag message shouldRequeue placement).unacked := by
  intro membership
  have different := reject_removes_tag queue tag message shouldRequeue placement
    (tag, message) membership
  exact different rfl

end Core
end Hyrx
