import Hyrx.Core.Model
import Hyrx.Core.Delivery

namespace Hyrx
namespace Core

/--
A queue state is well-formed when outstanding delivery tags are injective
and every outstanding tag is strictly below the next allocation counter.

The second clause is a freshness invariant: a future dequeue cannot reuse a
currently outstanding tag. This is a reachable-state contract, not a claim
that every constructible QueueState is valid.
-/
def QueueInvariant (queue : QueueState) : Prop :=
  (∀ first, first ∈ queue.unacked →
    ∀ second, second ∈ queue.unacked →
      first.1 = second.1 → first = second) ∧
  (∀ entry, entry ∈ queue.unacked → entry.1 < queue.nextTag)


/-- Enqueue leaves outstanding deliveries and the allocation counter intact. -/
theorem enqueue_preserves_queue_invariant
    (queue : QueueState) (message : Message)
    (invariant : QueueInvariant queue) :
    QueueInvariant (enqueue queue message) := by
  simpa [QueueInvariant, enqueue] using invariant

/-- Filtering outstanding deliveries preserves tag uniqueness. -/
theorem filtered_unacked_preserves_unique
    (queue : QueueState)
    (unique : ∀ first, first ∈ queue.unacked →
      ∀ second, second ∈ queue.unacked →
        first.1 = second.1 → first = second)
    (predicate : Nat × Message → Bool) :
    ∀ first, first ∈ queue.unacked.filter predicate →
      ∀ second, second ∈ queue.unacked.filter predicate →
        first.1 = second.1 → first = second := by
  intro first first_mem second second_mem same_tag
  have first_original := (List.mem_filter.mp first_mem).1
  have second_original := (List.mem_filter.mp second_mem).1
  exact unique first first_original second second_original same_tag

/-- Filtering outstanding deliveries preserves the counter-freshness bound. -/
theorem filtered_unacked_preserves_counter_bound
    (queue : QueueState)
    (below : ∀ entry, entry ∈ queue.unacked → entry.1 < queue.nextTag)
    (predicate : Nat × Message → Bool) :
    ∀ entry, entry ∈ queue.unacked.filter predicate →
      entry.1 < queue.nextTag := by
  intro entry entry_mem
  exact below entry (List.mem_filter.mp entry_mem |>.1)

/-- Acknowledgement preserves the queue's reachable-state invariant. -/
theorem acknowledge_preserves_queue_invariant
    (queue : QueueState) (tag : Nat)
    (invariant : QueueInvariant queue) :
    QueueInvariant (acknowledge queue tag) := by
  constructor
  · exact filtered_unacked_preserves_unique queue invariant.1
      (fun entry => entry.1 != tag)
  · exact filtered_unacked_preserves_counter_bound queue invariant.2
      (fun entry => entry.1 != tag)

/-- Rejection preserves tag uniqueness and counter freshness after removing
the rejected tag. Requeue changes only the ready sequence. -/
theorem reject_preserves_queue_invariant
    (queue : QueueState) (tag : Nat) (message : Message)
    (shouldRequeue : Bool) (placement : RequeuePlacement)
    (invariant : QueueInvariant queue) :
    QueueInvariant (rejectDelivery queue tag message shouldRequeue placement) := by
  constructor
  · exact filtered_unacked_preserves_unique queue invariant.1
      (fun entry => entry.1 != tag)
  · exact filtered_unacked_preserves_counter_bound queue invariant.2
      (fun entry => entry.1 != tag)

/--
The invariant makes the allocated tag fresh with respect to all outstanding
deliveries. This theorem exposes the fact needed by the dequeue proof.
-/
theorem dequeue_tag_fresh
    (queue : QueueState) (invariant : QueueInvariant queue) :
    queue.nextTag ∉ queue.unacked.map Prod.fst := by
  intro member
  have exists_entry : ∃ entry ∈ queue.unacked, entry.1 = queue.nextTag := by
    simpa [List.mem_map] using member
  obtain ⟨entry, entry_mem, entry_eq⟩ := exists_entry
  have below := invariant.2 entry entry_mem
  omega

/--
Appending the freshly allocated delivery preserves the invariant while
advancing the counter. This is the queue-state part of dequeue's transition.
-/
theorem dequeue_state_preserves_queue_invariant
    (queue : QueueState) (message : Message)
    (invariant : QueueInvariant queue) :
    QueueInvariant
      { queue with
        unacked := queue.unacked ++ [(queue.nextTag, message)]
        nextTag := queue.nextTag + 1 } := by
  constructor
  · intro first first_mem second second_mem same_tag
    have first_cases :
        first ∈ queue.unacked ∨ first = (queue.nextTag, message) := by
      simpa using (List.mem_append.mp first_mem)
    have second_cases :
        second ∈ queue.unacked ∨ second = (queue.nextTag, message) := by
      simpa using (List.mem_append.mp second_mem)
    rcases first_cases with first_old | first_new
    · rcases second_cases with second_old | second_new
      · exact invariant.1 first first_old second second_old same_tag
      · subst second
        have below := invariant.2 first first_old
        simp at same_tag
        omega
    · rcases second_cases with second_old | second_new
      · subst first
        have below := invariant.2 second second_old
        simp at same_tag
        omega
      · subst first
        subst second
        rfl
  · intro entry entry_mem
    have entry_cases :
        entry ∈ queue.unacked ∨ entry = (queue.nextTag, message) := by
      simpa using (List.mem_append.mp entry_mem)
    rcases entry_cases with old | fresh
    · have below := invariant.2 entry old
      omega
    · subst entry
      omega

end Core
end Hyrx
