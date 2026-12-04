import Hyrx.Core.Model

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

end Core
end Hyrx
