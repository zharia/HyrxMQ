import Hyrx.Core.Model

namespace Hyrx
namespace Core

/-- Abstract consumer demand state. Prefetch zero means unlimited. -/
structure ConsumerState where
  prefetch : Nat
  activeDeliveries : Nat
  deriving Repr, DecidableEq

def consumerCanReceive (consumer : ConsumerState) : Bool :=
  consumer.prefetch == 0 ||
    consumer.activeDeliveries < consumer.prefetch

def recordConsumerDelivery (consumer : ConsumerState) :
    Option ConsumerState :=
  if consumerCanReceive consumer then
    some { consumer with activeDeliveries := consumer.activeDeliveries + 1 }
  else
    none

/-- Resolve one active delivery; clamp at zero as the implementation does. -/
def recordConsumerResolution (consumer : ConsumerState) : ConsumerState :=
  { consumer with activeDeliveries := consumer.activeDeliveries - 1 }

def ConsumerBound (consumer : ConsumerState) : Prop :=
  consumer.prefetch = 0 ∨
    consumer.activeDeliveries ≤ consumer.prefetch

theorem consumer_delivery_respects_prefetch
    (consumer : ConsumerState)
    (bound : ConsumerBound consumer) :
    ConsumerBound (recordConsumerDelivery consumer) := by
  unfold recordConsumerDelivery
  split
  · simp
    unfold ConsumerBound at bound ⊢
    simp [consumerCanReceive] at *
    split at bound
    · exact Or.inl (by omega)
    · split
      · exact Or.inl (by omega)
      · exact Or.inr (by omega)
  · simp

theorem consumer_resolution_preserves_prefetch_bound
    (consumer : ConsumerState)
    (bound : ConsumerBound consumer) :
    ConsumerBound (recordConsumerResolution consumer) := by
  unfold ConsumerBound at bound ⊢
  rcases bound with unlimited | finite
  · exact Or.inl unlimited
  · exact Or.inr (by omega)

theorem finite_prefetch_blocks_at_limit
    (consumer : ConsumerState)
    (finite : consumer.prefetch > 0)
    (at_limit : consumer.activeDeliveries >= consumer.prefetch) :
    consumerCanReceive consumer = false := by
  simp [consumerCanReceive, Nat.ne_of_gt finite, Nat.not_lt.mpr at_limit]

theorem unlimited_prefetch_always_allows
    (consumer : ConsumerState)
    (unlimited : consumer.prefetch = 0) :
    consumerCanReceive consumer = true := by
  simp [consumerCanReceive, unlimited]

end Core
end Hyrx
