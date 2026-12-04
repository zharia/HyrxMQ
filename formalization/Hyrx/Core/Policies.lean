import Hyrx.Core.Model

namespace Hyrx
namespace Core

inductive OverflowPolicy where
  | rejectPublish
  | dropHead
  deriving Repr, DecidableEq

structure QueueLimits where
  capacity : Nat
  maxLength : Nat
  overflow : OverflowPolicy
  deriving Repr, DecidableEq

inductive AdmissionDecision where
  | reject
  | accept
  | acceptAndDropHead
  deriving Repr, DecidableEq

/-- Reference admission policy. Count includes ready and unacknowledged
messages. Drop-head victim selection is a separate transition. -/
def decideAdmission (limits : QueueLimits) (count : Nat) : AdmissionDecision :=
  if count >= limits.capacity then
    .reject
  else if limits.maxLength > 0 && count >= limits.maxLength then
    match limits.overflow with
    | .rejectPublish => .reject
    | .dropHead => .acceptAndDropHead
  else
    .accept

theorem capacity_full_rejects
    (limits : QueueLimits) (count : Nat)
    (full : count >= limits.capacity) :
    decideAdmission limits count = .reject := by
  simp [decideAdmission, full]

theorem reject_publish_at_max_length
    (limits : QueueLimits) (count : Nat)
    (capacity_available : count < limits.capacity)
    (max_enabled : limits.maxLength > 0)
    (at_max : count >= limits.maxLength)
    (policy : limits.overflow = .rejectPublish) :
    decideAdmission limits count = .reject := by
  simp [decideAdmission, Nat.not_le.mpr capacity_available,
    max_enabled, at_max, policy]

theorem drop_head_at_max_length
    (limits : QueueLimits) (count : Nat)
    (capacity_available : count < limits.capacity)
    (max_enabled : limits.maxLength > 0)
    (at_max : count >= limits.maxLength)
    (policy : limits.overflow = .dropHead) :
    decideAdmission limits count = .acceptAndDropHead := by
  simp [decideAdmission, Nat.not_le.mpr capacity_available,
    max_enabled, at_max, policy]

/-- TTL zero disables expiry; otherwise age must reach the TTL. -/
def ttlExpired (enqueueTime now ttl : Nat) : Bool :=
  ttl > 0 && now >= enqueueTime + ttl

theorem zero_ttl_never_expires (enqueueTime now : Nat) :
    ttlExpired enqueueTime now 0 = false := by
  simp [ttlExpired]

theorem ttl_expiry_monotone
    (enqueueTime now later ttl : Nat)
    (ttl_positive : ttl > 0)
    (expired_now : ttlExpired enqueueTime now ttl = true)
    (time_order : now <= later) :
    ttlExpired enqueueTime later ttl = true := by
  simp [ttlExpired, ttl_positive] at expired_now ⊢
  omega

def requeueTimestamp (enqueueTime : Nat) : Nat := enqueueTime

theorem requeue_does_not_reset_age (enqueueTime : Nat) :
    requeueTimestamp enqueueTime = enqueueTime := rfl

end Core
end Hyrx
