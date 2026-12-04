import Hyrx.Core.Model

namespace Hyrx
namespace Core

/-- Semantic outcome of a durable message journal lifecycle. -/
structure JournalMessageState where
  sequence : Nat
  redeliveryCount : Nat
  resolved : Bool
  deriving Repr, DecidableEq

inductive JournalResolution where
  | acknowledge
  | redeliver
  | remove
  deriving Repr, DecidableEq

/--
ACK and REMOVE are terminal; REDELIVER records a redelivery without resolving
the message. A terminal identity is absorbing, so stale later tombstones
cannot revive it.
-/
def applyJournalResolution
    (state : JournalMessageState)
    (resolution : JournalResolution) : JournalMessageState :=
  if state.resolved then
    state
  else
    match resolution with
    | .acknowledge => { state with resolved := true }
    | .redeliver =>
        { state with redeliveryCount := state.redeliveryCount + 1 }
    | .remove => { state with resolved := true }

def journalMessageRecoverable (state : JournalMessageState) : Bool :=
  !state.resolved

theorem resolved_state_is_absorbing
    (state : JournalMessageState)
    (already_resolved : state.resolved = true)
    (resolution : JournalResolution) :
    applyJournalResolution state resolution = state := by
  simp [applyJournalResolution, already_resolved]

theorem acknowledgement_is_terminal
    (state : JournalMessageState)
    (unresolved : state.resolved = false) :
    (applyJournalResolution state .acknowledge).resolved = true := by
  simp [applyJournalResolution, unresolved]

theorem removal_is_terminal
    (state : JournalMessageState)
    (unresolved : state.resolved = false) :
    (applyJournalResolution state .remove).resolved = true := by
  simp [applyJournalResolution, unresolved]

theorem redelivery_preserves_recoverability
    (state : JournalMessageState)
    (unresolved : state.resolved = false) :
    (applyJournalResolution state .redeliver).resolved = false := by
  simp [applyJournalResolution, unresolved]

theorem acknowledgement_cannot_be_recovered
    (state : JournalMessageState)
    (unresolved : state.resolved = false) :
    journalMessageRecoverable
      (applyJournalResolution state .acknowledge) = false := by
  simp [journalMessageRecoverable, applyJournalResolution, unresolved]

theorem redelivery_increments_counter
    (state : JournalMessageState)
    (unresolved : state.resolved = false) :
    (applyJournalResolution state .redeliver).redeliveryCount =
      state.redeliveryCount + 1 := by
  simp [applyJournalResolution, unresolved]

end Core
end Hyrx
