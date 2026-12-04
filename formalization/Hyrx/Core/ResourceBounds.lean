import Hyrx.Core.Model

namespace Hyrx
namespace Core

/-- Abstract accounting for the bounded pooled-buffer subset. -/
structure BufferPoolState where
  maxPooled : Nat
  created : Nat
  inUse : Nat
  deriving Repr, DecidableEq

def PoolInvariant (pool : BufferPoolState) : Prop :=
  pool.inUse ≤ pool.created ∧ pool.created ≤ pool.maxPooled

inductive PoolAcquireResult where
  | pooled
  | directFallback
  deriving Repr, DecidableEq

/-- Acquire reuses/creates a pooled buffer if the configured bound permits;
otherwise it falls back to an ordinary direct allocation. -/
def acquirePoolBuffer (pool : BufferPoolState) :
    PoolAcquireResult × BufferPoolState :=
  if pool.created < pool.maxPooled then
    (.pooled, { pool with
      created := pool.created + 1
      inUse := pool.inUse + 1 })
  else
    (.directFallback, pool)

def releasePoolBuffer (pool : BufferPoolState) (wasPooled : Bool) :
    BufferPoolState :=
  if wasPooled then
    { pool with inUse := pool.inUse - 1 }
  else
    pool

theorem pool_acquire_preserves_bound
    (pool : BufferPoolState)
    (invariant : PoolInvariant pool) :
    PoolInvariant (acquirePoolBuffer pool).2 := by
  unfold PoolInvariant at invariant ⊢
  unfold acquirePoolBuffer
  split
  · simp
    constructor
    · omega
    · omega
  · simp
    exact invariant

theorem pool_release_preserves_bound
    (pool : BufferPoolState)
    (invariant : PoolInvariant pool)
    (pooled : Bool) :
    PoolInvariant (releasePoolBuffer pool pooled) := by
  unfold PoolInvariant at invariant ⊢
  unfold releasePoolBuffer
  split
  · simp
    exact ⟨by omega, invariant.2⟩
  · simp
    exact invariant

theorem pool_never_creates_above_bound
    (pool : BufferPoolState)
    (invariant : PoolInvariant pool) :
    (acquirePoolBuffer pool).2.created ≤ pool.maxPooled := by
  exact (pool_acquire_preserves_bound pool invariant).2

end Core
end Hyrx
