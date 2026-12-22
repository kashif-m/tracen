-- Lean 4.19, kernel reduction only. Codes 0, 1 and 2 denote
-- a clear field, a missing field and a forbidden field respectively.
namespace Tracen

def issue (present enabled selected guard : Bool) : Nat :=
  if present && !enabled then 2
  else if !present && enabled && selected && guard then 1
  else 0

structure Field where
  present : Bool
  enabled : Bool
  selected : Bool
  guard : Bool

def valid (x : Field) : Prop :=
  (x.present = true → x.enabled = true) ∧
  (x.enabled = true → x.selected = true → x.guard = true → x.present = true)

def inspect (x : Field) : Nat :=
  issue x.present x.enabled x.selected x.guard

theorem clear_iff_valid (x : Field) : inspect x = 0 ↔ valid x := by
  rcases x with ⟨p, e, s, g⟩
  cases p <;> cases e <;> cases s <;> cases g <;> simp [inspect, issue, valid]

theorem all_fields (xs : List Field) :
    (xs.map inspect).all (· == 0) = true ↔ ∀ x ∈ xs, valid x := by
  simp [List.all_eq_true, clear_iff_valid]

def positive (flags : List Bool) : Bool :=
  flags.any id

theorem any_positive (flags : List Bool) :
    positive flags = true ↔ ∃ b ∈ flags, b = true := by
  simp [positive, List.any_eq_true]

-- Rust supplies only Boolean inputs and observed results to this checker.
def agrees (p e s g : Bool) (observed : Nat) : Bool :=
  issue p e s g == observed

end Tracen
