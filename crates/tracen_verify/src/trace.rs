//! Bounded, breadth-first comparison with a fresh system per command word.
use std::fmt;

use crate as verify;

/// A preflighted, finite search. The budget counts replayed steps, including prefixes.
pub struct Plan<'a, C> {
    alphabet: &'a [C],
    depth: u32,
    counts: Coverage,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Coverage {
    pub traces: usize,
    pub steps: usize,
}

pub fn plan<C: Eq>(
    alphabet: &[C],
    depth: u32,
    max_steps: usize,
) -> Result<Plan<'_, C>, verify::Error> {
    let distinct = alphabet
        .iter()
        .enumerate()
        .all(|(i, c)| !alphabet[..i].contains(c));
    if depth == 0 || alphabet.is_empty() || !distinct {
        Err(verify::Error::Check(
            "need a nonempty, distinct alphabet and a positive depth".into(),
        ))
    } else {
        let counts = (1..=depth)
            .try_fold(
                Coverage {
                    traces: 0,
                    steps: 0,
                },
                |total, length| {
                    let width = alphabet.len().checked_pow(length)?;
                    let steps = total
                        .steps
                        .checked_add(width.checked_mul(length as usize)?)?;
                    (steps <= max_steps).then_some(Coverage {
                        traces: total.traces.checked_add(width)?,
                        steps,
                    })
                },
            )
            .ok_or_else(|| {
                verify::Error::Check(format!(
                    "trace search overflows or exceeds {max_steps} steps"
                ))
            })?;
        Ok(Plan {
            alphabet,
            depth,
            counts,
        })
    }
}

impl<C: Copy + fmt::Debug> Plan<'_, C> {
    /// The observation type carries both the model state and any observable
    /// effects or errors. Infrastructure failures never count as rejections.
    pub fn run<S: Clone + fmt::Debug + PartialEq, D>(
        self,
        initial: S,
        fresh: impl Fn(usize) -> Result<D, String>,
        predict: impl Fn(&S, C, usize) -> S,
        execute: impl Fn(&mut D, C, usize) -> Result<S, String>,
    ) -> Result<Coverage, verify::Error> {
        let radix = self.alphabet.len();
        let words = (1..=self.depth)
            .flat_map(|length| (0..radix.pow(length)).map(move |ordinal| (length, ordinal)));
        words.enumerate().try_for_each(|(number, (length, ordinal))| {
            let word = (0..length)
                .rev()
                .map(|power| self.alphabet[ordinal / radix.pow(power) % radix])
                .collect::<Vec<_>>();
            let mut driver = fresh(number)
                .map_err(|message| verify::Error::Check(format!("setup {number}: {message}")))?;
            word.iter().enumerate().try_fold(initial.clone(), |before, (step, command)| {
                let prefix = &word[..=step];
                let expected = predict(&before, *command, step);
                let observed = execute(&mut driver, *command, step)
                    .map_err(|reason| verify::Error::Check(format!("trace {prefix:?}: {reason}")))?;
                if expected == observed {
                    Ok(expected)
                } else {
                    Err(verify::Error::Check(format!(
                        "trace {prefix:?} from {before:?}: expected {expected:?}, observed {observed:?}"
                    )))
                }
            }).map(|_| ())
        })?;
        Ok(self.counts)
    }
}

#[cfg(test)]
mod tests;
