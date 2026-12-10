//! The per-key Wing and Gong linearizability checker.
//!
//! Docs/ARCHITECTURE.md section 12.6. A history over many keys is
//! linearizable exactly when every per-key sub-history is, and
//! each per-key model is a single optional value, which keeps the
//! model small and exact. The backtracking search memoizes
//! visited (linearized set, dropped set, model state) triples; a
//! revisited triple is pruned immediately. Verdicts are
//! three-valued, and a caller in CI treats Unknown as a failure,
//! never as a pass.

use std::collections::{BTreeMap, BTreeSet};

use crate::history::{Op, OpRecord, OpResult};

/// The checker's verdict for a whole history.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    /// Every per-key sub-history has a legal linearization.
    Linearizable,
    /// Some key's sub-history has none; `prefix_len` is the length
    /// of the shortest prefix (in return order) of that key's
    /// completed operations that is already non-linearizable, and
    /// `witness` contains the exact operations in that failing prefix.
    NotLinearizable {
        /// The offending key.
        key: Vec<u8>,
        /// The minimal offending prefix length for that key.
        prefix_len: usize,
        /// Operations comprising the minimal non-linearizable prefix.
        witness: Vec<OpRecord>,
    },
    /// The step budget was exhausted before a decision.
    Unknown,
}

/// The Wing and Gong checker with a configurable step budget.
#[derive(Debug, Clone)]
pub struct Checker {
    /// The maximum number of search states to visit per key.
    pub step_budget: u64,
    /// The total visited-state count of the most recent check,
    /// recorded so a memoization regression shows as state
    /// explosion rather than only as wall time (invariant L-04).
    pub visited_states: usize,
}

impl Default for Checker {
    fn default() -> Self {
        Self {
            step_budget: 1_000_000,
            visited_states: 0,
        }
    }
}

impl Checker {
    /// A checker with the given per-key step budget.
    #[must_use]
    pub const fn with_budget(step_budget: u64) -> Self {
        Self {
            step_budget,
            visited_states: 0,
        }
    }

    /// Check a whole history, partitioned by key.
    pub fn check(&mut self, history: &[OpRecord]) -> Verdict {
        self.visited_states = 0;
        let mut by_key: BTreeMap<&[u8], Vec<&OpRecord>> = BTreeMap::new();
        for record in history {
            by_key.entry(record.op.key()).or_default().push(record);
        }
        for (key, records) in by_key {
            match self.check_key(&records) {
                KeyVerdict::Linearizable => {}
                KeyVerdict::Unknown => return Verdict::Unknown,
                KeyVerdict::NotLinearizable => {
                    let (prefix_len, witness) = self.minimal_prefix(&records);
                    return Verdict::NotLinearizable {
                        key: key.to_vec(),
                        prefix_len,
                        witness,
                    };
                }
            }
        }
        Verdict::Linearizable
    }

    fn prefix_subset<'a>(records: &[&'a OpRecord], cutoff: u64) -> Vec<&'a OpRecord> {
        records
            .iter()
            .copied()
            .filter(|r| {
                r.return_tick
                    .map_or(r.invoke_tick <= cutoff, |t| t <= cutoff)
            })
            .collect()
    }

    /// Binary-search the shortest prefix of the key's completed
    /// operations (in return-tick order, pending operations with an
    /// invoke inside the prefix included) that is already
    /// non-linearizable, returning `(prefix_len, witness)`.
    fn minimal_prefix(&mut self, records: &[&OpRecord]) -> (usize, Vec<OpRecord>) {
        let mut completed: Vec<&OpRecord> = records
            .iter()
            .copied()
            .filter(|r| r.return_tick.is_some())
            .collect();
        completed.sort_by_key(|r| (r.return_tick, r.id));
        if completed.is_empty() {
            let witness = records.iter().copied().cloned().collect();
            return (0, witness);
        }
        let mut lo = 1usize;
        let mut hi = completed.len();
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let cutoff = completed[mid - 1].return_tick.unwrap_or(u64::MAX);
            let subset = Self::prefix_subset(records, cutoff);
            if self.check_key(&subset) == KeyVerdict::NotLinearizable {
                hi = mid;
            } else {
                lo = mid + 1;
            }
        }
        let cutoff = completed[lo - 1].return_tick.unwrap_or(u64::MAX);
        let witness = Self::prefix_subset(records, cutoff)
            .into_iter()
            .cloned()
            .collect();
        (lo, witness)
    }

    /// Decide one key's sub-history.
    fn check_key(&mut self, records: &[&OpRecord]) -> KeyVerdict {
        let mut sorted: Vec<&OpRecord> = records.to_vec();
        sorted.sort_by_key(|r| (r.invoke_tick, r.id));
        let mut return_order: Vec<(u64, usize)> = sorted
            .iter()
            .enumerate()
            .filter_map(|(idx, r)| r.return_tick.map(|ret| (ret, idx)))
            .collect();
        return_order.sort_unstable();
        let words = sorted.len().div_ceil(64);
        let mut search = Search {
            records: &sorted,
            return_order: &return_order,
            linearized: vec![0_u64; words],
            dropped: vec![0_u64; words],
            visited: BTreeSet::new(),
            budget: self.step_budget,
            spent: 0,
        };
        let outcome = search.step(0, 0, 0, None);
        self.visited_states += search.spent;
        outcome
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum KeyVerdict {
    Linearizable,
    NotLinearizable,
    Unknown,
}

/// The memoized search states: (linearized bitset, dropped bitset,
/// model value) triples already proven to fail from here.
type Visited = BTreeSet<(Vec<u64>, Vec<u64>, Option<Vec<u8>>)>;

struct Search<'a> {
    records: &'a [&'a OpRecord],
    return_order: &'a [(u64, usize)],
    linearized: Vec<u64>,
    dropped: Vec<u64>,
    visited: Visited,
    budget: u64,
    spent: usize,
}

impl Search<'_> {
    #[inline]
    fn is_linearized(&self, i: usize) -> bool {
        (self.linearized[i / 64] & (1_u64 << (i % 64))) != 0
    }

    #[inline]
    fn is_done(&self, i: usize) -> bool {
        ((self.linearized[i / 64] | self.dropped[i / 64]) & (1_u64 << (i % 64))) != 0
    }

    #[inline]
    fn set_linearized(&mut self, i: usize) {
        self.linearized[i / 64] |= 1_u64 << (i % 64);
    }

    #[inline]
    fn clear_linearized(&mut self, i: usize) {
        self.linearized[i / 64] &= !(1_u64 << (i % 64));
    }

    #[inline]
    fn set_dropped(&mut self, i: usize) {
        self.dropped[i / 64] |= 1_u64 << (i % 64);
    }

    #[inline]
    fn clear_dropped(&mut self, i: usize) {
        self.dropped[i / 64] &= !(1_u64 << (i % 64));
    }

    /// Depth-first Wing and Gong search: at each state, any
    /// unlinearized operation whose predecessors are all linearized
    /// (`invoke_tick <= min_ret` among remaining completed operations)
    /// may go next; pending operations may also be dropped.
    fn step(
        &mut self,
        first_remaining: usize,
        ret_cursor: usize,
        done_count: usize,
        model: Option<&[u8]>,
    ) -> KeyVerdict {
        if done_count == self.records.len() {
            return KeyVerdict::Linearizable;
        }
        if self.spent >= usize::try_from(self.budget).unwrap_or(usize::MAX) {
            return KeyVerdict::Unknown;
        }
        if !self.visited.insert((
            self.linearized.clone(),
            self.dropped.clone(),
            model.map(<[u8]>::to_vec),
        )) {
            return KeyVerdict::NotLinearizable;
        }
        self.spent += 1;
        let mut first = first_remaining;
        while first < self.records.len() && self.is_done(first) {
            first += 1;
        }
        let mut rc = ret_cursor;
        while rc < self.return_order.len() && self.is_linearized(self.return_order[rc].1) {
            rc += 1;
        }
        let min_ret = self.return_order.get(rc).map_or(u64::MAX, |&(t, _)| t);
        let mut saw_unknown = false;
        for i in first..self.records.len() {
            let record = self.records[i];
            if record.invoke_tick > min_ret {
                break;
            }
            if self.is_done(i) {
                continue;
            }
            // Try to linearize operation i at this point.
            if let Consistency::Consistent(next_model) = apply(record, model) {
                self.set_linearized(i);
                let outcome = self.step(first, rc, done_count + 1, next_model.as_deref());
                self.clear_linearized(i);
                match outcome {
                    KeyVerdict::Linearizable => return KeyVerdict::Linearizable,
                    KeyVerdict::Unknown => saw_unknown = true,
                    KeyVerdict::NotLinearizable => {}
                }
            }
            // A pending operation may instead never take effect.
            if record.return_tick.is_none() {
                self.set_dropped(i);
                let outcome = self.step(first, rc, done_count + 1, model);
                self.clear_dropped(i);
                match outcome {
                    KeyVerdict::Linearizable => return KeyVerdict::Linearizable,
                    KeyVerdict::Unknown => saw_unknown = true,
                    KeyVerdict::NotLinearizable => {}
                }
            }
        }
        if saw_unknown {
            KeyVerdict::Unknown
        } else {
            KeyVerdict::NotLinearizable
        }
    }
}

/// Whether an operation's recorded result is consistent with
/// linearizing at a point where the model holds a given value,
/// and the model value afterwards when it is.
enum Consistency {
    /// Consistent; the contained value is the next model state.
    Consistent(Option<Vec<u8>>),
    /// The recorded result cannot occur at this point.
    Inconsistent,
}

/// Apply one operation to the per-key model.
fn apply(record: &OpRecord, model: Option<&[u8]>) -> Consistency {
    let current = model.map(<[u8]>::to_vec);
    match &record.result {
        // A rejected operation had no effect; it is consistent at
        // any legal point.
        Some(OpResult::Error(_)) => Consistency::Consistent(current),
        _ => match &record.op {
            Op::Put { value, .. } => match &record.result {
                Some(OpResult::Ack) | None => Consistency::Consistent(Some(value.clone())),
                _ => Consistency::Inconsistent,
            },
            Op::Delete { .. } => match &record.result {
                Some(OpResult::Ack) | None => Consistency::Consistent(None),
                _ => Consistency::Inconsistent,
            },
            Op::Get { .. } => match &record.result {
                Some(OpResult::Value(seen)) => {
                    if seen.as_deref() == model {
                        Consistency::Consistent(current)
                    } else {
                        Consistency::Inconsistent
                    }
                }
                // A pending Get has an unobserved result, so it is
                // consistent wherever it may legally sit.
                None => Consistency::Consistent(current),
                _ => Consistency::Inconsistent,
            },
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history::History;

    #[test]
    fn binary_search_minimal_prefix_finds_exact_counterexample_prefix() {
        let mut hist = History::new();
        let put1 = hist.invoke(
            1,
            10,
            Op::Put {
                key: b"k".to_vec(),
                value: b"1".to_vec(),
            },
        );
        hist.complete(put1, 20, OpResult::Ack);
        let put2 = hist.invoke(
            1,
            30,
            Op::Put {
                key: b"k".to_vec(),
                value: b"2".to_vec(),
            },
        );
        hist.complete(put2, 40, OpResult::Ack);
        let stale_get = hist.invoke(1, 50, Op::Get { key: b"k".to_vec() });
        hist.complete(stale_get, 60, OpResult::Value(Some(b"1".to_vec())));
        // Trailing valid ops do not change minimal prefix length (= 3).
        let fresh_get = hist.invoke(1, 70, Op::Get { key: b"k".to_vec() });
        hist.complete(fresh_get, 80, OpResult::Value(Some(b"2".to_vec())));
        let put3 = hist.invoke(
            1,
            90,
            Op::Put {
                key: b"k".to_vec(),
                value: b"3".to_vec(),
            },
        );
        hist.complete(put3, 100, OpResult::Ack);

        let verdict = Checker::default().check(hist.records());
        match verdict {
            Verdict::NotLinearizable {
                key,
                prefix_len,
                witness,
            } => {
                assert_eq!(key, b"k");
                assert_eq!(prefix_len, 3);
                assert_eq!(witness.len(), 3);
            }
            other => panic!("expected NotLinearizable, got {other:?}"),
        }
    }
}
