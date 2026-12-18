//! Requests that ended with nothing more to explore, remembered so
//! that the same request sent again soon is not planned again.
//!
//! A request whose response says more_to_explore_now = false ended
//! where the next identical one would start: the next plan would be
//! the same plan.  A caller on a timer sends it again anyway, and
//! every repeat costs the solver a full search for the same result.
//! The table keeps one entry per such request.  While an entry is
//! younger than the repeat wait and the request's channels hold the
//! balances they had, the same request is answered at once.
//!
//! One entry per request, not only the latest: a caller alternates
//! between its requests, so the one just answered is seldom the one
//! that comes next.  Each entry runs on its own clock.  What other
//! requests record in the meantime does not end it; a balance that
//! moves on one of its own channels does.

use std::collections::HashMap;

use crate::spec::ChanSpec;

/// A channel's balance counts as moved once it differs by this share
/// of the channel's capacity.
const MOVED_SHARE_PERCENT: u128 = 1;

/// The most requests remembered at once.  A caller that never sends
/// the same request twice would otherwise add an entry per request
/// until the entries age out.
const MAX_ENTRIES: usize = 1_000;

/// Everything about a request that shapes its plans.  The label is
/// left out: it names a request and changes nothing about it.  The
/// round cap and the part wait are left out too: a request that
/// ended with nothing to explore did not end because of them.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RequestKey {
    sources: Vec<(String, Option<u64>)>,
    destinations: Vec<(String, Option<u64>)>,
    amount_msat: u64,
    maxfee_ppm: Option<u64>,
    maxfee_msat: Option<u64>,
    maxparts: Option<u32>,
    min_probability_percent: Option<u64>,
}

impl RequestKey {
    /// The channel lists are sorted, so the order a caller names them
    /// in makes no difference.
    pub fn new(
        sources: &[ChanSpec],
        destinations: &[ChanSpec],
        amount_msat: u64,
        maxfee_ppm: Option<u64>,
        maxfee_msat: Option<u64>,
        maxparts: Option<u32>,
        min_probability_percent: Option<u64>,
    ) -> Self {
        let sorted = |specs: &[ChanSpec]| {
            let mut v: Vec<(String, Option<u64>)> =
                specs.iter().map(|s| (s.scid.clone(), s.max_msat)).collect();
            v.sort();
            v
        };
        RequestKey {
            sources: sorted(sources),
            destinations: sorted(destinations),
            amount_msat,
            maxfee_ppm,
            maxfee_msat,
            maxparts,
            min_probability_percent,
        }
    }
}

/// What one of a request's channels could move when the request
/// started: spendable for a source, receivable for a destination.
/// None when the channel was not usable.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Balance {
    pub scid: String,
    pub msat: Option<u64>,
    pub capacity_msat: u64,
}

/// Whether a channel's balance differs by at least the moved share
/// of its capacity, or the channel became usable or stopped being so.
fn moved(then: &Balance, now: &Balance) -> bool {
    match (then.msat, now.msat) {
        (Some(a), Some(b)) => {
            let diff = u128::from(a.abs_diff(b));
            diff > 0 && diff * 100 >= u128::from(now.capacity_msat) * MOVED_SHARE_PERCENT
        }
        (None, None) => false,
        _ => true,
    }
}

/// Whether any channel moved between two readings of the same
/// request's channels.  Readings that do not line up count as moved.
fn any_moved(then: &[Balance], now: &[Balance]) -> bool {
    then.len() != now.len()
        || then
            .iter()
            .zip(now)
            .any(|(a, b)| a.scid != b.scid || moved(a, b))
}

struct Entry {
    /// When the remembered request ended, in seconds.
    ended_at: u64,
    /// The balances it started from.
    balances: Vec<Balance>,
}

/// The remembered requests.
#[derive(Default)]
pub struct Repeats {
    entries: HashMap<RequestKey, Entry>,
    skipped: u64,
}

impl Repeats {
    /// How long ago the same request ended with nothing more to
    /// explore, when that answer still stands: the entry is younger
    /// than `wait_secs` and no channel of the request has moved.  An
    /// entry whose channels moved is dropped; one that is only too
    /// old for this caller's wait stays for the others.
    pub fn standing_age(
        &mut self,
        key: &RequestKey,
        now: u64,
        wait_secs: u64,
        balances: &[Balance],
    ) -> Option<u64> {
        let entry = self.entries.get(key)?;
        if any_moved(&entry.balances, balances) {
            self.entries.remove(key);
            return None;
        }
        let age = now.saturating_sub(entry.ended_at);
        if age >= wait_secs {
            return None;
        }
        self.skipped += 1;
        Some(age)
    }

    /// Remember a request that just ended with nothing more to
    /// explore, with the balances it started from.  Entries older
    /// than `max_age_secs` are dropped on the way, and the oldest
    /// one when the table is full.
    pub fn remember(
        &mut self,
        key: RequestKey,
        now: u64,
        balances: Vec<Balance>,
        max_age_secs: u64,
    ) {
        self.entries
            .retain(|_, e| now.saturating_sub(e.ended_at) < max_age_secs);
        if self.entries.len() >= MAX_ENTRIES && !self.entries.contains_key(&key) {
            let oldest = self
                .entries
                .iter()
                .min_by_key(|(_, e)| e.ended_at)
                .map(|(k, _)| k.clone());
            if let Some(oldest) = oldest {
                self.entries.remove(&oldest);
            }
        }
        self.entries.insert(
            key,
            Entry {
                ended_at: now,
                balances,
            },
        );
    }

    /// A request that ran and left something to explore is no longer
    /// remembered.
    pub fn forget(&mut self, key: &RequestKey) {
        self.entries.remove(key);
    }

    /// Drop every entry: an option changed, or the persistent layer
    /// was created anew, so earlier answers no longer stand.
    pub fn clear(&mut self) {
        self.entries.clear();
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Requests answered from the table since the plugin started.
    pub fn skipped(&self) -> u64 {
        self.skipped
    }
}

#[cfg(test)]
mod tests {
    use super::{any_moved, moved, Balance, Repeats, RequestKey, MAX_ENTRIES};
    use crate::spec::ChanSpec;

    fn spec(scid: &str, max_msat: Option<u64>) -> ChanSpec {
        ChanSpec {
            scid: scid.to_owned(),
            max_msat,
        }
    }

    fn key(sources: &[ChanSpec], amount_msat: u64, maxfee_ppm: u64) -> RequestKey {
        RequestKey::new(
            sources,
            &[spec("9x9x9", None)],
            amount_msat,
            Some(maxfee_ppm),
            None,
            None,
            None,
        )
    }

    fn balance(scid: &str, msat: Option<u64>) -> Balance {
        Balance {
            scid: scid.to_owned(),
            msat,
            capacity_msat: 1_000_000,
        }
    }

    #[test]
    fn key_ignores_the_order_of_the_channels() {
        let a = [spec("1x1x1", Some(5)), spec("2x2x2", None)];
        let b = [spec("2x2x2", None), spec("1x1x1", Some(5))];
        assert_eq!(key(&a, 100, 10), key(&b, 100, 10));
    }

    #[test]
    fn key_differs_with_anything_that_shapes_the_plan() {
        let a = [spec("1x1x1", Some(5)), spec("2x2x2", None)];
        let base = key(&a, 100, 10);
        assert_ne!(base, key(&a, 101, 10));
        assert_ne!(base, key(&a, 100, 11));
        assert_ne!(base, key(&a[..1], 100, 10));
        let capped = [spec("1x1x1", Some(6)), spec("2x2x2", None)];
        assert_ne!(base, key(&capped, 100, 10));
    }

    // One percent of the capacity is the step that counts.
    #[test]
    fn balance_moves_at_one_percent_of_capacity() {
        let then = balance("1x1x1", Some(500_000));
        assert!(!moved(&then, &balance("1x1x1", Some(500_000))));
        assert!(!moved(&then, &balance("1x1x1", Some(509_999))));
        assert!(moved(&then, &balance("1x1x1", Some(510_000))));
        assert!(moved(&then, &balance("1x1x1", Some(490_000))));
    }

    #[test]
    fn a_channel_that_comes_or_goes_has_moved() {
        let usable = balance("1x1x1", Some(0));
        let gone = balance("1x1x1", None);
        assert!(moved(&usable, &gone));
        assert!(moved(&gone, &usable));
        assert!(!moved(&gone, &gone));
    }

    #[test]
    fn readings_that_do_not_line_up_have_moved() {
        let a = [balance("1x1x1", Some(1)), balance("2x2x2", Some(1))];
        assert!(!any_moved(&a, &a));
        assert!(any_moved(&a, &a[..1]));
        let other = [balance("1x1x1", Some(1)), balance("3x3x3", Some(1))];
        assert!(any_moved(&a, &other));
    }

    #[test]
    fn a_remembered_request_stands_until_the_wait_ends() {
        let mut repeats = Repeats::default();
        let k = key(&[spec("1x1x1", None)], 100, 10);
        let balances = vec![balance("1x1x1", Some(500_000))];
        assert_eq!(repeats.standing_age(&k, 1_000, 1_800, &balances), None);
        repeats.remember(k.clone(), 1_000, balances.clone(), 21_600);
        assert_eq!(repeats.standing_age(&k, 1_060, 1_800, &balances), Some(60));
        assert_eq!(
            repeats.standing_age(&k, 2_799, 1_800, &balances),
            Some(1_799)
        );
        assert_eq!(repeats.standing_age(&k, 2_800, 1_800, &balances), None);
        assert_eq!(repeats.skipped(), 2);
        // Too old for one caller's wait, still standing for a longer one.
        assert_eq!(
            repeats.standing_age(&k, 2_800, 3_600, &balances),
            Some(1_800)
        );
        // A wait of 0 never skips.
        assert_eq!(repeats.standing_age(&k, 1_000, 0, &balances), None);
    }

    // Requests alternate: each keeps its own entry.
    #[test]
    fn each_request_has_its_own_entry() {
        let mut repeats = Repeats::default();
        let a = key(&[spec("1x1x1", None)], 100, 10);
        let b = key(&[spec("1x1x1", None)], 100, 20);
        let balances = vec![balance("1x1x1", Some(500_000))];
        repeats.remember(a.clone(), 1_000, balances.clone(), 21_600);
        repeats.remember(b.clone(), 1_100, balances.clone(), 21_600);
        assert_eq!(repeats.len(), 2);
        assert_eq!(repeats.standing_age(&a, 1_200, 1_800, &balances), Some(200));
        assert_eq!(repeats.standing_age(&b, 1_200, 1_800, &balances), Some(100));
    }

    #[test]
    fn a_moved_balance_ends_the_entry() {
        let mut repeats = Repeats::default();
        let k = key(&[spec("1x1x1", None)], 100, 10);
        repeats.remember(
            k.clone(),
            1_000,
            vec![balance("1x1x1", Some(500_000))],
            21_600,
        );
        let now = [balance("1x1x1", Some(520_000))];
        assert_eq!(repeats.standing_age(&k, 1_060, 1_800, &now), None);
        assert_eq!(repeats.len(), 0);
        assert_eq!(repeats.skipped(), 0);
    }

    #[test]
    fn forgetting_and_aging_drop_entries() {
        let mut repeats = Repeats::default();
        let a = key(&[spec("1x1x1", None)], 100, 10);
        let b = key(&[spec("1x1x1", None)], 100, 20);
        let balances = vec![balance("1x1x1", Some(500_000))];
        repeats.remember(a.clone(), 1_000, balances.clone(), 21_600);
        repeats.forget(&a);
        assert_eq!(repeats.len(), 0);
        // Remembering b drops a once it is past the maximum age.
        repeats.remember(a.clone(), 1_000, balances.clone(), 21_600);
        repeats.remember(b, 1_000 + 21_600, balances.clone(), 21_600);
        assert_eq!(repeats.len(), 1);
        assert_eq!(repeats.standing_age(&a, 22_600, 30_000, &balances), None);
        repeats.clear();
        assert_eq!(repeats.len(), 0);
    }

    #[test]
    fn a_full_table_drops_its_oldest_entry() {
        let mut repeats = Repeats::default();
        let source = [spec("1x1x1", None)];
        let balances = vec![balance("1x1x1", Some(500_000))];
        for i in 0..MAX_ENTRIES as u64 {
            repeats.remember(
                key(&source, 100 + i, 10),
                1_000 + i,
                balances.clone(),
                1 << 40,
            );
        }
        assert_eq!(repeats.len(), MAX_ENTRIES);
        let now = 1_000 + MAX_ENTRIES as u64;
        // Remembering one already in the table drops nothing.
        repeats.remember(key(&source, 100, 10), now, balances.clone(), 1 << 40);
        assert_eq!(repeats.len(), MAX_ENTRIES);
        // A new one takes the place of the oldest, now amount 101.
        repeats.remember(key(&source, 99, 10), now, balances.clone(), 1 << 40);
        assert_eq!(repeats.len(), MAX_ENTRIES);
        let wait = 1 << 40;
        assert_eq!(
            repeats.standing_age(&key(&source, 101, 10), now, wait, &balances),
            None
        );
        assert_eq!(
            repeats.standing_age(&key(&source, 100, 10), now, wait, &balances),
            Some(0)
        );
    }
}
