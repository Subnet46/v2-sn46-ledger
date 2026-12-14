//! Public per-miner totals for the website's miners page (`GET /public/v1/miners`): attempts
//! served, tokens and what we owe from the settlement journal, and what the validator credited
//! from its payout lines; over the last 24 hours (by the hour) and all time. Aggregates only:
//! nothing about a customer.
//!
//! Cheap at any size: the book reads each settlement once, in `ledger_seq` order, and keeps
//! running totals plus 24 hourly buckets per miner. A sequence number can be taken by a
//! transaction that commits after a higher one (or never, on a rollback), so a gap in what was
//! read is waited on for `GAP_WAIT_MILLIS` before it is given up.

use std::collections::{BTreeMap, BTreeSet};

use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use serde_json::{Value, json};
use sn46_types::ids::Hotkey;
use sn46_types::record::{Body, SpoolRecord};

use crate::schema::ledger::settlements;
use crate::schema::validator::{epoch_payouts, epoch_watermarks, reference};
use crate::{Ledger, LedgerError};

/// Settlements read per query.
const BATCH_ROWS: i64 = 10_000;
/// Settlements one refresh reads at most; the next refresh goes on from there.
pub const ROWS_PER_REFRESH_MAX: i64 = 500_000;
/// Payout lines one refresh reads at most.
const PAYOUT_ROWS_MAX: i64 = 50_000;
/// How long a missing sequence number is waited for: longer than any settle transaction runs.
pub const GAP_WAIT_MILLIS: i64 = 120_000;
/// Sequence numbers read above a gap that are kept, at most; past it gaps are given up at once.
const SEEN_MAX: usize = 1_000_000;
/// Distinct miners kept, at most (the subnet has 256 UIDs; hotkeys change over time).
pub const MINERS_MAX: usize = 4_096;
const HOUR_MILLIS: i64 = 3_600_000;
/// The window of the recent totals, in hours.
pub const WINDOW_HOURS: i64 = 24;

/// What one miner did over a span.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Totals {
    /// Settled attempts it served.
    pub requests: u64,
    pub prompt_tokens: u64,
    pub cached_tokens: u64,
    pub completion_tokens: u64,
    pub owed: u64,
    pub credited: u64,
}

impl Totals {
    fn add(&mut self, other: &Self) {
        self.requests = self.requests.saturating_add(other.requests);
        self.prompt_tokens = self.prompt_tokens.saturating_add(other.prompt_tokens);
        self.cached_tokens = self.cached_tokens.saturating_add(other.cached_tokens);
        self.completion_tokens = self.completion_tokens.saturating_add(other.completion_tokens);
        self.owed = self.owed.saturating_add(other.owed);
        self.credited = self.credited.saturating_add(other.credited);
    }

    fn json(&self) -> Value {
        json!({
            "requests": self.requests,
            "prompt_tokens": self.prompt_tokens,
            "cached_tokens": self.cached_tokens,
            "completion_tokens": self.completion_tokens,
            "owed_units": self.owed.to_string(),
            "credited_units": self.credited.to_string(),
        })
    }
}

#[derive(Debug, Default)]
struct Miner {
    /// The UID of its latest settlement or payout line.
    uid: i32,
    all: Totals,
    /// Hour (since the Unix epoch) -> totals, for the last `WINDOW_HOURS`.
    hours: BTreeMap<i64, Totals>,
}

/// The running totals, refreshed by [`MinerBook::refresh`].
#[derive(Debug)]
pub struct MinerBook {
    miners: BTreeMap<[u8; 32], Miner>,
    /// Every settlement below this sequence number is counted, or given up.
    done_below: i64,
    /// Sequence numbers at or above `done_below` already counted.
    seen: BTreeSet<i64>,
    /// The gap at `done_below` and when it was first seen.
    gap: Option<(i64, i64)>,
    /// The newest epoch whose payout lines are counted.
    epochs_done: i64,
    /// The last refresh read everything there was to read.
    caught_up: bool,
    /// The validator whose payout lines are counted: the reference, ours.
    reference: Option<Vec<u8>>,
}

impl Default for MinerBook {
    fn default() -> Self {
        Self::new()
    }
}

type SettledRow = (i64, Option<i32>, Option<Vec<u8>>, i64, i64, Vec<u8>);

impl MinerBook {
    pub const fn new() -> Self {
        Self {
            miners: BTreeMap::new(),
            done_below: 1,
            seen: BTreeSet::new(),
            gap: None,
            epochs_done: -1,
            caught_up: false,
            reference: None,
        }
    }

    /// Reads what is new in the journal and the payout lines.
    pub async fn refresh(&mut self, ledger: &Ledger, now_ms: i64) -> Result<(), LedgerError> {
        let mut conn = ledger.conn().await?;
        let mut after = self.done_below.saturating_sub(1);
        let mut read: i64 = 0;
        let mut full = true;
        while full && read < ROWS_PER_REFRESH_MAX {
            let rows: Vec<SettledRow> = settlements::table
                .filter(settlements::ledger_seq.gt(after))
                .order(settlements::ledger_seq)
                .limit(BATCH_ROWS)
                .select((
                    settlements::ledger_seq,
                    settlements::payee_uid,
                    settlements::payee_hotkey,
                    settlements::owed,
                    settlements::at_ms,
                    settlements::record,
                ))
                .load(&mut conn)
                .await?;
            full = i64::try_from(rows.len()).unwrap_or(i64::MAX) >= BATCH_ROWS;
            read = read.saturating_add(BATCH_ROWS);
            for row in rows {
                after = row.0;
                self.settled(row)?;
            }
        }
        self.advance(now_ms);
        let payouts_caught_up = self.payouts(&mut conn, now_ms).await?;
        self.caught_up = !full && payouts_caught_up;
        self.prune(now_ms);
        Ok(())
    }

    fn settled(&mut self, row: SettledRow) -> Result<(), LedgerError> {
        let (seq, uid, hotkey, owed, at_ms, record) = row;
        if seq < self.done_below || !self.seen.insert(seq) {
            return Ok(());
        }
        let (Some(uid), Some(hotkey)) = (uid, hotkey) else { return Ok(()) };
        let Ok(SpoolRecord { body: Body::Settle(record), .. }) = SpoolRecord::from_bytes(&record)
        else {
            return Err(LedgerError::Range("stored settlement record"));
        };
        let tokens = record.fields().served.billed().0;
        let add = Totals {
            requests: 1,
            prompt_tokens: tokens.prompt(),
            cached_tokens: tokens.cached(),
            completion_tokens: tokens.completion(),
            owed: u64::try_from(owed).map_err(|_| LedgerError::Range("stored owed"))?,
            credited: 0,
        };
        self.count(&hotkey, uid, at_ms, &add);
        Ok(())
    }

    fn count(&mut self, hotkey: &[u8], uid: i32, at_ms: i64, add: &Totals) {
        let Ok(hotkey) = <[u8; 32]>::try_from(hotkey) else { return };
        if !self.miners.contains_key(&hotkey) && self.miners.len() >= MINERS_MAX {
            return;
        }
        let miner = self.miners.entry(hotkey).or_default();
        miner.uid = uid;
        miner.all.add(add);
        miner.hours.entry(at_ms.div_euclid(HOUR_MILLIS)).or_default().add(add);
    }

    /// Moves `done_below` past what was counted, and past a gap waited on long enough.
    fn advance(&mut self, now_ms: i64) {
        // Each pass removes one entry of `seen` or ends: bounded by its size.
        for _ in 0..=self.seen.len() {
            while self.seen.remove(&self.done_below) {
                self.done_below = self.done_below.saturating_add(1);
            }
            if self.seen.is_empty() {
                self.gap = None;
                return;
            }
            let since = match self.gap {
                Some((seq, since)) if seq == self.done_below => since,
                _ => now_ms,
            };
            self.gap = Some((self.done_below, since));
            let waited = now_ms.saturating_sub(since) >= GAP_WAIT_MILLIS;
            if !waited && self.seen.len() < SEEN_MAX {
                return;
            }
            self.done_below = self.done_below.saturating_add(1);
        }
    }

    /// Counts the payout lines of epochs not yet counted. Returns whether it read them all.
    async fn payouts(
        &mut self,
        conn: &mut diesel_async::AsyncPgConnection,
        now_ms: i64,
    ) -> Result<bool, LedgerError> {
        // Several validators keep payout lines; the page shows the reference validator's.
        let ours: Option<Vec<u8>> =
            reference::table.select(reference::hotkey).first(conn).await.optional()?;
        let Some(ours) = ours else { return Ok(true) };
        if self.reference.as_ref() != Some(&ours) {
            // Another reference: its credits replace the old one's, so the book starts over
            // (settlements are read again from the first; the page says it is catching up).
            if self.reference.is_some() {
                *self = Self::new();
                self.reference = Some(ours);
                return Ok(false);
            }
            self.reference = Some(ours.clone());
        }
        let lines: Vec<(i64, i32, Vec<u8>, i64)> = epoch_payouts::table
            .filter(epoch_payouts::validator.eq(&ours))
            .filter(epoch_payouts::epoch.gt(self.epochs_done))
            .order(epoch_payouts::epoch)
            .limit(PAYOUT_ROWS_MAX)
            .select((
                epoch_payouts::epoch,
                epoch_payouts::uid,
                epoch_payouts::hotkey,
                epoch_payouts::credited,
            ))
            .load(conn)
            .await?;
        let all = i64::try_from(lines.len()).unwrap_or(i64::MAX) < PAYOUT_ROWS_MAX;
        // A cut page may end inside an epoch: its lines are read again next time.
        let last = lines.last().map(|l| l.0);
        let whole = |epoch: i64| all || Some(epoch) != last;
        let epochs: Vec<i64> = lines.iter().map(|l| l.0).filter(|e| whole(*e)).collect();
        let times: BTreeMap<i64, i64> = epoch_watermarks::table
            .filter(epoch_watermarks::epoch.eq_any(&epochs))
            .select((epoch_watermarks::epoch, epoch_watermarks::recorded_ms))
            .load::<(i64, i64)>(conn)
            .await?
            .into_iter()
            .collect();
        for (epoch, uid, hotkey, credited) in lines.into_iter().filter(|l| whole(l.0)) {
            let credited =
                u64::try_from(credited).map_err(|_| LedgerError::Range("stored credited"))?;
            let at_ms = times.get(&epoch).copied().unwrap_or(now_ms);
            self.count(&hotkey, uid, at_ms, &Totals { credited, ..Totals::default() });
            // A credited line is not an attempt served.
            self.epochs_done = self.epochs_done.max(epoch);
        }
        Ok(all)
    }

    fn prune(&mut self, now_ms: i64) {
        let oldest = now_ms.div_euclid(HOUR_MILLIS).saturating_sub(WINDOW_HOURS - 1);
        for miner in self.miners.values_mut() {
            miner.hours = miner.hours.split_off(&oldest);
        }
    }

    /// The page's JSON at `now_ms`, miners by UID.
    pub fn json(&self, now_ms: i64) -> Value {
        let oldest = now_ms.div_euclid(HOUR_MILLIS).saturating_sub(WINDOW_HOURS - 1);
        let mut miners: Vec<(&[u8; 32], &Miner)> = self.miners.iter().collect();
        miners.sort_by_key(|(_, m)| m.uid);
        let rows: Vec<Value> = miners
            .into_iter()
            .map(|(hotkey, m)| {
                let mut recent = Totals::default();
                m.hours.range(oldest..).for_each(|(_, t)| recent.add(t));
                json!({
                    "hotkey": Hotkey::from_public_key(*hotkey).to_string(),
                    "uid": m.uid,
                    "last_24h": recent.json(),
                    "all_time": m.all.json(),
                })
            })
            .collect();
        json!({
            "generated_at_ms": now_ms,
            "window_hours": WINDOW_HOURS,
            "caught_up": self.caught_up,
            "miners": rows,
        })
    }
}
