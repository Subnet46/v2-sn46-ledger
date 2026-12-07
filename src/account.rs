//! Customers, keys, deposits and reads: what the account API (`/account/v1`) does (GRILL Q1).
//! Keys are stored as their SHA-256 only; a secret leaves this module once, when it is issued.

use aws_lc_rs::digest::{SHA256, digest};
use aws_lc_rs::rand::{SecureRandom, SystemRandom};
use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl};
use sn46_types::ids::{CustomerId, KeyId, UnixMillis};
use sn46_types::money::Funding;

use crate::lease::{WALLET_COLUMNS, WalletRow, customer_db, day_of, lock_wallet, millis, pot_db};
use crate::schema::ledger::{customers, deposits, keys, refunds, settlements, wallets};
use crate::{Ledger, LedgerError};

/// Issued keys start with this, so a leaked one is recognisable.
pub const KEY_PREFIX: &str = "sn46_";
/// Longest reference a deposit may carry (v1: 1..=200 printable ASCII; ours fits the column).
pub const REFERENCE_MAX: usize = 128;
/// Most days one usage read covers.
pub const USAGE_DAYS_MAX: u32 = 31;
const DAY_MILLIS: i64 = 86_400_000;
/// The advisory lock key of customer creation ("sn46" in ASCII, then "cust").
const CUSTOMER_LOCK: i64 = 0x736e_3436_6375_7374;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Billing {
    Prepaid,
    /// Holds against a daily credit ceiling we set; the invoice is a usage read (RouterPlus).
    Invoiced,
    /// Our own internal customer: its own pot, served by our keys.
    Promo,
    /// The control plane's canary customer: on us, served by miners (P5).
    Canary,
}

impl Billing {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Prepaid => "prepaid",
            Self::Invoiced => "invoiced",
            Self::Promo => "promo",
            Self::Canary => "canary",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        [Self::Prepaid, Self::Invoiced, Self::Promo, Self::Canary]
            .into_iter()
            .find(|b| b.as_str() == s)
    }
    /// The pot a customer of this kind spends from.
    pub const fn pot(self) -> Funding {
        match self {
            Self::Prepaid | Self::Invoiced => Funding::Cash,
            Self::Promo => Funding::Promo,
            Self::Canary => Funding::Canary,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DepositKind {
    Topup,
    Promo,
    /// Takes an earlier deposit back: a negative amount.
    Reversal,
    /// Balances moved from the v1 platform at cutover.
    Migration,
    /// Funds the canary customer's pot: on us (P5, X6; Codex 7).
    Canary,
    /// What a hotkey spent at our service on chain, 1 gamma = 1 USD (ADR 0030).
    Gamma,
}

impl DepositKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Topup => "topup",
            Self::Promo => "promo",
            Self::Reversal => "reversal",
            Self::Migration => "migration",
            Self::Canary => "canary",
            Self::Gamma => "gamma",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        [Self::Topup, Self::Promo, Self::Reversal, Self::Migration, Self::Canary, Self::Gamma]
            .into_iter()
            .find(|k| k.as_str() == s)
    }
    const fn pot(self) -> Funding {
        match self {
            Self::Promo => Funding::Promo,
            Self::Canary => Funding::Canary,
            Self::Topup | Self::Reversal | Self::Migration | Self::Gamma => Funding::Cash,
        }
    }
}

/// The access line's `k=` of a new customer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Label {
    Given(u16),
    /// The next free one.
    Next,
    /// None: a hotkey customer (ADR 0030), so automatic accounts cannot use up the label space.
    Unlabelled,
}

/// A new customer.
#[derive(Debug, Clone, Copy)]
pub struct NewCustomer {
    pub billing: Billing,
    pub label: Label,
    /// The daily ceiling of an invoiced customer, in units.
    pub ceiling_per_day: Option<u64>,
    pub now: UnixMillis,
}

/// A deposit to apply once per reference.
#[derive(Debug, Clone)]
pub struct Deposit {
    pub customer: CustomerId,
    pub kind: DepositKind,
    /// Positive, except a reversal, which is negative.
    pub amount: i64,
    pub reference: String,
    pub at: UnixMillis,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Deposited {
    Recorded,
    /// The same reference was applied before, with the same customer, kind and amount.
    Repeated,
}

/// One pot of a customer as the API shows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PotView {
    pub funding: Funding,
    pub cash: i64,
    pub leased: i64,
    pub held_direct: i64,
    pub ceiling_per_day: Option<i64>,
    pub free: i64,
}

/// One day of a customer's usage: the invoice read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UsageDay {
    pub day: i64,
    pub requests: i64,
    pub charged: i64,
    pub collected: i64,
}

pub fn key_hash(secret: &str) -> [u8; 32] {
    let mut out = [0u8; 32];
    out.copy_from_slice(digest(&SHA256, secret.as_bytes()).as_ref());
    out
}

/// A new key secret: `sn46_` and 32 random bytes in hex.
pub fn key_secret() -> Result<String, LedgerError> {
    let mut bytes = [0u8; 32];
    SystemRandom::new().fill(&mut bytes).map_err(|_| LedgerError::Range("random"))?;
    let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
    Ok(format!("{KEY_PREFIX}{hex}"))
}

impl Ledger {
    /// Creates a customer and the wallet of its pot. Returns its id and label.
    pub async fn create_customer(
        &self,
        new: NewCustomer,
    ) -> Result<(CustomerId, Option<u16>), LedgerError> {
        if (new.billing == Billing::Invoiced) != new.ceiling_per_day.is_some() {
            return Err(LedgerError::Range("an invoiced customer, and only one, has a ceiling"));
        }
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| create(conn, new).await).await
    }

    /// Issues a new key: the secret is returned once and never stored.
    pub async fn issue_key(
        &self,
        customer: CustomerId,
        now: UnixMillis,
    ) -> Result<(KeyId, String), LedgerError> {
        let secret = key_secret()?;
        let id = self.import_key(customer, &secret, now).await?;
        Ok((id, secret))
    }

    /// Stores an existing secret's hash for `customer` (the relay import).
    pub async fn import_key(
        &self,
        customer: CustomerId,
        secret: &str,
        now: UnixMillis,
    ) -> Result<KeyId, LedgerError> {
        let mut conn = self.conn().await?;
        let id: i64 = diesel::insert_into(keys::table)
            .values((
                keys::customer.eq(customer_db(customer)?),
                keys::key_hash.eq(key_hash(secret).to_vec()),
                keys::created_ms.eq(millis(now)?),
            ))
            .returning(keys::id)
            .get_result(&mut conn)
            .await?;
        u64::try_from(id).map(KeyId::new).map_err(|_| LedgerError::Range("key id"))
    }

    /// Revokes a key of `customer`. Routers stop accepting it within their 60-second cache.
    pub async fn revoke_key(
        &self,
        customer: CustomerId,
        key: KeyId,
        now: UnixMillis,
    ) -> Result<(), LedgerError> {
        let mut conn = self.conn().await?;
        let id = i64::try_from(key.get()).map_err(|_| LedgerError::Range("key id"))?;
        let done =
            diesel::update(keys::table.find(id).filter(keys::customer.eq(customer_db(customer)?)))
                .set(keys::revoked_ms.eq(millis(now)?))
                .execute(&mut conn)
                .await?;
        if done == 0 {
            return Err(LedgerError::NotFound("key"));
        }
        Ok(())
    }

    /// The customer a live key belongs to, for authentication.
    pub async fn customer_by_key_hash(
        &self,
        hash: &[u8; 32],
    ) -> Result<Option<(CustomerId, KeyId)>, LedgerError> {
        let mut conn = self.conn().await?;
        let found: Option<(i64, i64)> = keys::table
            .filter(keys::key_hash.eq(hash.to_vec()).and(keys::revoked_ms.is_null()))
            .select((keys::customer, keys::id))
            .first(&mut conn)
            .await
            .optional()?;
        found
            .map(|(c, k)| {
                Ok((
                    CustomerId::new(u64::try_from(c).map_err(|_| LedgerError::Range("customer"))?),
                    KeyId::new(u64::try_from(k).map_err(|_| LedgerError::Range("key"))?),
                ))
            })
            .transpose()
    }

    /// The customer's label (the number the access line writes as `k=`, v1's client label:
    /// RouterPlus is 1; none for a hotkey customer) and billing mode (the canary customer is served
    /// by its pin, P5).
    pub async fn profile(
        &self,
        customer: CustomerId,
    ) -> Result<Option<(Option<u16>, Billing)>, LedgerError> {
        let mut conn = self.conn().await?;
        let found: Option<(Option<i32>, String)> = customers::table
            .filter(customers::id.eq(customer_db(customer)?))
            .select((customers::label, customers::billing))
            .first(&mut conn)
            .await
            .optional()?;
        let Some((label, billing)) = found else { return Ok(None) };
        let label =
            label.map(u16::try_from).transpose().map_err(|_| LedgerError::Range("label"))?;
        let billing = Billing::parse(&billing).ok_or(LedgerError::Range("billing"))?;
        Ok(Some((label, billing)))
    }

    /// Applies a deposit once per reference. A reversal may not take back money leased or held.
    pub async fn deposit(&self, d: Deposit) -> Result<Deposited, LedgerError> {
        let ok = match d.kind {
            DepositKind::Reversal => d.amount < 0,
            _ => d.amount > 0,
        };
        let reference_ok = (1..=REFERENCE_MAX).contains(&d.reference.len())
            && d.reference.bytes().all(|b| (0x21..0x7f).contains(&b));
        if !ok || !reference_ok {
            return Err(LedgerError::Range("deposit"));
        }
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| deposit(conn, &d).await).await
    }

    /// Every pot of a customer.
    pub async fn pots(
        &self,
        customer: CustomerId,
        now: UnixMillis,
    ) -> Result<Vec<PotView>, LedgerError> {
        let mut conn = self.conn().await?;
        let today = day_of(now)?;
        let rows: Vec<(i16, WalletRow)> = wallets::table
            .filter(wallets::customer.eq(customer_db(customer)?))
            .order(wallets::pot)
            .select((wallets::pot, WALLET_COLUMNS))
            .load(&mut conn)
            .await?;
        rows.into_iter()
            .map(|(pot, w)| {
                let funding =
                    Funding::from_code(u8::try_from(pot).map_err(|_| LedgerError::Range("pot"))?)
                        .ok_or(LedgerError::Range("pot"))?;
                Ok(PotView {
                    funding,
                    cash: w.cash,
                    leased: w.leased,
                    held_direct: w.held_direct,
                    ceiling_per_day: w.ceiling_per_day,
                    free: w.free(today),
                })
            })
            .collect()
    }

    /// Usage per day from `from_day` for `days` days (days since the Unix epoch): the invoice.
    pub async fn usage(
        &self,
        customer: CustomerId,
        from_day: i64,
        days: u32,
    ) -> Result<Vec<UsageDay>, LedgerError> {
        if days == 0 || days > USAGE_DAYS_MAX {
            return Err(LedgerError::Range("days"));
        }
        let mut conn = self.conn().await?;
        let start = from_day.checked_mul(DAY_MILLIS).ok_or(LedgerError::Range("day"))?;
        let end = from_day
            .checked_add(i64::from(days))
            .and_then(|d| d.checked_mul(DAY_MILLIS))
            .ok_or(LedgerError::Range("day"))?;
        let mut rows = settlements::table
            .filter(settlements::customer.eq(customer_db(customer)?))
            .filter(settlements::at_ms.ge(start).and(settlements::at_ms.lt(end)))
            .select((
                settlements::at_ms,
                settlements::charged,
                settlements::collected,
                settlements::request,
            ))
            .load_stream::<(i64, i64, i64, Vec<u8>)>(&mut conn)
            .await?;
        // Added up here, streamed: diesel cannot type a GROUP BY on an expression, and a raw query
        // is spent on nothing else (PRD P2).
        let mut by_day: std::collections::BTreeMap<i64, UsageDay> =
            std::collections::BTreeMap::new();
        // A request counts once a day, however many attempts it settled (a hedge's two rows, a
        // retry's), while the sums keep every row (Codex pass 4, 3).
        let mut seen: std::collections::BTreeSet<(i64, Vec<u8>)> =
            std::collections::BTreeSet::new();
        while let Some(row) = futures_util::TryStreamExt::try_next(&mut rows).await? {
            let (at, charged, collected, request) = row;
            let day = at / DAY_MILLIS;
            let entry = by_day.entry(day).or_insert(UsageDay {
                day,
                requests: 0,
                charged: 0,
                collected: 0,
            });
            if seen.insert((day, request)) {
                entry.requests = entry.requests.saturating_add(1);
            }
            entry.charged = entry.charged.saturating_add(charged);
            entry.collected = entry.collected.saturating_add(collected);
        }
        drop(rows);
        // Refunds of unended answers (ADR 0025 addendum) net out on their settlement's day.
        let back: Vec<(i64, i64)> = refunds::table
            .filter(refunds::customer.eq(customer_db(customer)?))
            .filter(refunds::settled_ms.ge(start).and(refunds::settled_ms.lt(end)))
            .select((refunds::settled_ms, refunds::amount))
            .load(&mut conn)
            .await?;
        for (at, amount) in back {
            if let Some(entry) = by_day.get_mut(&(at / DAY_MILLIS)) {
                entry.charged = entry.charged.saturating_sub(amount);
                entry.collected = entry.collected.saturating_sub(amount);
            }
        }
        Ok(by_day.into_values().collect())
    }
}

/// The v1 relay's customers to import once (PRD P2, X6).
#[derive(Clone)]
pub struct RelayKeys {
    pub routerplus: String,
    pub internal: String,
    /// RouterPlus's daily credit ceiling, in units.
    pub ceiling_per_day: u64,
}

impl std::fmt::Debug for RelayKeys {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RelayKeys")
            .field("ceiling_per_day", &self.ceiling_per_day)
            .finish_non_exhaustive()
    }
}

impl Ledger {
    /// After `import_relay` returned an error: whether it committed anyway. An error does not
    /// prove a rollback: the COMMIT may have landed and its answer been lost (Codex pass 3, 4).
    pub async fn canary_imported(&self, canary: &str) -> Result<bool, LedgerError> {
        Ok(self.customer_by_key_hash(&key_hash(canary)).await?.is_some())
    }

    /// Creates RouterPlus (invoiced, label 1), the internal test customer (label 2, our own
    /// keys) and the canary customer (label 3, on us) with the key `canary`, every key hashed.
    /// The caller makes the canary's secret (`key_secret`) and keeps it somewhere safe BEFORE
    /// calling, so a failure after the commit cannot lose it (Codex pass 2, 5). Fails, changing
    /// nothing, when any of the labels is taken.
    pub async fn import_relay(
        &self,
        keys: &RelayKeys,
        canary: &str,
        now: UnixMillis,
    ) -> Result<(), LedgerError> {
        let plus = NewCustomer {
            billing: Billing::Invoiced,
            label: Label::Given(1),
            ceiling_per_day: Some(keys.ceiling_per_day),
            now,
        };
        let internal = NewCustomer {
            billing: Billing::Promo,
            label: Label::Given(2),
            ceiling_per_day: None,
            now,
        };
        let canary_new = NewCustomer {
            billing: Billing::Canary,
            label: Label::Given(3),
            ceiling_per_day: None,
            now,
        };
        let mut conn = self.conn().await?;
        conn.transaction(async |conn| {
            for (new, key) in [
                (plus, keys.routerplus.as_str()),
                (internal, keys.internal.as_str()),
                (canary_new, canary),
            ] {
                let (id, _) = create(conn, new).await?;
                diesel::insert_into(keys::table)
                    .values((
                        keys::customer.eq(customer_db(id)?),
                        keys::key_hash.eq(key_hash(key).to_vec()),
                        keys::created_ms.eq(millis(now)?),
                    ))
                    .execute(conn)
                    .await?;
            }
            Ok::<(), LedgerError>(())
        })
        .await?;
        Ok(())
    }
}

pub(crate) async fn create(
    conn: &mut AsyncPgConnection,
    new: NewCustomer,
) -> Result<(CustomerId, Option<u16>), LedgerError> {
    // One new customer at a time: ids and labels are the next free ones.
    crate::settle::exclusive(conn, CUSTOMER_LOCK, "customer creation").await?;
    let top: Option<i64> =
        customers::table.select(diesel::dsl::max(customers::id)).first(conn).await?;
    let id = top.unwrap_or(0).checked_add(1).ok_or(LedgerError::Range("customer"))?;
    let label = match new.label {
        Label::Given(label) => Some(i32::from(label)),
        Label::Unlabelled => None,
        Label::Next => {
            let top: Option<i32> =
                customers::table.select(diesel::dsl::max(customers::label)).first(conn).await?;
            Some(top.unwrap_or(0).checked_add(1).ok_or(LedgerError::Range("label"))?)
        }
    };
    diesel::insert_into(customers::table)
        .values((
            customers::id.eq(id),
            customers::label.eq(label),
            customers::billing.eq(new.billing.as_str()),
            customers::created_ms.eq(millis(new.now)?),
        ))
        .execute(conn)
        .await?;
    let ceiling = new
        .ceiling_per_day
        .map(|c| i64::try_from(c).map_err(|_| LedgerError::Range("ceiling")))
        .transpose()?;
    diesel::insert_into(wallets::table)
        .values((
            wallets::customer.eq(id),
            wallets::pot.eq(pot_db(new.billing.pot())),
            wallets::ceiling_per_day.eq(ceiling),
        ))
        .execute(conn)
        .await?;
    let customer = CustomerId::new(u64::try_from(id).map_err(|_| LedgerError::Range("customer"))?);
    let label = label.map(u16::try_from).transpose().map_err(|_| LedgerError::Range("label"))?;
    Ok((customer, label))
}

pub(crate) async fn deposit(
    conn: &mut AsyncPgConnection,
    d: &Deposit,
) -> Result<Deposited, LedgerError> {
    let customer = customer_db(d.customer)?;
    let pot = pot_db(d.kind.pot());
    // The pot's wallet may be new (a first promo).
    diesel::insert_into(wallets::table)
        .values((wallets::customer.eq(customer), wallets::pot.eq(pot)))
        .on_conflict_do_nothing()
        .execute(conn)
        .await?;
    let wallet = lock_wallet(conn, customer, pot).await?;
    let before: Option<(i64, i16, i64, String)> = deposits::table
        .filter(deposits::reference.eq(&d.reference))
        .select((deposits::customer, deposits::pot, deposits::amount, deposits::kind))
        .first(conn)
        .await
        .optional()?;
    if let Some(before) = before {
        return if before == (customer, pot, d.amount, d.kind.as_str().to_string()) {
            Ok(Deposited::Repeated)
        } else {
            Err(LedgerError::NotYours("deposit reference"))
        };
    }
    let cash = wallet.cash.checked_add(d.amount).ok_or(LedgerError::Range("cash"))?;
    if cash < wallet.leased.saturating_add(wallet.held_direct) && wallet.ceiling_per_day.is_none() {
        return Err(LedgerError::Insufficient);
    }
    diesel::insert_into(deposits::table)
        .values((
            deposits::reference.eq(&d.reference),
            deposits::customer.eq(customer),
            deposits::pot.eq(pot),
            deposits::amount.eq(d.amount),
            deposits::kind.eq(d.kind.as_str()),
            deposits::at_ms.eq(millis(d.at)?),
        ))
        .execute(conn)
        .await?;
    diesel::update(wallets::table.find((customer, pot)))
        .set(wallets::cash.eq(cash))
        .execute(conn)
        .await?;
    Ok(Deposited::Recorded)
}
