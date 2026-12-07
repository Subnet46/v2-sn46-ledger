//! The schema as diesel sees it, kept next to the migration. Every table is written and read by
//! the operation tests against a migrated database, so a column that drifts fails them.
#![allow(missing_docs)]

pub mod ledger {
    diesel::table! {
        ledger.customers (id) {
            id -> BigInt,
            label -> Nullable<Integer>,
            billing -> Text,
            created_ms -> BigInt,
        }
    }
    diesel::table! {
        ledger.keys (id) {
            id -> BigInt,
            customer -> BigInt,
            key_hash -> Bytea,
            created_ms -> BigInt,
            revoked_ms -> Nullable<BigInt>,
        }
    }
    diesel::table! {
        ledger.wallets (customer, pot) {
            customer -> BigInt,
            pot -> SmallInt,
            cash -> BigInt,
            leased -> BigInt,
            held_direct -> BigInt,
            ceiling_per_day -> Nullable<BigInt>,
            ceiling_used -> BigInt,
            ceiling_day -> Integer,
        }
    }
    diesel::table! {
        ledger.leases (id) {
            id -> BigInt,
            router -> Integer,
            call_id -> BigInt,
            customer -> BigInt,
            pot -> SmallInt,
            amount -> BigInt,
            remaining -> BigInt,
            charged -> BigInt,
            returned -> BigInt,
            granted_ms -> BigInt,
            lifetime_millis -> Integer,
            closed -> Bool,
        }
    }
    diesel::table! {
        ledger.routers (instance) {
            instance -> Integer,
            last_heartbeat_ms -> BigInt,
            spool_replayed_ms -> Nullable<BigInt>,
        }
    }
    diesel::table! {
        ledger.direct_holds (request) {
            request -> Bytea,
            customer -> BigInt,
            pot -> SmallInt,
            amount -> BigInt,
            held_ms -> BigInt,
        }
    }
    diesel::table! {
        ledger.deposits (id) {
            id -> BigInt,
            reference -> Text,
            customer -> BigInt,
            pot -> SmallInt,
            amount -> BigInt,
            kind -> Text,
            at_ms -> BigInt,
        }
    }
    diesel::table! {
        ledger.settlements (ledger_seq) {
            ledger_seq -> BigInt,
            request -> Bytea,
            attempt -> SmallInt,
            router -> Integer,
            customer -> BigInt,
            pot -> SmallInt,
            held -> BigInt,
            charged -> BigInt,
            collected -> BigInt,
            charged_day -> Integer,
            hedge_loser -> Bool,
            owed -> BigInt,
            payee_uid -> Nullable<Integer>,
            payee_hotkey -> Nullable<Bytea>,
            provider -> SmallInt,
            rate_version -> Integer,
            ttft_ms -> Integer,
            tokens_per_sec -> Integer,
            at_ms -> BigInt,
            record -> Bytea,
        }
    }
    diesel::table! {
        ledger.lease_returns (router, epoch, seq) {
            router -> Integer,
            epoch -> BigInt,
            seq -> BigInt,
            lease_id -> BigInt,
            amount -> BigInt,
            freed -> BigInt,
            last -> Bool,
            at_ms -> BigInt,
        }
    }
    diesel::table! {
        ledger.rate_cards (version) {
            version -> Integer,
            body -> Bytea,
            loaded_ms -> BigInt,
        }
    }
    diesel::table! {
        ledger.refunds (request, attempt) {
            request -> Bytea,
            attempt -> SmallInt,
            router -> Integer,
            customer -> BigInt,
            pot -> SmallInt,
            amount -> BigInt,
            charged_day -> Integer,
            settled_ms -> BigInt,
            at_ms -> BigInt,
        }
    }
    diesel::table! {
        ledger.hotkeys (hotkey) {
            hotkey -> Text,
            customer -> BigInt,
            created_ms -> BigInt,
        }
    }
    diesel::table! {
        ledger.gamma_marks (netuid, service, hotkey) {
            netuid -> Integer,
            service -> Text,
            hotkey -> Text,
            subnet_counter -> BigInt,
            total -> BigInt,
            block -> BigInt,
        }
    }
    diesel::table! {
        ledger.gamma_progress (netuid, service) {
            netuid -> Integer,
            service -> Text,
            subnet_counter -> BigInt,
            scanned_block -> BigInt,
            scanned_ms -> BigInt,
        }
    }
    diesel::table! {
        ledger.btauth_nonces (hotkey, nonce) {
            hotkey -> Text,
            nonce -> BigInt,
            seen_ms -> BigInt,
        }
    }
    diesel::allow_tables_to_appear_in_same_query!(
        hotkeys,
        gamma_marks,
        gamma_progress,
        btauth_nonces,
        refunds,
        customers,
        keys,
        wallets,
        leases,
        routers,
        direct_holds,
        deposits,
        settlements,
        lease_returns,
        rate_cards,
    );
}

pub mod validator {
    diesel::table! {
        validator.epoch_watermarks (epoch) {
            epoch -> BigInt,
            to_seq -> BigInt,
            recorded_ms -> BigInt,
        }
    }
    diesel::table! {
        validator.epoch_payouts (epoch, hotkey) {
            epoch -> BigInt,
            uid -> Integer,
            hotkey -> Bytea,
            claim -> BigInt,
            credited -> BigInt,
            carried -> BigInt,
            dust_written_off -> BigInt,
            summary_hash -> Bytea,
        }
    }
    diesel::table! {
        validator.summaries (epoch) {
            epoch -> BigInt,
            hash -> Bytea,
            previous -> Nullable<Bytea>,
            bytes -> Bytea,
            signer_sig -> Bytea,
        }
    }
    diesel::table! {
        validator.audit_verdicts (id) {
            id -> BigInt,
            epoch -> BigInt,
            hash -> Bytea,
            ok -> Bool,
            reason -> Text,
            auditor_sig -> Bytea,
            at_ms -> BigInt,
        }
    }
}
