//! The schema as diesel sees it, kept next to the migration. Every table is written and read by
//! the operation tests against a migrated database, so a column that drifts fails them.
#![allow(missing_docs)]

pub mod ledger {
    diesel::table! {
        ledger.customers (id) {
            id -> BigInt,
            label -> Integer,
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
    diesel::allow_tables_to_appear_in_same_query!(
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
        validator.epoch_work (epoch) {
            epoch -> BigInt,
            from_seq -> BigInt,
            to_seq -> BigInt,
            rows_count -> BigInt,
            blob -> Bytea,
            sha256 -> Bytea,
            built_ms -> BigInt,
        }
    }
    diesel::table! {
        validator.bindings (hotkey) {
            hotkey -> Bytea,
            signer_key -> Bytea,
            auditor_key -> Bytea,
            generation -> BigInt,
            bound_ms -> BigInt,
        }
    }
    diesel::table! {
        validator.reference (one) {
            one -> Bool,
            hotkey -> Bytea,
        }
    }
    diesel::table! {
        validator.epoch_payouts (validator, epoch, hotkey) {
            validator -> Bytea,
            epoch -> BigInt,
            uid -> Integer,
            hotkey -> Bytea,
            claim -> BigInt,
            credited -> BigInt,
            carried -> BigInt,
            dust_written_off -> BigInt,
            /// NULL on a line from before the counts were stored: it counts from zero.
            idle_epochs -> Nullable<BigInt>,
            summary_hash -> Bytea,
        }
    }
    diesel::table! {
        validator.summaries (validator, epoch) {
            validator -> Bytea,
            epoch -> BigInt,
            hash -> Bytea,
            previous -> Nullable<Bytea>,
            bytes -> Bytea,
            signer_sig -> Bytea,
            /// With `previous_epoch` and `previous`: the summary this one continues, which may
            /// be another validator's (the reference's). All three or none.
            previous_validator -> Nullable<Bytea>,
            previous_epoch -> Nullable<BigInt>,
        }
    }
    diesel::table! {
        validator.audit_verdicts (id) {
            id -> BigInt,
            validator -> Bytea,
            epoch -> BigInt,
            hash -> Bytea,
            ok -> Bool,
            reason -> Text,
            auditor_sig -> Bytea,
            at_ms -> BigInt,
        }
    }
    diesel::table! {
        validator.commits (validator, epoch) {
            validator -> Bytea,
            epoch -> BigInt,
            row_hash -> Bytea,
            reveal_round -> BigInt,
            commit_block -> Nullable<BigInt>,
        }
    }
    diesel::allow_tables_to_appear_in_same_query!(
        epoch_watermarks,
        epoch_work,
        bindings,
        reference,
        epoch_payouts,
        summaries,
        audit_verdicts,
        commits,
    );
}
