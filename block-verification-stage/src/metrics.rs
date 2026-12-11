use {
    crate::messages::BlockVerificationOutcome,
    eager::{eager, eager_internal, lazy},
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_metrics::datapoint_info,
    solana_svm_timings::{ExecuteTimingType, ExecuteTimings, report_execute_timings},
    std::{
        ops::Index,
        time::{Duration, Instant},
    },
};

pub(crate) struct BlockVerificationMetrics {
    started: Instant,
    pub(crate) num_entries: usize,
    pub(crate) entry_hash_verification_time: Duration,
    pub(crate) signature_verification_time: Duration,
    pub(crate) transaction_check_time: Duration,
    pub(crate) transaction_execution_time: Duration,
    pub(crate) execute_timings: ExecuteTimings,
}

impl BlockVerificationMetrics {
    pub(crate) fn new() -> Self {
        Self {
            started: Instant::now(),
            num_entries: 0,
            entry_hash_verification_time: Duration::ZERO,
            signature_verification_time: Duration::ZERO,
            transaction_check_time: Duration::ZERO,
            transaction_execution_time: Duration::ZERO,
            execute_timings: ExecuteTimings::default(),
        }
    }

    pub(crate) fn report(
        &self,
        bank_id: BankId,
        slot: Slot,
        num_transactions: usize,
        outcome: &BlockVerificationOutcome,
    ) {
        let outcome = match outcome {
            BlockVerificationOutcome::Verified => "verified",
            BlockVerificationOutcome::VerificationFailed(_) => "verification_failed",
            BlockVerificationOutcome::Aborted => "aborted",
            BlockVerificationOutcome::BankNotFound => "bank_not_found",
        };
        let transactions_are_not_batched = true;

        lazy! {
            datapoint_info!(
                "block-verification-slot-stats",
                "outcome" => outcome,
                ("bank_id", u64::from(bank_id), i64),
                ("slot", slot, i64),
                ("total_elapsed_us", self.started.elapsed().as_micros(), i64),
                ("total_entries", self.num_entries, i64),
                ("total_transactions", num_transactions, i64),
                (
                    "entry_hash_verification_us",
                    self.entry_hash_verification_time.as_micros(),
                    i64
                ),
                (
                    "signature_verification_us",
                    self.signature_verification_time.as_micros(),
                    i64
                ),
                (
                    "transaction_check_us",
                    self.transaction_check_time.as_micros(),
                    i64
                ),
                (
                    "transaction_execution_us",
                    self.transaction_execution_time.as_micros(),
                    i64
                ),
                eager!{report_execute_timings!(self.execute_timings, transactions_are_not_batched)}
            );
        };
    }
}
