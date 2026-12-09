use std::num::NonZeroUsize;

const DEFAULT_REPLAY_TO_BLOCK_VERIFICATION_CHANNEL_SIZE: usize = 2048;
const DEFAULT_BLOCK_VERIFICATION_TO_REPLAY_CHANNEL_SIZE: usize = 2048;
const DEFAULT_NUM_ENTRY_HASH_WORKERS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
const DEFAULT_MAX_ENTRY_HASH_VERIFICATIONS_IN_FLIGHT: NonZeroUsize =
    NonZeroUsize::new(4096).unwrap();
const DEFAULT_NUM_SIGNATURE_WORKERS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
const DEFAULT_MAX_SIGNATURE_VERIFICATIONS_IN_FLIGHT: NonZeroUsize =
    NonZeroUsize::new(4096).unwrap();
const DEFAULT_NUM_TRANSACTION_CHECK_WORKERS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
const DEFAULT_MAX_TRANSACTION_CHECKS_IN_FLIGHT: NonZeroUsize = NonZeroUsize::new(4096).unwrap();
const DEFAULT_NUM_TRANSACTION_EXECUTION_WORKERS: NonZeroUsize = NonZeroUsize::new(4).unwrap();
const DEFAULT_MAX_TRANSACTION_EXECUTIONS_IN_FLIGHT_PER_WORKER: NonZeroUsize =
    NonZeroUsize::new(16).unwrap();
const DEFAULT_MAX_TRANSACTIONS_SCANNED_PER_DISPATCH: NonZeroUsize = NonZeroUsize::new(128).unwrap();

#[derive(Debug, Clone)]
pub struct SchedulerConfig {
    pub replay_to_block_verification_channel_size: usize,
    pub block_verification_to_replay_channel_size: usize,
    pub num_entry_hash_workers: NonZeroUsize,
    pub max_entry_hash_verifications_in_flight: NonZeroUsize,
    pub num_signature_workers: NonZeroUsize,
    pub max_signature_verifications_in_flight: NonZeroUsize,
    pub num_transaction_check_workers: NonZeroUsize,
    pub max_transaction_checks_in_flight: NonZeroUsize,
    pub num_transaction_execution_workers: NonZeroUsize,
    pub max_transaction_executions_in_flight_per_worker: NonZeroUsize,
    /// The most checked transactions of a block considered for execution at a time.
    pub max_transactions_scanned_per_dispatch: NonZeroUsize,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        Self {
            replay_to_block_verification_channel_size:
                DEFAULT_REPLAY_TO_BLOCK_VERIFICATION_CHANNEL_SIZE,
            block_verification_to_replay_channel_size:
                DEFAULT_BLOCK_VERIFICATION_TO_REPLAY_CHANNEL_SIZE,
            num_entry_hash_workers: DEFAULT_NUM_ENTRY_HASH_WORKERS,
            max_entry_hash_verifications_in_flight: DEFAULT_MAX_ENTRY_HASH_VERIFICATIONS_IN_FLIGHT,
            num_signature_workers: DEFAULT_NUM_SIGNATURE_WORKERS,
            max_signature_verifications_in_flight: DEFAULT_MAX_SIGNATURE_VERIFICATIONS_IN_FLIGHT,
            num_transaction_check_workers: DEFAULT_NUM_TRANSACTION_CHECK_WORKERS,
            max_transaction_checks_in_flight: DEFAULT_MAX_TRANSACTION_CHECKS_IN_FLIGHT,
            num_transaction_execution_workers: DEFAULT_NUM_TRANSACTION_EXECUTION_WORKERS,
            max_transaction_executions_in_flight_per_worker:
                DEFAULT_MAX_TRANSACTION_EXECUTIONS_IN_FLIGHT_PER_WORKER,
            max_transactions_scanned_per_dispatch: DEFAULT_MAX_TRANSACTIONS_SCANNED_PER_DISPATCH,
        }
    }
}
