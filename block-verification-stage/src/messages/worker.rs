use {
    agave_transaction_view::transaction_view::UnsanitizedTransactionView, bytes::Bytes,
    solana_accounts_db::bank_id::BankId, solana_clock::Slot,
    solana_entry::entry::EntryVerificationData, solana_hash::Hash,
    solana_runtime_transaction::runtime_transaction::ReplayTransaction,
    solana_svm_timings::ExecuteTimings, solana_transaction_error::TransactionError,
    std::time::Duration,
};

#[derive(Debug)]
pub(crate) struct WorkerRequest<Request> {
    pub(crate) bank_id: BankId,
    pub(crate) request: Request,
}

#[derive(Debug)]
pub(crate) struct WorkerResponse<Response> {
    pub(crate) bank_id: BankId,
    pub(crate) elapsed: Duration,
    pub(crate) response: Response,
}

#[derive(Debug)]
pub(crate) struct EntryHashVerificationRequest {
    /// The hash of the previous entry, or the parent bank's last entry hash for the first entry.
    pub(crate) start_hash: Hash,
    pub(crate) entry_verification_data: EntryVerificationData,
}

#[derive(Debug)]
pub(crate) struct SignatureVerificationRequest {
    pub(crate) transaction: UnsanitizedTransactionView<Bytes>,
}

#[derive(Debug)]
pub(crate) struct TransactionCheckRequest {
    pub(crate) slot: Slot,
    pub(crate) transaction_index: usize,
    pub(crate) transaction: UnsanitizedTransactionView<Bytes>,
}

#[derive(Debug)]
pub(crate) struct CheckedTransaction {
    pub(crate) replay_transaction: Box<ReplayTransaction>,
    pub(crate) transaction_index: usize,
}

#[derive(Debug)]
pub(crate) enum TransactionCheckError {
    BankNotFound,
    InvalidTransaction(TransactionError),
}

#[derive(Debug)]
pub(crate) struct TransactionExecutionRequest {
    pub(crate) slot: Slot,
    pub(crate) transaction_index: usize,
    pub(crate) worker_index: usize,
    pub(crate) transaction: Box<ReplayTransaction>,
}

#[derive(Debug)]
pub(crate) struct TransactionExecutionResponse {
    pub(crate) worker_index: usize,
    pub(crate) transaction: Box<ReplayTransaction>,
    pub(crate) result: Result<(), TransactionExecutionError>,
    pub(crate) execute_timings: ExecuteTimings,
}

#[derive(Debug)]
pub(crate) enum TransactionExecutionError {
    BankNotFound,
    ExecutionFailed(TransactionError),
}
