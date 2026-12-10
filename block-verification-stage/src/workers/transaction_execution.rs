use {
    crate::messages::worker::{
        TransactionExecutionError, TransactionExecutionRequest, TransactionExecutionResponse,
    },
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_runtime::{
        bank_forks::BankForks,
        prioritization_fee_cache::PrioritizationFeeCache,
        transaction_execution::{TransactionStatusSender, check_block_cost_limits},
    },
    solana_runtime_transaction::runtime_transaction::ReplayTransaction,
    solana_svm_timings::ExecuteTimings,
    std::sync::{Arc, RwLock},
};

pub(crate) const THREAD_NAME_PREFIX: &str = "solBlkVerExec";

#[derive(Clone, Debug, Default)]
pub struct TransactionExecutionContext {
    pub transaction_status_sender: Option<TransactionStatusSender>,
    pub log_messages_bytes_limit: Option<usize>,
    pub prioritization_fee_cache: Option<Arc<PrioritizationFeeCache>>,
}

/// Executes and commits the transaction in the bank of the block, and adds its cost to the cost of
/// the block.
pub(crate) fn execute_transaction(
    bank_forks: &RwLock<BankForks>,
    context: &TransactionExecutionContext,
    TransactionExecutionRequest {
        bank_id,
        slot,
        transaction_index,
        worker_index,
        transaction,
    }: TransactionExecutionRequest,
) -> TransactionExecutionResponse {
    let result = execute(
        bank_forks,
        context,
        bank_id,
        slot,
        transaction_index,
        &transaction,
    );
    TransactionExecutionResponse {
        bank_id,
        worker_index,
        transaction,
        result,
    }
}

fn execute(
    bank_forks: &RwLock<BankForks>,
    context: &TransactionExecutionContext,
    bank_id: BankId,
    slot: Slot,
    transaction_index: usize,
    transaction: &ReplayTransaction,
) -> Result<(), TransactionExecutionError> {
    let bank = bank_forks
        .read()
        .unwrap()
        .get(slot)
        .filter(|bank| bank.bank_id() == bank_id)
        .ok_or(TransactionExecutionError::BankNotFound)?;

    // Execution metrics are not collected yet.
    let mut timings = ExecuteTimings::default();

    let cost = solana_runtime::transaction_execution::execute_transaction(
        transaction,
        transaction_index,
        &bank,
        context.transaction_status_sender.as_ref(),
        &mut timings,
        context.log_messages_bytes_limit,
        context.prioritization_fee_cache.as_deref(),
    )
    .map_err(TransactionExecutionError::ExecutionFailed)?;

    check_block_cost_limits(
        &mut bank.write_cost_tracker().unwrap(),
        transaction,
        cost.tracked_cost(),
    )
    .map_err(TransactionExecutionError::ExecutionFailed)
}
