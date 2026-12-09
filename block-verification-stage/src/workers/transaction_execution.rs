use {
    crate::messages::worker::{
        TransactionExecutionError, TransactionExecutionRequest, TransactionExecutionResponse,
    },
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_runtime::{bank_forks::BankForks, transaction_execution::check_block_cost_limits},
    solana_runtime_transaction::runtime_transaction::ReplayTransaction,
    solana_svm_timings::ExecuteTimings,
    std::sync::RwLock,
};

pub(crate) const THREAD_NAME_PREFIX: &str = "solBlkVerExec";

/// Executes and commits the transaction in the bank of the block, and adds its cost to the cost of
/// the block.
pub(crate) fn execute_transaction(
    bank_forks: &RwLock<BankForks>,
    TransactionExecutionRequest {
        bank_id,
        slot,
        worker_index,
        transaction,
    }: TransactionExecutionRequest,
) -> TransactionExecutionResponse {
    let result = execute(bank_forks, bank_id, slot, &transaction);
    TransactionExecutionResponse {
        bank_id,
        worker_index,
        transaction,
        result,
    }
}

fn execute(
    bank_forks: &RwLock<BankForks>,
    bank_id: BankId,
    slot: Slot,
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
        // The index is only reported to the transaction status sender, which is not passed.
        0,
        &bank,
        None,
        &mut timings,
        None,
        None,
    )
    .map_err(TransactionExecutionError::ExecutionFailed)?;

    check_block_cost_limits(
        &mut bank.write_cost_tracker().unwrap(),
        transaction,
        cost.tracked_cost(),
    )
    .map_err(TransactionExecutionError::ExecutionFailed)
}
