use {
    crate::{
        Scheduler,
        check_batch::{CheckBatchKind, RawCheckBatch, TpuTransactionMeta},
        leader_slot_metrics::LeaderSlotMetrics,
        resolved_transaction::ResolvedTransaction,
        transaction_container::TransactionContainer,
    },
    agave_scheduler_bindings::{
        CheckWorkerToPackMessage, SharableTransactionRegion, execution_message_flags,
        processed_codes, tpu_message_flags,
        worker_message_types::{
            CheckResponse, age_nonce_check_flags, fee_payer_balance_flags,
            parsing_and_sanitization_flags, resolve_flags, scheduling_details_flags,
        },
    },
    agave_scheduling_utils::{
        pubkeys_ptr::OwnedPubkeysPtr,
        responses_region::CheckResponsesPtr,
        transaction_ptr::{OwnedTransactionPtr, TransactionPtr},
    },
    rts_alloc::Allocator,
    solana_pubkey::Pubkey,
    solana_svm_transaction::svm_message::{SVMMessage, SVMStaticMessage},
    std::assert_matches,
};

const MAX_CHECK_RESPONSE_PACKETS_PER_ITERATION: usize = 512;
const BURN_PERCENT: u64 = 50;
const PRIORITY_MULTIPLIER: u64 = 1_000_000;
const BUNDLE_PRIORITY: u64 = u64::MAX;
pub(super) const BUNDLE_EXECUTION_FLAGS: u16 =
    execution_message_flags::DROP_ON_FAILURE | execution_message_flags::ALL_OR_NOTHING;

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "data size retained for scheduling")
)]
pub(super) struct TransactionState {
    pub(super) payload: Payload,
    pub(super) cost: u64,
    pub(super) allocated_accounts_data_size: u64,
    pub(super) execution_worker: Option<usize>,
}

#[expect(
    clippy::large_enum_variant,
    reason = "transactions are the common case and are stored inline"
)]
pub(super) enum Payload {
    Transaction(TransactionPayload),
    Bundle(BundlePayload),
}

#[cfg_attr(
    not(test),
    expect(dead_code, reason = "metadata retained for scheduling")
)]
pub(super) struct TransactionPayload {
    pub(super) transaction: ResolvedTransaction,
    pub(super) metadata: TpuTransactionMeta,
}

pub(super) struct BundlePayload {
    pub(super) members: Box<[ResolvedTransaction]>,
}

const _: () = assert!(size_of::<Payload>() == size_of::<TransactionPayload>());

impl TransactionState {
    fn members(&self) -> &[ResolvedTransaction] {
        match &self.payload {
            Payload::Transaction(payload) => core::slice::from_ref(&payload.transaction),
            Payload::Bundle(payload) => &payload.members,
        }
    }

    /// Account keys of every member paired with `true` if writable, `false` if read-only.
    /// Keys shared by bundle members are repeated.
    pub(super) fn account_keys_with_writable(
        &self,
    ) -> impl Iterator<Item = (&Pubkey, bool)> + Clone {
        self.members()
            .iter()
            .flat_map(|member| member.account_keys_with_writable())
    }

    pub(super) fn is_bundle(&self) -> bool {
        matches!(self.payload, Payload::Bundle(_))
    }

    pub(super) fn num_transactions(&self) -> usize {
        self.members().len()
    }

    /// Serialized size of every member.
    pub(super) fn serialized_size(&self) -> u64 {
        self.members()
            .iter()
            .map(|member| member.view.data().len() as u64)
            .sum()
    }

    pub(super) fn execution_flags(&self) -> u16 {
        match self.payload {
            Payload::Transaction(_) => 0,
            Payload::Bundle(_) => BUNDLE_EXECUTION_FLAGS,
        }
    }

    /// # Safety
    /// Every transaction must belong to `allocator` and remain retained while the regions are used.
    pub(super) unsafe fn to_regions(
        &self,
        allocator: &Allocator,
    ) -> impl Iterator<Item = SharableTransactionRegion> {
        self.members()
            .iter()
            // SAFETY: the caller guarantees the allocator and retention.
            .map(move |member| unsafe { member.to_region(allocator) })
    }

    /// # Safety
    /// Every transaction must belong to `allocator` and have no remaining references.
    pub(super) unsafe fn free(self, allocator: &Allocator) {
        match self.payload {
            Payload::Transaction(payload) => {
                // SAFETY: the caller guarantees ownership and the allocator.
                unsafe { payload.transaction.free(allocator) };
            }
            Payload::Bundle(payload) => {
                for member in payload.members {
                    // SAFETY: the caller guarantees ownership and the allocator.
                    unsafe { member.free(allocator) };
                }
            }
        }
    }
}

impl Scheduler {
    pub(super) fn handle_check_worker_responses(&mut self) {
        let mut received_packets = 0;
        while received_packets < MAX_CHECK_RESPONSE_PACKETS_PER_ITERATION {
            let Some(message) = self.check_receiver.try_read() else {
                break;
            };
            received_packets =
                received_packets.saturating_add(usize::from(message.batch.num_transactions));
            self.handle_check_worker_response(message);
        }
    }

    fn handle_check_worker_response(&mut self, message: CheckWorkerToPackMessage) {
        // SAFETY: workers return the batch sent by ingress and have finished accessing it.
        let batch = unsafe {
            RawCheckBatch::from_sharable_transaction_batch_region(&message.batch, &self.allocator)
        };
        self.check_queue.complete(&batch);
        if message.processed_code != processed_codes::PROCESSED {
            self.leader_slot_metrics.dropped_transactions = self
                .leader_slot_metrics
                .dropped_transactions
                .saturating_add(batch.len());
            // SAFETY: the worker has released this batch. An unprocessed response has no
            // defined response region, so only the original allocations can be freed.
            unsafe { batch.free_with_transactions() };
            return;
        }

        assert_eq!(
            usize::from(message.responses.num_transaction_responses),
            batch.len(),
            "check worker invariant violated: response count must match batch length"
        );
        // SAFETY: processed responses transfer an initialized response allocation to us.
        let responses = unsafe {
            CheckResponsesPtr::from_transaction_response_region(&message.responses, &self.allocator)
        };
        let is_bundle = batch
            .iter()
            .next()
            .is_some_and(|(_, metadata)| metadata.kind == CheckBatchKind::Bundle);
        let mut buffer_attempts = 0usize;
        if is_bundle {
            if let Some(bundle) = self.resolve_bundle(&batch, &responses) {
                buffer_attempts = bundle.num_transactions();
                buffer_transaction(
                    &mut self.transactions,
                    &mut self.leader_slot_metrics,
                    &self.allocator,
                    BUNDLE_PRIORITY,
                    bundle,
                    None,
                );
            }
        } else {
            for ((transaction, metadata), response) in batch.iter().zip(responses.iter()) {
                let response_accepted = response_is_valid(response)
                    && has_sufficient_fee_payer_balance(
                        response.transaction_fee,
                        response.prioritization_fee,
                        response.fee_payer_balance,
                    );
                let Some(transaction) =
                    self.try_resolve_transaction(transaction, response, response_accepted)
                else {
                    continue;
                };
                let priority = calculate_priority(response, metadata.flags);
                let nonce_address = transaction.view.get_durable_nonce(true);
                if nonce_address
                    .is_some_and(|address| self.transactions.should_drop_nonce(address, priority))
                {
                    // SAFETY: this accepted view exclusively owns its shared allocations.
                    unsafe { transaction.free(&self.allocator) };
                    continue;
                }
                let validated_nonce_address = nonce_address
                    .filter(|_| {
                        response.age_nonce_check_flags & age_nonce_check_flags::VALIDATED_NONCE != 0
                    })
                    .copied();
                let transaction = TransactionState {
                    execution_worker: None,
                    payload: Payload::Transaction(TransactionPayload {
                        transaction,
                        metadata,
                    }),
                    cost: response.estimated_cost_units,
                    allocated_accounts_data_size: response.allocated_accounts_data_size,
                };
                buffer_attempts = buffer_attempts.saturating_add(1);
                buffer_transaction(
                    &mut self.transactions,
                    &mut self.leader_slot_metrics,
                    &self.allocator,
                    priority,
                    transaction,
                    validated_nonce_address,
                );
            }
        }
        self.leader_slot_metrics.dropped_transactions = self
            .leader_slot_metrics
            .dropped_transactions
            .saturating_add(batch.len().saturating_sub(buffer_attempts));

        // SAFETY: each transaction has been retained or freed; only the container remains.
        unsafe { batch.free() };
        // SAFETY: all responses have been consumed and their nested allocations handled.
        unsafe { responses.free(&self.allocator) };
    }

    fn resolve_bundle(
        &self,
        batch: &RawCheckBatch,
        responses: &CheckResponsesPtr,
    ) -> Option<TransactionState> {
        let mut members = Vec::with_capacity(batch.len());
        let mut cost: u64 = 0;
        let mut allocated_accounts_data_size: u64 = 0;
        for ((transaction, meta), response) in batch.iter().zip(responses.iter()) {
            assert_matches!(
                meta.kind,
                CheckBatchKind::Bundle,
                "a bundle check batch must hold only bundle members"
            );

            cost = cost.saturating_add(response.estimated_cost_units);
            allocated_accounts_data_size =
                allocated_accounts_data_size.saturating_add(response.allocated_accounts_data_size);
            // Skips the fee payer balance check for bundles
            let response_accepted = response_is_valid(response);
            if let Some(transaction) =
                self.try_resolve_transaction(transaction, response, response_accepted)
            {
                members.push(transaction);
            }
        }
        if members.len() != batch.len() {
            for transaction in members {
                // SAFETY: this accepted view exclusively owns its shared allocations.
                unsafe { transaction.free(&self.allocator) };
            }
            return None;
        }
        Some(TransactionState {
            execution_worker: None,
            payload: Payload::Bundle(BundlePayload {
                members: members.into_boxed_slice(),
            }),
            cost,
            allocated_accounts_data_size,
        })
    }

    fn try_resolve_transaction(
        &self,
        transaction: TransactionPtr,
        response: &CheckResponse,
        response_accepted: bool,
    ) -> Option<ResolvedTransaction> {
        // SAFETY: the worker has finished using this exclusively owned transaction.
        let transaction = unsafe { OwnedTransactionPtr::new(transaction, &self.allocator) };
        let region = (response.resolve_flags & resolve_flags::PERFORMED != 0)
            .then_some(response.resolved_pubkeys);
        // SAFETY: performed resolution returns exclusive ownership of any pubkey allocation.
        let pubkeys = unsafe { OwnedPubkeysPtr::from_region(region, &self.allocator) };
        if !response_accepted {
            return None;
        }
        // SAFETY: the transaction belongs to this allocator.
        let transaction = unsafe {
            ResolvedTransaction::try_new(
                transaction,
                pubkeys,
                &self.allocator,
                &self.reserved_account_keys,
            )
        }
        .ok()?;
        if !self.filter_keys.is_empty()
            && transaction
                .view
                .account_keys()
                .iter()
                .any(|key| self.filter_keys.contains(key))
        {
            // SAFETY: the accepted view exclusively owns its shared allocations.
            unsafe { transaction.free(&self.allocator) };
            return None;
        }
        Some(transaction)
    }
}

fn buffer_transaction(
    transactions: &mut TransactionContainer<TransactionState>,
    metrics: &mut LeaderSlotMetrics,
    allocator: &Allocator,
    priority: u64,
    transaction: TransactionState,
    nonce_address: Option<Pubkey>,
) {
    let num_transactions = transaction.num_transactions();
    match transactions.insert_with_nonce(priority, transaction, nonce_address) {
        Err(transaction) => {
            metrics.dropped_transactions = metrics
                .dropped_transactions
                .saturating_add(num_transactions);
            // SAFETY: rejection returns exclusive ownership.
            unsafe { transaction.free(allocator) };
        }
        Ok((_, removed)) => {
            metrics.buffered_transactions = metrics
                .buffered_transactions
                .saturating_add(num_transactions);
            if let Some(removed) = removed {
                let removed = removed.into_transaction();
                metrics.dropped_transactions = metrics
                    .dropped_transactions
                    .saturating_add(removed.num_transactions());
                // SAFETY: removal returns exclusive ownership.
                unsafe { removed.free(allocator) };
            }
        }
    }
}

fn response_is_valid(response: &CheckResponse) -> bool {
    const AGE_NONCE_FAILURE_FLAGS: u8 = age_nonce_check_flags::TOO_OLD
        | age_nonce_check_flags::INVALID_NONCE
        | age_nonce_check_flags::UNSUPPORTED_VERSION;

    response.parsing_and_sanitization_flags & parsing_and_sanitization_flags::FAILED == 0
        && response.age_nonce_check_flags & age_nonce_check_flags::PERFORMED != 0
        && response.age_nonce_check_flags & AGE_NONCE_FAILURE_FLAGS == 0
        && response.fee_payer_balance_flags & fee_payer_balance_flags::PERFORMED != 0
        && response.resolve_flags & resolve_flags::PERFORMED != 0
        && response.resolve_flags & resolve_flags::FAILED == 0
        && response.scheduling_details_flags & scheduling_details_flags::PERFORMED != 0
        && response.scheduling_details_flags & scheduling_details_flags::FAILED == 0
}

fn has_sufficient_fee_payer_balance(
    transaction_fee: u64,
    prioritization_fee: u64,
    balance: u64,
) -> bool {
    transaction_fee
        .checked_add(prioritization_fee)
        .is_some_and(|total_fee| total_fee <= balance)
}

fn calculate_priority(response: &CheckResponse, tpu_flags: u8) -> u64 {
    if tpu_flags & tpu_message_flags::IS_SIMPLE_VOTE != 0 {
        return u64::MAX;
    }
    let reward = response.prioritization_fee.saturating_add(
        response.transaction_fee.saturating_sub(
            response
                .transaction_fee
                .saturating_mul(BURN_PERCENT)
                .wrapping_div(100),
        ),
    );
    #[expect(clippy::arithmetic_side_effects, reason = "cost plus one is nonzero")]
    reward
        .saturating_mul(PRIORITY_MULTIPLIER)
        .wrapping_div(response.estimated_cost_units.saturating_add(1))
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::tests::setup,
        agave_scheduler_bindings::{
            CheckResponseRegion, SharablePubkeys, SharableTransactionRegion,
        },
        agave_scheduling_utils::responses_region::resolve_responses_from_iter,
        rts_alloc::Allocator,
        solana_message::{VersionedMessage, compiled_instruction::CompiledInstruction, v0},
        solana_pubkey::Pubkey,
        solana_signature::Signature,
        solana_svm_transaction::svm_message::SVMMessage,
        solana_transaction::versioned::VersionedTransaction,
        test_case::test_case,
    };

    #[test]
    fn fee_payer_balance_boundaries() {
        assert!(has_sufficient_fee_payer_balance(0, 0, 0));
        assert!(!has_sufficient_fee_payer_balance(100, 50, 149));
        assert!(has_sufficient_fee_payer_balance(100, 50, 150));
        assert!(has_sufficient_fee_payer_balance(100, 50, 151));
        assert!(!has_sufficient_fee_payer_balance(100, 0, 0));
        assert!(!has_sufficient_fee_payer_balance(0, 50, 49));
        assert!(has_sufficient_fee_payer_balance(u64::MAX, 0, u64::MAX));
        assert!(!has_sufficient_fee_payer_balance(u64::MAX, 1, u64::MAX));
    }

    fn make_response(allocator: &Allocator) -> CheckResponse {
        let ptr = allocator.allocate(size_of::<[Pubkey; 2]>() as u32).unwrap();
        // SAFETY: the allocation is aligned and sized for two pubkeys.
        unsafe {
            ptr.cast::<[Pubkey; 2]>()
                .write([Pubkey::from([3; 32]), Pubkey::from([4; 32])])
        };
        CheckResponse {
            parsing_and_sanitization_flags: 0,
            status_cache_check_flags: 0,
            age_nonce_check_flags: age_nonce_check_flags::PERFORMED,
            fee_payer_balance_flags: fee_payer_balance_flags::PERFORMED,
            resolve_flags: resolve_flags::PERFORMED,
            scheduling_details_flags: scheduling_details_flags::PERFORMED,
            included_slot: 0,
            transaction_fee: 100,
            prioritization_fee: 50,
            estimated_cost_units: 99,
            allocated_accounts_data_size: 123,
            balance_slot: 100,
            fee_payer_balance: 1_000_000,
            resolution_slot: 100,
            min_alt_deactivation_slot: u64::MAX,
            resolved_pubkeys: SharablePubkeys {
                // SAFETY: the pointer belongs to this allocator.
                offset: unsafe { allocator.offset(ptr) },
                num_pubkeys: 2,
            },
        }
    }

    fn make_message(
        scheduler: &mut Scheduler,
        response: Option<CheckResponse>,
    ) -> CheckWorkerToPackMessage {
        make_message_with_nonce(scheduler, response, false)
    }

    fn make_message_with_nonce(
        scheduler: &mut Scheduler,
        response: Option<CheckResponse>,
        nonce: bool,
    ) -> CheckWorkerToPackMessage {
        if let Some(response) = response {
            return make_batch_message(
                scheduler,
                nonce,
                &[(CheckBatchKind::Transaction, response)],
            );
        }
        let allocator = &scheduler.allocator;
        let transaction = allocate_transaction(allocator, nonce);
        let mut batch = RawCheckBatch::allocate(allocator).unwrap();
        // SAFETY: the initialized transaction allocation remains live until the handler frees it.
        unsafe {
            batch.try_push(
                transaction,
                TpuTransactionMeta {
                    flags: 0,
                    src_addr: [7; 16],
                    kind: CheckBatchKind::Transaction,
                },
            )
        }
        .unwrap();
        scheduler.check_queue.track_sent(1);
        CheckWorkerToPackMessage {
            batch: batch.to_sharable_transaction_batch_region(),
            processed_code: processed_codes::INVALID,
            responses: CheckResponseRegion {
                num_transaction_responses: 0,
                transaction_responses_offset: 0,
            },
        }
    }

    fn make_batch_message(
        scheduler: &mut Scheduler,
        nonce: bool,
        members: &[(CheckBatchKind, CheckResponse)],
    ) -> CheckWorkerToPackMessage {
        let allocator = &scheduler.allocator;
        let mut batch = RawCheckBatch::allocate(allocator).unwrap();
        for &(kind, _) in members {
            let transaction = allocate_transaction(allocator, nonce);
            // SAFETY: the initialized transaction allocation remains live until the handler frees it.
            unsafe {
                batch.try_push(
                    transaction,
                    TpuTransactionMeta {
                        flags: 0,
                        src_addr: [7; 16],
                        kind,
                    },
                )
            }
            .unwrap();
        }
        scheduler.check_queue.track_sent(members.len());
        CheckWorkerToPackMessage {
            batch: batch.to_sharable_transaction_batch_region(),
            processed_code: processed_codes::PROCESSED,
            responses: resolve_responses_from_iter(
                allocator,
                members.iter().map(|&(_, response)| response),
            )
            .unwrap(),
        }
    }

    fn make_bundle_message(
        scheduler: &mut Scheduler,
        nonce: bool,
        responses: &[CheckResponse],
    ) -> CheckWorkerToPackMessage {
        let members: Vec<_> = responses
            .iter()
            .map(|&response| (CheckBatchKind::Bundle, response))
            .collect();
        make_batch_message(scheduler, nonce, &members)
    }

    fn free_all(scheduler: &mut Scheduler) {
        while let Some(id) = scheduler.transactions.pop_highest() {
            let state = scheduler.transactions.remove(id).unwrap();
            // SAFETY: removal returns exclusive ownership of the transaction's allocations.
            unsafe { state.free(&scheduler.allocator) };
        }
    }

    fn allocate_transaction(allocator: &Allocator, nonce: bool) -> SharableTransactionRegion {
        let bytes = wincode::serialize(&VersionedTransaction {
            signatures: vec![Signature::default()],
            message: VersionedMessage::V0(v0::Message {
                header: solana_message::MessageHeader {
                    num_required_signatures: 1,
                    num_readonly_unsigned_accounts: u8::from(nonce),
                    ..Default::default()
                },
                account_keys: if nonce {
                    vec![
                        Pubkey::from([1; 32]),
                        Pubkey::from([5; 32]),
                        Pubkey::default(),
                    ]
                } else {
                    vec![Pubkey::from([1; 32])]
                },
                instructions: if nonce {
                    vec![CompiledInstruction {
                        program_id_index: 2,
                        accounts: vec![1],
                        data: 4u32.to_le_bytes().to_vec(),
                    }]
                } else {
                    vec![]
                },
                address_table_lookups: vec![v0::MessageAddressTableLookup {
                    account_key: Pubkey::from([2; 32]),
                    writable_indexes: vec![0],
                    readonly_indexes: vec![1],
                }],
                ..Default::default()
            }),
        })
        .unwrap();
        let ptr = allocator.allocate(bytes.len() as u32).unwrap();
        // SAFETY: the allocation has space for these bytes and does not overlap the source.
        unsafe { core::ptr::copy_nonoverlapping(bytes.as_ptr(), ptr.as_ptr(), bytes.len()) };
        SharableTransactionRegion {
            // SAFETY: the pointer belongs to this allocator.
            offset: unsafe { allocator.offset(ptr) },
            length: bytes.len() as u32,
        }
    }

    #[test]
    fn filters_static_and_lookup_account_keys() {
        for key in [Pubkey::from([1; 32]), Pubkey::from([3; 32])] {
            let (mut scheduler, _agave) = setup(2);
            scheduler.filter_keys.insert(key);
            let response = make_response(&scheduler.allocator);
            let message = make_message(&mut scheduler, Some(response));
            scheduler.handle_check_worker_response(message);

            assert_eq!(scheduler.transactions.len(), 0);
            assert_eq!(scheduler.leader_slot_metrics.dropped_transactions, 1);
            assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
        }
    }

    #[test]
    fn retains_transaction_and_metadata() {
        let (mut scheduler, _agave) = setup(2);
        let response = make_response(&scheduler.allocator);
        let message = make_message(&mut scheduler, Some(response));
        scheduler.handle_check_worker_response(message);

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(scheduler.transactions.len(), 1);
        let id = scheduler.transactions.pop_highest().unwrap();
        let state = scheduler.transactions.get(id).unwrap();
        let Payload::Transaction(payload) = &state.payload else {
            panic!("expected a transaction");
        };
        assert_eq!(payload.metadata.src_addr, [7; 16]);
        assert_eq!(state.cost, response.estimated_cost_units);
        assert_eq!(
            state.allocated_accounts_data_size,
            response.allocated_accounts_data_size
        );
        assert_eq!(
            payload.transaction.view.account_keys().get(1),
            Some(&Pubkey::from([3; 32]))
        );
        assert!(payload.transaction.view.is_writable(1));
        assert_eq!(
            payload.transaction.view.account_keys().get(2),
            Some(&Pubkey::from([4; 32]))
        );
        assert!(!payload.transaction.view.is_writable(2));
    }

    #[test]
    fn validated_nonce_replaces_lower_priority_queued_transaction() {
        let (mut scheduler, _agave) = setup(2);
        let mut first = make_response(&scheduler.allocator);
        first.age_nonce_check_flags |= age_nonce_check_flags::VALIDATED_NONCE;
        first.prioritization_fee = 1;
        let message = make_message_with_nonce(&mut scheduler, Some(first), true);
        scheduler.handle_check_worker_response(message);
        assert_eq!(scheduler.transactions.len(), 1);

        let mut second = make_response(&scheduler.allocator);
        second.age_nonce_check_flags |= age_nonce_check_flags::VALIDATED_NONCE;
        second.prioritization_fee = 100;
        second.estimated_cost_units = 100;
        let message = make_message_with_nonce(&mut scheduler, Some(second), true);
        scheduler.handle_check_worker_response(message);
        assert_eq!(scheduler.transactions.len(), 1);
        let id = scheduler.transactions.pop_highest().unwrap();
        assert_eq!(
            scheduler.transactions.get(id).unwrap().cost,
            second.estimated_cost_units
        );
        assert_eq!(scheduler.leader_slot_metrics.dropped_transactions, 1);
    }

    #[test]
    fn rejected_response_frees_allocations() {
        let (mut scheduler, _agave) = setup(2);
        scheduler.handle_leader_slot_metrics();
        let mut response = make_response(&scheduler.allocator);
        response.age_nonce_check_flags |= age_nonce_check_flags::TOO_OLD;
        let message = make_message(&mut scheduler, Some(response));
        scheduler.handle_check_worker_response(message);

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(scheduler.transactions.len(), 0);
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.buffered_transactions, 0);
        assert_eq!(metrics.dropped_transactions, 1);
    }

    #[test]
    fn insufficient_balance_frees_allocations() {
        for (transaction_fee, prioritization_fee, balance) in
            [(100, 50, 149), (100, 0, 0), (u64::MAX, 1, u64::MAX)]
        {
            let (mut scheduler, _agave) = setup(2);
            let mut response = make_response(&scheduler.allocator);
            response.transaction_fee = transaction_fee;
            response.prioritization_fee = prioritization_fee;
            response.fee_payer_balance = balance;
            let message = make_message(&mut scheduler, Some(response));
            scheduler.handle_check_worker_response(message);

            assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
            assert_eq!(scheduler.transactions.len(), 0);
            assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
        }
    }

    #[test]
    fn exact_balance_covers_fees() {
        let (mut scheduler, _agave) = setup(2);
        let mut response = make_response(&scheduler.allocator);
        response.fee_payer_balance = 150;
        let message = make_message(&mut scheduler, Some(response));
        scheduler.handle_check_worker_response(message);

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(scheduler.transactions.len(), 1);
        let id = scheduler.transactions.pop_highest().unwrap();
        let state = scheduler.transactions.remove(id).unwrap();
        // SAFETY: removal returns exclusive ownership of the transaction's allocations.
        unsafe { state.free(&scheduler.allocator) };
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn insufficient_balance_does_not_evict() {
        let (mut scheduler, _agave) = setup(2);
        scheduler.transactions = TransactionContainer::with_capacity(1);
        let response = make_response(&scheduler.allocator);
        let message = make_message(&mut scheduler, Some(response));
        scheduler.handle_check_worker_response(message);
        let retained_bytes = scheduler.allocator.outstanding_allocation_bytes();

        let mut response = make_response(&scheduler.allocator);
        response.prioritization_fee = 100;
        response.fee_payer_balance = 199;
        response.estimated_cost_units = 1;
        let message = make_message(&mut scheduler, Some(response));
        scheduler.handle_check_worker_response(message);

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(scheduler.transactions.len(), 1);
        assert_eq!(
            scheduler.allocator.outstanding_allocation_bytes(),
            retained_bytes
        );
        let id = scheduler.transactions.pop_highest().unwrap();
        let state = scheduler.transactions.remove(id).unwrap();
        assert_eq!(state.cost, 99);
        // SAFETY: removal returns exclusive ownership of the transaction's allocations.
        unsafe { state.free(&scheduler.allocator) };
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn unprocessed_message_frees_batch() {
        let (mut scheduler, _agave) = setup(2);
        scheduler.handle_leader_slot_metrics();
        let message = make_message(&mut scheduler, None);
        scheduler.handle_check_worker_response(message);

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(scheduler.transactions.len(), 0);
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
        assert_eq!(scheduler.leader_slot_metrics.dropped_transactions, 1);
    }

    #[test]
    fn eviction_and_rejection_do_not_leak() {
        let (mut scheduler, _agave) = setup(2);
        scheduler.handle_leader_slot_metrics();
        scheduler.transactions = TransactionContainer::with_capacity(1);
        let response = make_response(&scheduler.allocator);
        let message = make_message(&mut scheduler, Some(response));
        scheduler.handle_check_worker_response(message);
        let retained_bytes = scheduler.allocator.outstanding_allocation_bytes();

        // The higher fee evicts the original; the equal fee is rejected.
        for _ in 0..2 {
            let mut response = make_response(&scheduler.allocator);
            response.prioritization_fee = 100;
            let message = make_message(&mut scheduler, Some(response));
            scheduler.handle_check_worker_response(message);
            assert_eq!(scheduler.transactions.len(), 1);
            assert_eq!(
                scheduler.allocator.outstanding_allocation_bytes(),
                retained_bytes
            );
        }
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.buffered_transactions, 2);
        assert_eq!(metrics.dropped_transactions, 2);
    }

    #[test]
    fn limits_packets_per_iteration() {
        const TOTAL: usize = MAX_CHECK_RESPONSE_PACKETS_PER_ITERATION + 1;
        let (mut scheduler, agave) = setup(TOTAL.next_power_of_two());
        for _ in 0..TOTAL {
            let message = make_message(&mut scheduler, None);
            agave.check_workers[0]
                .check_worker_to_pack
                .try_write(message)
                .unwrap();
        }

        scheduler.handle_check_worker_responses();
        assert_eq!(scheduler.check_queue.outstanding_packets(), 1);
        scheduler.handle_check_worker_responses();
        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn buffers_bundle_as_one_entry() {
        let check_capacity = 2;
        let (mut scheduler, _agave) = setup(check_capacity);
        let bundle_size = 3;
        let responses: Vec<_> = (0..bundle_size)
            .map(|_| make_response(&scheduler.allocator))
            .collect();
        let nonce = false;
        let message = make_bundle_message(&mut scheduler, nonce, &responses);
        scheduler.handle_check_worker_response(message);

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(scheduler.transactions.len(), 1);
        let id = scheduler.transactions.pop_highest().unwrap();
        let state = scheduler.transactions.get(id).unwrap();
        assert!(state.is_bundle());
        assert_eq!(state.num_transactions(), bundle_size);
        assert_eq!(
            state.cost,
            responses
                .iter()
                .map(|response| response.estimated_cost_units)
                .sum::<u64>()
        );
        assert_eq!(
            state.allocated_accounts_data_size,
            responses
                .iter()
                .map(|response| response.allocated_accounts_data_size)
                .sum::<u64>()
        );
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.buffered_transactions, bundle_size);
        assert_eq!(metrics.dropped_transactions, 0);
        let state = scheduler.transactions.remove(id).unwrap();
        // SAFETY: removal returns exclusive ownership of the transaction's allocations.
        unsafe { state.free(&scheduler.allocator) };
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test_case(0; "first")]
    #[test_case(1; "middle")]
    #[test_case(2; "last")]
    fn drops_bundle_with_invalid_member(invalid_index: usize) {
        let check_capacity = 2;
        let (mut scheduler, _agave) = setup(check_capacity);
        let bundle_size = 3;
        let mut responses: Vec<_> = (0..bundle_size)
            .map(|_| make_response(&scheduler.allocator))
            .collect();
        responses[invalid_index].age_nonce_check_flags |= age_nonce_check_flags::TOO_OLD;
        let nonce = false;
        let message = make_bundle_message(&mut scheduler, nonce, &responses);
        scheduler.handle_check_worker_response(message);

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(scheduler.transactions.len(), 0);
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.buffered_transactions, 0);
        assert_eq!(metrics.dropped_transactions, bundle_size);
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn bundle_members_skip_nonce_dedup() {
        let check_capacity = 2;
        let (mut scheduler, _agave) = setup(check_capacity);
        let mut response = make_response(&scheduler.allocator);
        response.age_nonce_check_flags |= age_nonce_check_flags::VALIDATED_NONCE;
        let nonce = true;
        let message = make_message_with_nonce(&mut scheduler, Some(response), nonce);
        scheduler.handle_check_worker_response(message);

        let mut member = make_response(&scheduler.allocator);
        member.age_nonce_check_flags |= age_nonce_check_flags::VALIDATED_NONCE;
        let message = make_bundle_message(&mut scheduler, nonce, &[member]);
        scheduler.handle_check_worker_response(message);

        assert_eq!(scheduler.transactions.len(), 2);
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.buffered_transactions, 2);
        assert_eq!(metrics.dropped_transactions, 0);
        free_all(&mut scheduler);
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn bundle_eviction_counts_transactions() {
        let check_capacity = 2;
        let (mut scheduler, _agave) = setup(check_capacity);
        let container_capacity = 1;
        scheduler.transactions = TransactionContainer::with_capacity(container_capacity);
        let response = make_response(&scheduler.allocator);
        let message = make_message(&mut scheduler, Some(response));
        scheduler.handle_check_worker_response(message);

        let bundle_size = 3;
        let nonce = false;
        let num_bundles = 2;
        for _ in 0..num_bundles {
            let responses: Vec<_> = (0..bundle_size)
                .map(|_| make_response(&scheduler.allocator))
                .collect();
            let message = make_bundle_message(&mut scheduler, nonce, &responses);
            scheduler.handle_check_worker_response(message);
        }

        assert_eq!(scheduler.transactions.len(), 1);
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.buffered_transactions, 1 + bundle_size);
        assert_eq!(metrics.dropped_transactions, 1 + bundle_size);
        free_all(&mut scheduler);
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    #[should_panic(expected = "a bundle check batch must hold only bundle members")]
    fn bundle_batch_with_transaction_member_panics() {
        let check_capacity = 2;
        let (mut scheduler, _agave) = setup(check_capacity);
        let members = [
            (CheckBatchKind::Bundle, make_response(&scheduler.allocator)),
            (
                CheckBatchKind::Transaction,
                make_response(&scheduler.allocator),
            ),
        ];
        let nonce = false;
        let message = make_batch_message(&mut scheduler, nonce, &members);
        scheduler.handle_check_worker_response(message);
    }
}
