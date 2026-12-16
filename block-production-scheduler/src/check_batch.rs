use {
    agave_scheduler_bindings::{PackToCheckWorkerMessage, check_message_flags},
    agave_scheduling_utils::transaction_ptr::{OwnedTransactionPtr, TransactionPtrBatch},
    core::mem::ManuallyDrop,
    rts_alloc::Allocator,
};

pub(super) const MAX_PACKETS_PER_CHECK_BATCH: usize = 16;
pub(super) const CHECK_FLAGS: u16 = check_message_flags::AGE_NONCE_CHECKS
    | check_message_flags::LOAD_FEE_PAYER_BALANCE
    | check_message_flags::LOAD_ADDRESS_LOOKUP_TABLES
    | check_message_flags::CALCULATE_SCHEDULING_DETAILS;

pub(super) type RawCheckBatch<'a> =
    TransactionPtrBatch<'a, TpuTransactionMeta, MAX_PACKETS_PER_CHECK_BATCH>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(C)]
pub(super) struct TpuTransactionMeta {
    pub(super) flags: u8,
    pub(super) src_addr: [u8; 16],
    pub(super) kind: CheckBatchKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(super) enum CheckBatchKind {
    Transaction,
    Bundle,
}

/// Sends batches to check workers and tracks those awaiting a response.
pub(super) struct CheckQueue {
    sender: shaq::mpmc::Producer<PackToCheckWorkerMessage>,
    /// Minimum response queue capacity requested during the handshake.
    response_capacity: usize,
    outstanding_batches: usize,
    outstanding_packets: usize,
}

impl CheckQueue {
    pub(super) fn new(
        sender: shaq::mpmc::Producer<PackToCheckWorkerMessage>,
        response_capacity: usize,
    ) -> Self {
        Self {
            sender,
            response_capacity,
            outstanding_batches: 0,
            outstanding_packets: 0,
        }
    }

    pub(super) fn outstanding_packets(&self) -> usize {
        self.outstanding_packets
    }

    /// Returns whether another batch has a reserved response queue slot.
    pub(super) fn has_capacity(&self) -> bool {
        self.outstanding_batches < self.response_capacity
    }

    /// Returns the number of packets sent.
    ///
    /// Stops when every possible response has a reserved queue slot, or at the first failure.
    /// Transactions already taken for a batch that fails to allocate, fill or send are freed,
    /// the rest remain in the iterator.
    pub(super) fn dispatch<'a>(
        &mut self,
        allocator: &'a Allocator,
        transactions: &mut impl Iterator<Item = (OwnedTransactionPtr<'a>, TpuTransactionMeta)>,
    ) -> usize {
        let mut sent_packets = 0usize;
        'batches: while self.has_capacity() {
            let Some(first) = transactions.next() else {
                break;
            };
            let Some(mut batch) = CheckBatch::allocate(allocator) else {
                break;
            };
            let members = core::iter::once(first)
                .chain(transactions.by_ref().take(MAX_PACKETS_PER_CHECK_BATCH - 1));
            for (transaction, metadata) in members {
                if !batch.try_push(transaction, metadata) {
                    break 'batches;
                }
            }
            let Some(count) = batch.try_send(&self.sender) else {
                break;
            };
            self.outstanding_batches = self.outstanding_batches.wrapping_add(1);
            self.outstanding_packets = self.outstanding_packets.saturating_add(count);
            sent_packets = sent_packets.saturating_add(count);
        }
        sent_packets
    }

    pub(super) fn dispatch_bundle<'a>(
        &mut self,
        allocator: &'a Allocator,
        bundle_txs: &mut impl Iterator<Item = (OwnedTransactionPtr<'a>, TpuTransactionMeta)>,
    ) -> usize {
        let Some(mut batch) = CheckBatch::allocate(allocator) else {
            return 0;
        };
        for (transaction, metadata) in bundle_txs {
            if !batch.try_push(transaction, metadata) {
                return 0;
            }
        }

        let Some(count) = batch.try_send(&self.sender) else {
            return 0;
        };

        self.outstanding_batches = self.outstanding_batches.wrapping_add(1);
        self.outstanding_packets = self.outstanding_packets.saturating_add(count);

        count
    }

    /// Releases the slot of a batch returned by a check worker.
    pub(super) fn complete(&mut self, batch: &RawCheckBatch) {
        self.outstanding_batches = self
            .outstanding_batches
            .checked_sub(1)
            .expect("check response must have an outstanding batch");
        self.outstanding_packets = self.outstanding_packets.saturating_sub(batch.len());
    }

    #[cfg(test)]
    pub(super) fn outstanding_batches(&self) -> usize {
        self.outstanding_batches
    }

    #[cfg(test)]
    pub(super) fn sender(&self) -> &shaq::mpmc::Producer<PackToCheckWorkerMessage> {
        &self.sender
    }

    /// Counts a batch a test sent without [`Self::dispatch`].
    #[cfg(test)]
    pub(super) fn track_sent(&mut self, packets: usize) {
        self.outstanding_batches = self.outstanding_batches.wrapping_add(1);
        self.outstanding_packets = self.outstanding_packets.saturating_add(packets);
    }
}

/// Owns a batch container and its transactions, freeing both on drop unless sent to a queue.
struct CheckBatch<'a> {
    batch: ManuallyDrop<RawCheckBatch<'a>>,
}

impl<'a> CheckBatch<'a> {
    fn allocate(allocator: &'a Allocator) -> Option<Self> {
        RawCheckBatch::allocate(allocator).map(|batch| Self {
            batch: ManuallyDrop::new(batch),
        })
    }

    /// Transfers ownership to the batch, or drops the transaction if full.
    fn try_push(&mut self, transaction: OwnedTransactionPtr<'a>, meta: TpuTransactionMeta) -> bool {
        // SAFETY: the transaction owns initialized bytes in this allocator. On success the
        // batch takes ownership and keeps those bytes alive.
        if unsafe { self.batch.try_push(transaction.to_region(), meta) }.is_err() {
            return false;
        }
        let _ = transaction.into_inner();
        true
    }

    /// Returns the number of packets sent, or drops the batch on failure.
    ///
    /// On success, the scheduler must free the batch and transactions only after receiving
    /// the worker response.
    fn try_send(self, queue: &shaq::mpmc::Producer<PackToCheckWorkerMessage>) -> Option<usize> {
        let count = self.batch.len();
        let message = PackToCheckWorkerMessage {
            batch: self.batch.to_sharable_transaction_batch_region(),
            flags: CHECK_FLAGS,
        };
        queue.try_write(message).ok()?;
        core::mem::forget(self);
        Some(count)
    }
}

impl Drop for CheckBatch<'_> {
    fn drop(&mut self) {
        // SAFETY: this wrapper owns the container and its transactions. The inner batch is taken
        // only during drop and is never accessed again.
        let batch = unsafe { ManuallyDrop::take(&mut self.batch) };
        // SAFETY: this wrapper exclusively owns the batch and its transaction allocations.
        unsafe { batch.free_with_transactions() };
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*, crate::tests::setup_with_capacities,
        agave_scheduler_bindings::SharableTransactionRegion,
    };

    fn transaction(allocator: &Allocator) -> OwnedTransactionPtr<'_> {
        let ptr = allocator.allocate(1).unwrap();
        // SAFETY: the freshly allocated byte is writable, belongs to this allocator, and is
        // exclusively owned by the returned pointer.
        unsafe {
            ptr.write(0);
            OwnedTransactionPtr::from_region(
                SharableTransactionRegion {
                    offset: allocator.offset(ptr),
                    length: 1,
                },
                allocator,
            )
        }
    }

    #[test]
    fn dispatch_stops_at_response_capacity_and_leaves_unsent_transactions() {
        let (mut scheduler, agave) = setup_with_capacities(4, 1, 1, 2, 2);
        let meta = TpuTransactionMeta {
            flags: 0,
            src_addr: [0; 16],
            kind: CheckBatchKind::Transaction,
        };
        let mut transactions = (0..2 * MAX_PACKETS_PER_CHECK_BATCH + 1)
            .map(|_| (transaction(&scheduler.allocator), meta));

        let sent_packets = scheduler
            .check_queue
            .dispatch(&scheduler.allocator, &mut transactions);
        assert_eq!(sent_packets, MAX_PACKETS_PER_CHECK_BATCH);
        assert_eq!(scheduler.check_queue.outstanding_batches(), 1);
        assert_eq!(
            scheduler.check_queue.outstanding_packets(),
            MAX_PACKETS_PER_CHECK_BATCH
        );
        assert_eq!(transactions.count(), MAX_PACKETS_PER_CHECK_BATCH + 1);

        let receiver = &agave.check_workers[0].pack_to_check_worker;
        let message = receiver.try_read().unwrap();
        assert_eq!(message.flags, CHECK_FLAGS);
        assert!(receiver.try_read().is_none());
        // SAFETY: no workers run here. The received batch is exclusively owned by this test.
        let batch = unsafe {
            RawCheckBatch::from_sharable_transaction_batch_region(
                &message.batch,
                &scheduler.allocator,
            )
        };
        assert_eq!(batch.len(), MAX_PACKETS_PER_CHECK_BATCH);
        scheduler.check_queue.complete(&batch);
        assert_eq!(scheduler.check_queue.outstanding_batches(), 0);
        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        // SAFETY: this test exclusively owns the batch and its transactions.
        unsafe { batch.free_with_transactions() };
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }
}
