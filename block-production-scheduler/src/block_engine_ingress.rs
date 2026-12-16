use {
    crate::{
        Scheduler,
        block_engine_verifier::{MAX_BUNDLE_MEMBERS, VerifiedMessage},
        check_batch::{CheckBatchKind, CheckQueue, TpuTransactionMeta},
        tpu_ingress::should_accept_packets,
    },
    agave_scheduling_utils::transaction_ptr::{OwnedTransactionPtr, TransactionPtr},
    core::num::NonZeroUsize,
    rts_alloc::Allocator,
    solana_perf::packet::{BytesPacket, BytesPacketBatch},
};

const MAX_BLOCK_ENGINE_PACKETS_PER_ITERATION: NonZeroUsize = NonZeroUsize::new(256).unwrap();
const BLOCK_ENGINE_PACKET_META: TpuTransactionMeta = TpuTransactionMeta {
    flags: 0,
    src_addr: [0; 16],
    kind: CheckBatchKind::Transaction,
};
const BLOCK_ENGINE_BUNDLE_META: TpuTransactionMeta = TpuTransactionMeta {
    flags: 0,
    src_addr: [0; 16],
    kind: CheckBatchKind::Bundle,
};

impl Scheduler {
    pub(super) fn handle_block_engine_ingress(&mut self) {
        let Some(receiver) = self.block_engine_receiver.as_mut() else {
            return;
        };
        let accept_packets = should_accept_packets(&self.state);
        let metrics = &mut self.leader_slot_metrics;
        let mut received = 0;
        while received < MAX_BLOCK_ENGINE_PACKETS_PER_ITERATION.get() {
            // Unlike TPU, keep messages queued while checks are saturated.
            if accept_packets && !self.check_queue.has_capacity() {
                break;
            }
            let Some(message) = receiver.try_read() else {
                break;
            };
            match message {
                VerifiedMessage::Packets(batch) => {
                    received = received.saturating_add(batch.len());
                    let mut transactions = batch.iter().filter_map(|packet| {
                        Some((
                            copy_to_allocator(&self.allocator, packet)?,
                            BLOCK_ENGINE_PACKET_META,
                        ))
                    });
                    let sent_packets = if accept_packets {
                        self.check_queue
                            .dispatch(&self.allocator, &mut transactions)
                    } else {
                        0
                    };
                    metrics.block_engine_packets =
                        metrics.block_engine_packets.saturating_add(batch.len());
                    metrics.block_engine_dropped_packets = metrics
                        .block_engine_dropped_packets
                        .saturating_add(batch.len().saturating_sub(sent_packets));
                }
                VerifiedMessage::Bundle(bundle) => {
                    received = received.saturating_add(bundle.len());
                    metrics.block_engine_bundles = metrics.block_engine_bundles.saturating_add(1);
                    let sent = accept_packets
                        && (1..=MAX_BUNDLE_MEMBERS).contains(&bundle.len())
                        && copy_and_dispatch_bundle(
                            &mut self.check_queue,
                            &self.allocator,
                            &bundle,
                        );
                    if !sent {
                        metrics.block_engine_dropped_bundles =
                            metrics.block_engine_dropped_bundles.saturating_add(1);
                    }
                }
            }
        }
    }
}

fn copy_and_dispatch_bundle(
    check_queue: &mut CheckQueue,
    allocator: &Allocator,
    bundle: &BytesPacketBatch,
) -> bool {
    let mut members = [const { None }; MAX_BUNDLE_MEMBERS];
    let all_copied = members
        .iter_mut()
        .zip(bundle.iter())
        .all(|(member, packet)| {
            *member = copy_to_allocator(allocator, packet);
            member.is_some()
        });
    if !all_copied {
        return false;
    }
    let mut members = members
        .into_iter()
        .flatten()
        .map(|member| (member, BLOCK_ENGINE_BUNDLE_META));
    check_queue.dispatch_bundle(allocator, &mut members) != 0
}

fn copy_to_allocator<'a>(
    allocator: &'a Allocator,
    packet: &BytesPacket,
) -> Option<OwnedTransactionPtr<'a>> {
    let data = packet.data(..)?;
    let size = u32::try_from(data.len()).ok()?;
    let ptr = allocator.allocate(size)?;
    // SAFETY: the fresh allocation holds `data.len()` bytes, is exclusively ours and does not
    // overlap `data`.
    unsafe {
        core::ptr::copy_nonoverlapping(data.as_ptr(), ptr.as_ptr(), data.len());
        Some(OwnedTransactionPtr::new(
            TransactionPtr::from_raw_parts(ptr, data.len()),
            allocator,
        ))
    }
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::{
            check_batch::{CHECK_FLAGS, MAX_PACKETS_PER_CHECK_BATCH, RawCheckBatch},
            progress_tracker::SchedulerState,
            tests::{setup, setup_with_capacities},
        },
        agave_scheduler_handshake::AgaveSession,
        core::ptr::NonNull,
        shaq::spsc::Producer,
        solana_perf::packet::BytesPacketBatch,
        std::assert_matches,
        test_case::test_case,
    };

    fn connect(scheduler: &mut Scheduler) -> Producer<VerifiedMessage> {
        let (producer, consumer) = shaq::spsc::pair(64).unwrap();
        scheduler.block_engine_receiver = Some(consumer);
        producer
    }

    fn payloads(count: usize) -> Vec<Vec<u8>> {
        (0..count).map(|index| vec![index as u8; 8]).collect()
    }

    fn batch_of(payloads: &[Vec<u8>]) -> BytesPacketBatch {
        payloads
            .iter()
            .map(|payload| BytesPacket::from_bytes(None, payload.clone()))
            .collect()
    }

    fn next_queued(scheduler: &mut Scheduler) -> Option<VerifiedMessage> {
        scheduler.block_engine_receiver.as_mut().unwrap().try_read()
    }

    fn drain_checks(
        scheduler: &Scheduler,
        agave: &AgaveSession,
        expected_meta: TpuTransactionMeta,
    ) -> Vec<Vec<u8>> {
        let mut transactions = Vec::new();
        while let Some(message) = agave.check_workers[0].pack_to_check_worker.try_read() {
            assert_eq!(message.flags, CHECK_FLAGS);
            // SAFETY: no workers run here; the batch is exclusively owned by this test.
            let batch = unsafe {
                RawCheckBatch::from_sharable_transaction_batch_region(
                    &message.batch,
                    &scheduler.allocator,
                )
            };
            for (transaction, meta) in batch.iter() {
                assert_eq!(meta, expected_meta);
                transactions.push(transaction.as_ref().to_vec());
            }
            // SAFETY: this test exclusively owns the batch and its transactions.
            unsafe { batch.free_with_transactions() };
        }
        transactions
    }

    fn exhaust_allocator(scheduler: &Scheduler) -> Vec<NonNull<u8>> {
        core::iter::from_fn(|| scheduler.allocator.allocate(8)).collect()
    }

    fn release(scheduler: &Scheduler, allocations: Vec<NonNull<u8>>) {
        for allocation in allocations {
            // SAFETY: each allocation is uniquely owned by this test and has not been freed.
            unsafe { scheduler.allocator.free(allocation) };
        }
    }

    #[test]
    fn ignores_missing_block_engine() {
        let check_capacity = 4;
        let (mut scheduler, agave) = setup(check_capacity);
        scheduler.handle_block_engine_ingress();
        assert!(drain_checks(&scheduler, &agave, BLOCK_ENGINE_PACKET_META).is_empty());
    }

    #[test]
    fn forwards_packets_to_checks() {
        let check_capacity = 4;
        let (mut scheduler, agave) = setup(check_capacity);
        let mut block_engine = connect(&mut scheduler);
        let payloads = payloads(MAX_PACKETS_PER_CHECK_BATCH + 1);
        let batch = batch_of(&payloads);
        block_engine
            .try_write(VerifiedMessage::Packets(batch))
            .unwrap();

        scheduler.handle_block_engine_ingress();

        assert_eq!(scheduler.check_queue.outstanding_batches(), 2);
        assert_eq!(scheduler.check_queue.outstanding_packets(), payloads.len());
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.block_engine_packets, payloads.len());
        assert_eq!(metrics.block_engine_dropped_packets, 0);
        assert_eq!(
            drain_checks(&scheduler, &agave, BLOCK_ENGINE_PACKET_META),
            payloads
        );
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn drains_and_drops_when_not_accepting() {
        let check_capacity = 4;
        let (mut scheduler, agave) = setup(check_capacity);
        scheduler.state = SchedulerState::new();
        let mut block_engine = connect(&mut scheduler);
        let num_packets = 3;
        let packets = batch_of(&payloads(num_packets));
        let bundle_size = 2;
        let bundle = batch_of(&payloads(bundle_size));
        block_engine
            .try_write(VerifiedMessage::Packets(packets))
            .unwrap();
        block_engine
            .try_write(VerifiedMessage::Bundle(bundle))
            .unwrap();

        scheduler.handle_block_engine_ingress();

        assert_matches!(next_queued(&mut scheduler), None);
        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.block_engine_packets, num_packets);
        assert_eq!(metrics.block_engine_dropped_packets, num_packets);
        assert_eq!(metrics.block_engine_dropped_bundles, 1);
        assert!(drain_checks(&scheduler, &agave, BLOCK_ENGINE_PACKET_META).is_empty());
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn leaves_messages_queued_when_checks_are_saturated() {
        let check_capacity = 4;
        let check_response_capacity = 1;
        let worker_count = 1;
        let execution_request_capacity = 2;
        let execution_response_capacity = 2;
        let (mut scheduler, agave) = setup_with_capacities(
            check_capacity,
            check_response_capacity,
            worker_count,
            execution_request_capacity,
            execution_response_capacity,
        );
        let mut block_engine = connect(&mut scheduler);
        let payloads = payloads(MAX_PACKETS_PER_CHECK_BATCH + 1);
        let first = batch_of(&payloads);
        let second = batch_of(&payloads[..1]);
        block_engine
            .try_write(VerifiedMessage::Packets(first))
            .unwrap();
        block_engine
            .try_write(VerifiedMessage::Packets(second))
            .unwrap();

        scheduler.handle_block_engine_ingress();

        // The first message fills the only response slot; its remainder is dropped and the
        // second message waits for capacity.
        assert_matches!(
            next_queued(&mut scheduler),
            Some(VerifiedMessage::Packets(_))
        );
        assert_matches!(next_queued(&mut scheduler), None);
        assert_eq!(scheduler.check_queue.outstanding_batches(), 1);
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.block_engine_packets, payloads.len());
        assert_eq!(metrics.block_engine_dropped_packets, 1);
        assert_eq!(
            drain_checks(&scheduler, &agave, BLOCK_ENGINE_PACKET_META),
            payloads[..MAX_PACKETS_PER_CHECK_BATCH]
        );
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn forwards_bundle_as_one_check_batch() {
        let check_capacity = 4;
        let (mut scheduler, agave) = setup(check_capacity);
        let mut block_engine = connect(&mut scheduler);
        let bundle_size = 3;
        let payloads = payloads(bundle_size);
        let bundle = batch_of(&payloads);
        block_engine
            .try_write(VerifiedMessage::Bundle(bundle))
            .unwrap();

        scheduler.handle_block_engine_ingress();

        assert_matches!(next_queued(&mut scheduler), None);
        assert_eq!(scheduler.check_queue.outstanding_batches(), 1);
        assert_eq!(scheduler.check_queue.outstanding_packets(), payloads.len());
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.block_engine_bundles, 1);
        assert_eq!(metrics.block_engine_dropped_bundles, 0);
        assert_eq!(
            drain_checks(&scheduler, &agave, BLOCK_ENGINE_BUNDLE_META),
            payloads
        );
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test_case(0; "empty")]
    #[test_case(MAX_BUNDLE_MEMBERS + 1; "oversized")]
    fn drops_bundle_with_invalid_size(members: usize) {
        let check_capacity = 4;
        let (mut scheduler, agave) = setup(check_capacity);
        let mut block_engine = connect(&mut scheduler);
        let bundle = batch_of(&payloads(members));
        block_engine
            .try_write(VerifiedMessage::Bundle(bundle))
            .unwrap();

        scheduler.handle_block_engine_ingress();

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.block_engine_bundles, 1);
        assert_eq!(metrics.block_engine_dropped_bundles, 1);
        assert!(drain_checks(&scheduler, &agave, BLOCK_ENGINE_BUNDLE_META).is_empty());
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test_case(1; "member_copy_fails")]
    #[test_case(2; "check_batch_allocation_fails")]
    fn frees_bundle_when_allocation_fails(free_slots: usize) {
        let check_capacity = 4;
        let (mut scheduler, agave) = setup(check_capacity);
        let mut block_engine = connect(&mut scheduler);
        let mut allocations = exhaust_allocator(&scheduler);
        let freed = allocations.split_off(allocations.len().checked_sub(free_slots).unwrap());
        release(&scheduler, freed);
        let bundle_size = 2;
        let bundle = batch_of(&payloads(bundle_size));
        block_engine
            .try_write(VerifiedMessage::Bundle(bundle))
            .unwrap();

        scheduler.handle_block_engine_ingress();

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(
            scheduler.leader_slot_metrics.block_engine_dropped_bundles,
            1
        );
        assert!(drain_checks(&scheduler, &agave, BLOCK_ENGINE_BUNDLE_META).is_empty());
        let reclaimed = exhaust_allocator(&scheduler);
        assert_eq!(reclaimed.len(), free_slots);
        release(&scheduler, reclaimed);
        release(&scheduler, allocations);
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn leaves_bundle_queued_when_checks_are_saturated() {
        let check_capacity = 4;
        let check_response_capacity = 1;
        let worker_count = 1;
        let execution_request_capacity = 2;
        let execution_response_capacity = 2;
        let (mut scheduler, agave) = setup_with_capacities(
            check_capacity,
            check_response_capacity,
            worker_count,
            execution_request_capacity,
            execution_response_capacity,
        );
        let mut block_engine = connect(&mut scheduler);
        let num_packets = 1;
        let packets = payloads(num_packets);
        let bundle_size = 2;
        let bundle = batch_of(&payloads(bundle_size));
        let packet_batch = batch_of(&packets);
        block_engine
            .try_write(VerifiedMessage::Packets(packet_batch))
            .unwrap();
        block_engine
            .try_write(VerifiedMessage::Bundle(bundle))
            .unwrap();

        scheduler.handle_block_engine_ingress();

        assert_matches!(
            next_queued(&mut scheduler),
            Some(VerifiedMessage::Bundle(_))
        );
        let metrics = &scheduler.leader_slot_metrics;
        assert_eq!(metrics.block_engine_bundles, 0);
        assert_eq!(metrics.block_engine_dropped_bundles, 0);
        assert_eq!(
            drain_checks(&scheduler, &agave, BLOCK_ENGINE_PACKET_META),
            packets
        );
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn limits_packets_per_iteration() {
        let check_capacity = 64;
        let (mut scheduler, agave) = setup(check_capacity);
        let mut block_engine = connect(&mut scheduler);
        let batch = batch_of(&payloads(MAX_PACKETS_PER_CHECK_BATCH));
        let messages =
            MAX_BLOCK_ENGINE_PACKETS_PER_ITERATION.get() / MAX_PACKETS_PER_CHECK_BATCH + 1;
        for _ in 0..messages {
            block_engine
                .try_write(VerifiedMessage::Packets(batch.clone()))
                .unwrap();
        }

        scheduler.handle_block_engine_ingress();
        assert_eq!(
            scheduler.leader_slot_metrics.block_engine_packets,
            MAX_BLOCK_ENGINE_PACKETS_PER_ITERATION.get()
        );

        scheduler.handle_block_engine_ingress();
        assert_eq!(
            scheduler.leader_slot_metrics.block_engine_packets,
            messages * MAX_PACKETS_PER_CHECK_BATCH
        );
        assert_matches!(next_queued(&mut scheduler), None);
        assert_eq!(
            drain_checks(&scheduler, &agave, BLOCK_ENGINE_PACKET_META).len(),
            messages * MAX_PACKETS_PER_CHECK_BATCH
        );
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn frees_packets_when_allocation_fails() {
        let check_capacity = 4;
        let (mut scheduler, agave) = setup(check_capacity);
        let mut block_engine = connect(&mut scheduler);
        let allocations = exhaust_allocator(&scheduler);
        let num_packets = 2;
        let packets = batch_of(&payloads(num_packets));
        block_engine
            .try_write(VerifiedMessage::Packets(packets))
            .unwrap();

        scheduler.handle_block_engine_ingress();

        assert_eq!(scheduler.check_queue.outstanding_packets(), 0);
        assert_eq!(
            scheduler.leader_slot_metrics.block_engine_dropped_packets,
            num_packets
        );
        assert!(drain_checks(&scheduler, &agave, BLOCK_ENGINE_PACKET_META).is_empty());
        release(&scheduler, allocations);
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }
}
