use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};

#[derive(Debug, Default)]
pub struct BlockEngineClientMetrics {
    pub(crate) session_interruptions: AtomicUsize,
    pub(crate) received_packets: AtomicUsize,
    pub(crate) rejected_packets: AtomicUsize,
    pub(crate) dropped_packets: AtomicUsize,
    pub(crate) received_bundles: AtomicUsize,
    pub(crate) rejected_bundles: AtomicUsize,
    pub(crate) dropped_bundles: AtomicUsize,
    pub(crate) fee_info_failures: AtomicUsize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct BlockEngineClientMetricsSnapshot {
    pub session_interruptions: usize,
    pub received_packets: usize,
    pub rejected_packets: usize,
    pub dropped_packets: usize,
    pub received_bundles: usize,
    pub rejected_bundles: usize,
    pub dropped_bundles: usize,
    pub fee_info_failures: usize,
}

impl BlockEngineClientMetrics {
    /// Returns a snapshot since the previous `take` call and resets the counts of this [`BlockEngineClientMetrics`]
    pub fn take(&self) -> BlockEngineClientMetricsSnapshot {
        BlockEngineClientMetricsSnapshot {
            session_interruptions: self.session_interruptions.swap(0, Relaxed),
            received_packets: self.received_packets.swap(0, Relaxed),
            rejected_packets: self.rejected_packets.swap(0, Relaxed),
            dropped_packets: self.dropped_packets.swap(0, Relaxed),
            received_bundles: self.received_bundles.swap(0, Relaxed),
            rejected_bundles: self.rejected_bundles.swap(0, Relaxed),
            dropped_bundles: self.dropped_bundles.swap(0, Relaxed),
            fee_info_failures: self.fee_info_failures.swap(0, Relaxed),
        }
    }
}
