#![cfg(feature = "agave-unstable-api")]
#![cfg(unix)]

use {
    crate::{
        block_engine_verifier::{VerifiedMessage, spawn_verifier},
        check_batch::CheckQueue,
        check_response::TransactionState,
        in_flight_tracker::InFlightTracker,
        leader_slot_metrics::LeaderSlotMetrics,
        progress_tracker::SchedulerState,
        schedule::SchedulerScratch,
        scheduling_details::SchedulingDetails,
        transaction_container::TransactionContainer,
    },
    agave_block_engine_client::{
        BlockEngineClient, BlockEngineClientConfig, BlockEngineClientMetrics,
    },
    agave_reserved_account_keys::ReservedAccountKeys,
    agave_scheduler_bindings::{CheckWorkerToPackMessage, ProgressMessage, TpuToPackMessage},
    agave_scheduler_handshake::{
        ClientCheckWorkerSession, ClientHandshakeError, ClientSession, ClientWorkerSession, client,
    },
    agave_scheduling_utils::{
        cost_pacer::CostPacer, thread_aware_account_locks::ThreadAwareAccountLocks,
    },
    core::{
        sync::atomic::{AtomicBool, Ordering},
        time::Duration,
    },
    log::{debug, info, warn},
    rts_alloc::Allocator,
    solana_clock::Slot,
    solana_keypair::read_keypair_file,
    solana_pubkey::{Pubkey, PubkeyHasherBuilder},
    std::{
        collections::HashSet,
        io::{self, ErrorKind},
        path::PathBuf,
        sync::Arc,
        thread::{self, JoinHandle},
        time::Instant,
    },
    thiserror::Error,
    tokio_util::sync::CancellationToken,
};

const CONNECTION_RETRY_INTERVAL: Duration = Duration::from_millis(100);

type BlockEngineReceiver = shaq::spsc::Consumer<VerifiedMessage>;

mod block_engine_ingress;
mod block_engine_verifier;
mod check_batch;
mod check_response;
mod config;
mod execution_response;
mod in_flight_tracker;
mod leader_slot_metrics;
mod progress_tracker;
mod resolved_transaction;
mod schedule;
mod scheduling_details;
mod tpu_ingress;
#[cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "additional container operations are used by upcoming execution handling"
    )
)]
mod transaction_container;

#[cfg(test)]
mod tests;

pub use config::{BlockEngineConfig, Config, SchedulerConfig, SessionConfig};

struct Scheduler {
    state: SchedulerState,
    leader_slot_metrics: LeaderSlotMetrics,
    scheduling_details: SchedulingDetails,
    scheduling_slot: Option<Slot>,
    cost_pacer: Option<CostPacer>,
    /// Estimated CUs dispatched in the current scheduling slot, used for pacing.
    scheduled_cost: u64,
    /// Transactions held out of the priority queue until the next scheduling slot.
    deferred_execution: Vec<usize>,
    execution_margin: Duration,
    allocator: Allocator,
    tpu_receiver: shaq::spsc::Consumer<TpuToPackMessage>,
    progress_receiver: shaq::spsc::Consumer<ProgressMessage>,
    check_queue: CheckQueue,
    transactions: TransactionContainer<TransactionState>,
    scheduling_scratch: SchedulerScratch,
    filter_keys: HashSet<Pubkey, PubkeyHasherBuilder>,
    reserved_account_keys: HashSet<Pubkey, PubkeyHasherBuilder>,
    check_receiver: shaq::mpmc::Consumer<CheckWorkerToPackMessage>,
    workers: Vec<ClientWorkerSession>,
    in_flight: InFlightTracker,
    account_locks: ThreadAwareAccountLocks,
    max_cost_units_per_worker: u64,
    max_cost_units_per_batch: u64,
    target_entry_bytes_per_batch: u64,
    block_engine: Option<BlockEngineFeed>,
}

impl Scheduler {
    fn new(
        session: ClientSession,
        check_response_capacity: usize,
        filter_keys: HashSet<Pubkey, PubkeyHasherBuilder>,
        transaction_state_capacity: usize,
        execution_margin: Duration,
        max_cost_units_per_worker: u64,
        max_cost_units_per_batch: u64,
        target_entry_bytes_per_batch: u64,
        block_engine: Option<BlockEngineFeed>,
    ) -> Result<Self, ClientHandshakeError> {
        let ClientSession {
            allocator,
            tpu_to_pack,
            progress_tracker,
            workers,
            check_workers,
            ..
        } = session;
        let ClientCheckWorkerSession {
            pack_to_check_worker,
            check_worker_to_pack,
        } = check_workers.ok_or(ClientHandshakeError::ProtocolViolation)?;

        Ok(Self {
            state: SchedulerState::new(),
            leader_slot_metrics: LeaderSlotMetrics::default(),
            scheduling_details: SchedulingDetails::default(),
            scheduling_slot: None,
            cost_pacer: None,
            scheduled_cost: 0,
            deferred_execution: Vec::with_capacity(transaction_state_capacity),
            execution_margin,
            allocator,
            tpu_receiver: tpu_to_pack,
            progress_receiver: progress_tracker,
            check_queue: CheckQueue::new(pack_to_check_worker, check_response_capacity),
            transactions: TransactionContainer::with_capacity(transaction_state_capacity),
            scheduling_scratch: SchedulerScratch::new(transaction_state_capacity),
            filter_keys,
            reserved_account_keys: ReservedAccountKeys::default().active.into_iter().collect(),
            check_receiver: check_worker_to_pack,
            in_flight: InFlightTracker::new(workers.len()),
            account_locks: ThreadAwareAccountLocks::new(workers.len()),
            max_cost_units_per_worker,
            max_cost_units_per_batch,
            target_entry_bytes_per_batch,
            workers,
            block_engine,
        })
    }

    fn run_iteration(&mut self) {
        self.handle_leader_progress();
        self.handle_execution_worker_responses();
        self.handle_leader_slot_metrics();
        self.handle_slot_change();
        self.handle_check_worker_responses();
        self.handle_tpu_ingress();
        self.handle_block_engine_ingress();
        let budget = self.pacing_budget(Instant::now(), self.scheduled_cost);
        self.schedule(budget);
        self.scheduling_details.maybe_report();
        core::hint::spin_loop();
    }

    fn handle_leader_progress(&mut self) {
        self.state.drain_progress(&mut self.progress_receiver);
    }

    fn handle_slot_change(&mut self) {
        let SchedulerState::LeaderReady {
            slot,
            remaining_cost_units,
            slot_start,
            slot_duration,
        } = self.state
        else {
            return;
        };
        // Seed the slot once. Later snapshots can include our own reservations and must not
        // replace the initial pacing budget.
        if self.scheduling_slot == Some(slot) || !self.in_flight.is_empty() {
            return;
        }

        self.scheduling_slot = Some(slot);
        self.scheduled_cost = 0;
        for id in self.deferred_execution.drain(..) {
            self.transactions.requeue(id);
        }
        self.cost_pacer = Some(CostPacer::new(
            remaining_cost_units,
            slot_start,
            slot_duration.saturating_sub(self.execution_margin),
        ));
    }

    fn pacing_budget(&self, now: Instant, consumed_cost: u64) -> u64 {
        if !matches!(self.state, SchedulerState::LeaderReady { slot, .. } if self.scheduling_slot == Some(slot))
        {
            return 0;
        }
        self.cost_pacer
            .as_ref()
            .map_or(0, |pacer| pacer.available_budget(now, consumed_cost))
    }
}

#[derive(Debug, Error)]
pub enum SchedulerError {
    #[error("Agave session: {0}")]
    Handshake(#[from] ClientHandshakeError),
    #[error(transparent)]
    BlockEngine(#[from] BlockEngineError),
}

#[derive(Debug, Error)]
pub enum BlockEngineError {
    #[error("failed to read block engine identity keypair {}: {reason}", path.display())]
    ReadKeypair { path: PathBuf, reason: String },
    #[error("failed to create block engine queue: {0}")]
    Queue(#[from] shaq::error::Error),
    #[error("failed to start block engine client: {0}")]
    SpawnClient(#[source] io::Error),
    #[error("failed to spawn block engine verifier: {0}")]
    SpawnVerifier(#[source] io::Error),
}

/// Starts the block engine client if configured, then connects to Agave and runs the scheduler
/// loop on the calling thread until exit is set.
///
/// Missing or refused connections are retried until Agave is available or exit is set.
/// Other errors are returned to the caller. Shared resources remain alive until the loop exits.
/// The loop receives leader progress, checks and schedules transactions, and handles completion.
///
/// The exit flag cannot interrupt an in-progress handshake. The timeout has the syscall-level
/// semantics of [`client::connect`], rather than imposing a deadline on the entire handshake.
pub fn run(mut config: Config, exit: Arc<AtomicBool>) -> Result<(), SchedulerError> {
    let (block_engine, block_engine_feed) = config
        .block_engine
        .take()
        .map(|block_engine_config| spawn_block_engine(block_engine_config, Arc::clone(&exit)))
        .transpose()?
        .unzip();

    let result = connect_and_run(config, block_engine_feed, &exit);

    if let Some(block_engine) = block_engine {
        block_engine.stop();
    }
    Ok(result?)
}

/// Runs the scheduler on the calling thread using an established local or external session.
pub fn run_session(
    session: ClientSession,
    config: SchedulerConfig,
    check_response_capacity: usize,
    exit: &AtomicBool,
) -> Result<(), ClientHandshakeError> {
    run_scheduler(session, config, check_response_capacity, None, exit)
}

fn spawn_block_engine(
    config: BlockEngineConfig,
    exit: Arc<AtomicBool>,
) -> Result<(BlockEngineHandle, BlockEngineFeed), BlockEngineError> {
    let identity = read_keypair_file(&config.validator_keypair_path).map_err(|err| {
        BlockEngineError::ReadKeypair {
            path: config.validator_keypair_path,
            reason: err.to_string(),
        }
    })?;
    let (client_producer, verifier_input) = shaq::spsc::pair(config.channel_capacity)?;
    let (verifier_output, block_engine_receiver) = shaq::spsc::pair(config.channel_capacity)?;

    let client_metrics = Arc::default();
    let cancel = CancellationToken::new();
    let client = BlockEngineClient::new(
        config.block_engine_url,
        identity,
        client_producer,
        BlockEngineClientConfig::default(),
        Arc::clone(&client_metrics),
    );
    let client_thread = client
        .spawn(cancel.clone())
        .map_err(BlockEngineError::SpawnClient)?;

    let verifier_thread = match spawn_verifier(verifier_input, verifier_output, Arc::clone(&exit)) {
        Ok(verifier_thread) => verifier_thread,
        Err(err) => {
            cancel.cancel();
            if client_thread.join().is_err() {
                warn!("Block engine client thread panicked");
            }
            return Err(BlockEngineError::SpawnVerifier(err));
        }
    };
    let block_engine = BlockEngineHandle {
        cancel,
        client_thread,
        exit,
        verifier_thread,
    };
    Ok((
        block_engine,
        BlockEngineFeed {
            receiver: block_engine_receiver,
            client_metrics,
        },
    ))
}

fn connect_and_run(
    config: Config,
    block_engine_feed: Option<BlockEngineFeed>,
    exit: &AtomicBool,
) -> Result<(), ClientHandshakeError> {
    info!("Waiting for Agave at {}", config.ipc_path.display());
    while !exit.load(Ordering::Relaxed) {
        if let Some(session) = try_connect(&config)? {
            info!("Connected to Agave at {}", config.ipc_path.display());
            return run_scheduler(
                session,
                config.scheduler,
                config.session.check_worker_to_pack_capacity,
                block_engine_feed,
                exit,
            );
        }
        thread::sleep(CONNECTION_RETRY_INTERVAL);
    }
    info!("Scheduler stopped while waiting for Agave");
    Ok(())
}

/// Returns `None` when Agave is not yet listening.
fn try_connect(config: &Config) -> Result<Option<ClientSession>, ClientHandshakeError> {
    // Resolve on every attempt: Agave replaces the ledger symlink when it starts.
    let session = config
        .ipc_path
        .canonicalize()
        .map_err(ClientHandshakeError::from)
        .and_then(|path| {
            client::connect(
                path,
                config.session.client_logon(),
                config.session.handshake_timeout,
            )
        });
    match session {
        Ok(session) => Ok(Some(session)),
        Err(ClientHandshakeError::Io(error))
            if matches!(
                error.kind(),
                ErrorKind::NotFound | ErrorKind::ConnectionRefused
            ) =>
        {
            debug!("Agave is not available yet: {error}");
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

fn run_scheduler(
    session: ClientSession,
    config: SchedulerConfig,
    check_response_capacity: usize,
    block_engine_feed: Option<BlockEngineFeed>,
    exit: &AtomicBool,
) -> Result<(), ClientHandshakeError> {
    let worker_count = session.workers.len();
    let mut scheduler = Scheduler::new(
        session,
        check_response_capacity,
        config.filter_keys,
        config.transaction_state_capacity,
        config.execution_margin,
        config.max_cost_units_per_worker,
        config.max_cost_units_per_batch,
        config.target_entry_bytes_per_batch,
        block_engine_feed,
    )?;

    info!("Scheduler running with {worker_count} execution workers");
    while !exit.load(Ordering::Relaxed) {
        scheduler.run_iteration();
    }
    scheduler.report_leader_slot_metrics();
    info!("Scheduler stopped");
    Ok(())
}

struct BlockEngineHandle {
    cancel: CancellationToken,
    client_thread: JoinHandle<()>,
    exit: Arc<AtomicBool>,
    verifier_thread: JoinHandle<()>,
}

impl BlockEngineHandle {
    fn stop(self) {
        self.cancel.cancel();
        if self.client_thread.join().is_err() {
            warn!("Block engine client thread panicked");
        }
        self.exit.store(true, Ordering::Relaxed);
        if self.verifier_thread.join().is_err() {
            warn!("Block engine verifier thread panicked");
        }
    }
}

struct BlockEngineFeed {
    receiver: BlockEngineReceiver,
    client_metrics: Arc<BlockEngineClientMetrics>,
}
