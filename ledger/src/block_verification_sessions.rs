use {
    block_verification_stage::{
        messages::{BlockVerificationOutcome, BlockVerificationToReplayMessage},
        stage::{
            Aborted, AllEntriesSubmitted, BlockVerificationSession, BlockVerificationStage,
            SchedulerShutdownError, Started,
        },
    },
    bytes::Bytes,
    crossbeam_channel::{Receiver, RecvError, TryRecvError},
    solana_accounts_db::bank_id::BankId,
    solana_clock::Slot,
    solana_entry::entry::EntryView,
    solana_hash::Hash,
    solana_runtime::bank_forks::BankForks,
    std::{fmt::Debug, sync::RwLock},
};

#[derive(Debug)]
pub struct BlockVerificationSessions {
    stage: BlockVerificationStage,
    started: Vec<BlockVerificationSession<Started>>,
    all_entries_submitted: Vec<BlockVerificationSession<AllEntriesSubmitted>>,
    aborted: Vec<BlockVerificationSession<Aborted>>,
    finished: Vec<BlockVerificationToReplayMessage>,
}

impl BlockVerificationSessions {
    pub fn new(stage: BlockVerificationStage) -> Self {
        Self {
            stage,
            started: Vec::new(),
            all_entries_submitted: Vec::new(),
            aborted: Vec::new(),
            finished: Vec::new(),
        }
    }

    pub fn submit_entries(
        &mut self,
        bank_id: BankId,
        slot: Slot,
        parent_bank_last_entry_hash: Hash,
        entry_views: impl IntoIterator<Item = EntryView<Bytes>>,
    ) -> Result<(), SchedulerShutdownError> {
        self.record_ready_outcomes();

        if !self.is_tracked(bank_id) {
            self.release_slot(slot)?;
            let session = self
                .stage
                .begin_block(bank_id, slot, parent_bank_last_entry_hash)?;
            self.started.push(session);
        }

        let Some(session) = self
            .started
            .iter()
            .find(|session| session.bank_id() == bank_id)
        else {
            return Ok(());
        };
        for entry_view in entry_views {
            session.submit_entry(entry_view)?;
        }
        Ok(())
    }

    pub fn take_outcome(&mut self, bank_id: BankId) -> Option<BlockVerificationOutcome> {
        self.record_ready_outcomes();
        take_first(&mut self.finished, |message| message.bank_id == bank_id)
            .map(|message| message.verification_status)
    }

    pub fn notify_all_entries_submitted(
        &mut self,
        bank_id: BankId,
    ) -> Result<(), SchedulerShutdownError> {
        if let Some(session) = take_first(&mut self.started, |session| session.bank_id() == bank_id)
        {
            let session = session.notify_all_entries_submitted()?;
            self.all_entries_submitted.push(session);
        }
        Ok(())
    }

    pub fn finish(
        &mut self,
        bank_id: BankId,
    ) -> Result<BlockVerificationOutcome, SchedulerShutdownError> {
        self.record_ready_outcomes();
        self.notify_all_entries_submitted(bank_id)?;

        loop {
            if let Some(outcome) = self.take_outcome(bank_id) {
                return Ok(outcome);
            }
            let is_awaiting_outcome = self
                .all_entries_submitted
                .iter()
                .any(|session| session.bank_id() == bank_id);
            if !is_awaiting_outcome {
                return Ok(BlockVerificationOutcome::Aborted);
            }
            self.record_next_outcome()?;
        }
    }

    pub fn abort(&mut self, bank_id: BankId) -> Result<(), SchedulerShutdownError> {
        self.record_ready_outcomes();
        take_first(&mut self.finished, |message| message.bank_id == bank_id);

        if let Some(session) = take_first(&mut self.started, |session| session.bank_id() == bank_id)
        {
            self.aborted.push(session.abort_block_verification()?);
        }
        if let Some(session) = take_first(&mut self.all_entries_submitted, |session| {
            session.bank_id() == bank_id
        }) {
            self.aborted.push(session.abort_block_verification()?);
        }
        Ok(())
    }

    pub fn abort_blocks_not_in(
        &mut self,
        bank_forks: &RwLock<BankForks>,
    ) -> Result<(), SchedulerShutdownError> {
        let removed_bank_ids = {
            let bank_forks = bank_forks.read().unwrap();
            let is_removed = |bank_id: BankId, slot: Slot| {
                bank_forks
                    .get(slot)
                    .is_none_or(|bank| bank.bank_id() != bank_id)
            };
            let started = self
                .started
                .iter()
                .map(|session| (session.bank_id(), session.slot()));
            let all_entries_submitted = self
                .all_entries_submitted
                .iter()
                .map(|session| (session.bank_id(), session.slot()));
            let finished = self
                .finished
                .iter()
                .map(|message| (message.bank_id, message.slot));
            started
                .chain(all_entries_submitted)
                .chain(finished)
                .filter(|&(bank_id, slot)| is_removed(bank_id, slot))
                .map(|(bank_id, _slot)| bank_id)
                .collect::<Vec<_>>()
        };

        for bank_id in removed_bank_ids {
            self.abort(bank_id)?;
        }
        Ok(())
    }

    pub fn outcome_receiver(&self) -> &Receiver<BlockVerificationToReplayMessage> {
        self.stage.scheduler_message_receiver()
    }

    pub fn join(self) -> Result<(), impl Debug> {
        self.stage.join()
    }

    fn is_tracked(&self, bank_id: BankId) -> bool {
        let started = self.started.iter().map(|session| session.bank_id());
        let all_entries_submitted = self
            .all_entries_submitted
            .iter()
            .map(|session| session.bank_id());
        let aborted = self.aborted.iter().map(|session| session.bank_id());
        let finished = self.finished.iter().map(|message| message.bank_id);
        started
            .chain(all_entries_submitted)
            .chain(aborted)
            .chain(finished)
            .any(|tracked_bank_id| tracked_bank_id == bank_id)
    }

    fn release_slot(&mut self, slot: Slot) -> Result<(), SchedulerShutdownError> {
        self.finished.retain(|message| message.slot != slot);

        let bank_ids_of_slot = self
            .started
            .iter()
            .map(|session| (session.bank_id(), session.slot()))
            .chain(
                self.all_entries_submitted
                    .iter()
                    .map(|session| (session.bank_id(), session.slot())),
            )
            .filter(|&(_bank_id, session_slot)| session_slot == slot)
            .map(|(bank_id, _slot)| bank_id)
            .collect::<Vec<_>>();
        for bank_id in bank_ids_of_slot {
            self.abort(bank_id)?;
        }

        while self.aborted.iter().any(|session| session.slot() == slot) {
            self.record_next_outcome()?;
        }
        Ok(())
    }

    fn record_ready_outcomes(&mut self) {
        loop {
            match self.stage.scheduler_message_receiver().try_recv() {
                Ok(message) => self.record_outcome(message),
                Err(TryRecvError::Empty | TryRecvError::Disconnected) => return,
            }
        }
    }

    fn record_next_outcome(&mut self) -> Result<(), SchedulerShutdownError> {
        let message = self
            .stage
            .scheduler_message_receiver()
            .recv()
            .map_err(|_: RecvError| SchedulerShutdownError)?;
        self.record_outcome(message);
        Ok(())
    }

    pub fn record_outcome(&mut self, message: BlockVerificationToReplayMessage) {
        let bank_id = message.bank_id;
        if take_first(&mut self.aborted, |session| session.bank_id() == bank_id).is_some() {
            return;
        }
        let was_started = take_first(&mut self.started, |session| session.bank_id() == bank_id);
        let was_all_entries_submitted = take_first(&mut self.all_entries_submitted, |session| {
            session.bank_id() == bank_id
        });
        if was_started.is_some() || was_all_entries_submitted.is_some() {
            self.finished.push(message);
        }
    }
}

fn take_first<T>(items: &mut Vec<T>, predicate: impl Fn(&T) -> bool) -> Option<T> {
    let index = items.iter().position(predicate)?;
    Some(items.swap_remove(index))
}
