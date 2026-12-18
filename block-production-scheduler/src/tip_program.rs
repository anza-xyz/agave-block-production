use {
    crate::{
        block_engine_ingress::copy_to_allocator,
        check_response::{BundlePayload, Payload, TransactionState},
        resolved_transaction::ResolvedTransaction,
    },
    agave_scheduling_utils::pubkeys_ptr::OwnedPubkeysPtr,
    rts_alloc::Allocator,
    solana_clock::Epoch,
    solana_keypair::Keypair,
    solana_message::{AccountMeta, Hash, Instruction},
    solana_pubkey::{Pubkey, PubkeyHasherBuilder},
    solana_sdk_ids::system_program,
    solana_signer::Signer,
    solana_transaction::{Transaction, versioned::VersionedTransaction},
    std::{collections::HashSet, sync::Arc},
};

pub(crate) const MAINNET_TIP_PAYMENT_PROGRAM_ID: Pubkey =
    Pubkey::from_str_const("T1pyyaTNZsKv2WcRAB8oVnk93mLJw2XzjtVYqCsaHqt");
pub(crate) const MAINNET_TIP_DISTRIBUTION_PROGRAM_ID: Pubkey =
    Pubkey::from_str_const("4R3gSG8BpU4t19KYj8CfnbtRpnT8gtk4dvTHxVRwc2r7");

const NUM_TIP_ACCOUNTS: usize = 8;

// Tip transactions carry no compute budget instruction, so each instruction may use the default.
const DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT: u64 = 200_000;
// Anchor header plus `size_of::<TipDistributionAccount>()` in the tip distribution program.
const TIP_DISTRIBUTION_ACCOUNT_SIZE: u64 = 168;

const CONFIG_ACCOUNT_SEED: &[u8] = b"CONFIG_ACCOUNT";
const TIP_DISTRIBUTION_ACCOUNT_SEED: &[u8] = b"TIP_DISTRIBUTION_ACCOUNT";

const INITIALIZE_TIP_DISTRIBUTION_ACCOUNT_DISCRIMINATOR: [u8; 8] =
    [120, 191, 25, 182, 111, 49, 179, 55];
const CHANGE_TIP_RECEIVER_DISCRIMINATOR: [u8; 8] = [69, 99, 22, 71, 11, 231, 86, 143];
const CHANGE_BLOCK_BUILDER_DISCRIMINATOR: [u8; 8] = [134, 80, 38, 137, 165, 21, 114, 123];
const TIP_PAYMENT_CONFIG_DISCRIMINATOR: [u8; 8] = [155, 12, 170, 224, 30, 250, 204, 130];

pub(crate) struct TipReceiver {
    tip_payment_program: Pubkey,
    tip_distribution_program: Pubkey,
    tip_payment_config: Pubkey,
    tip_accounts: [Pubkey; NUM_TIP_ACCOUNTS],
    tip_distribution_config: Pubkey,
    identity: Arc<Keypair>,
    distribution: TipDistributionArgs,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct TipDistributionArgs {
    pub(crate) vote_account: Pubkey,
    pub(crate) merkle_root_upload_authority: Pubkey,
    pub(crate) commission_bps: u16,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct BlockBuilderFeeInfo {
    pub(crate) block_builder: Pubkey,
    pub(crate) commission: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct TipPaymentConfig {
    pub(crate) tip_receiver: Pubkey,
    pub(crate) block_builder: Pubkey,
    pub(crate) block_builder_commission: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct TipState {
    pub(crate) epoch: Epoch,
    pub(crate) tip_distribution_account_exists: bool,
    pub(crate) config: TipPaymentConfig,
    pub(crate) blockhash: Hash,
}

impl TipReceiver {
    pub(crate) fn new(
        tip_payment_program: Pubkey,
        tip_distribution_program: Pubkey,
        identity: Arc<Keypair>,
        distribution: TipDistributionArgs,
    ) -> Self {
        Self {
            tip_payment_program,
            tip_distribution_program,
            tip_payment_config: Pubkey::find_program_address(
                &[CONFIG_ACCOUNT_SEED],
                &tip_payment_program,
            )
            .0,
            tip_accounts: std::array::from_fn(|index| {
                Pubkey::find_program_address(
                    &[format!("TIP_ACCOUNT_{index}").as_bytes()],
                    &tip_payment_program,
                )
                .0
            }),
            tip_distribution_config: Pubkey::find_program_address(
                &[CONFIG_ACCOUNT_SEED],
                &tip_distribution_program,
            )
            .0,
            identity,
            distribution,
        }
    }

    pub(crate) fn tip_payment_config(&self) -> Pubkey {
        self.tip_payment_config
    }

    pub(crate) fn tip_distribution_account(&self, epoch: Epoch) -> Pubkey {
        self.tip_distribution_account_with_bump(epoch).0
    }

    /// Returns the bundle to execute before any other bundle in the bank, so tips go to our tip
    /// distribution account. `None` if they already do, or if allocation fails.
    pub(crate) fn bundle(
        &self,
        allocator: &Allocator,
        reserved_account_keys: &HashSet<Pubkey, PubkeyHasherBuilder>,
        fee_info: &BlockBuilderFeeInfo,
        state: &TipState,
    ) -> Option<TransactionState> {
        let transactions = self.transactions(fee_info, state);
        if transactions.is_empty() {
            return None;
        }
        let cost = transactions
            .iter()
            .map(|transaction| {
                DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT
                    .saturating_mul(transaction.message.instructions().len() as u64)
            })
            .sum();
        let allocated_accounts_data_size = if state.tip_distribution_account_exists {
            0
        } else {
            TIP_DISTRIBUTION_ACCOUNT_SIZE
        };
        let mut members: Vec<ResolvedTransaction> = Vec::with_capacity(transactions.len());
        for transaction in &transactions {
            let Some(member) = resolve(allocator, reserved_account_keys, transaction) else {
                for member in members {
                    // SAFETY: each member was allocated from `allocator` above and is not shared yet.
                    unsafe { member.free(allocator) };
                }
                return None;
            };
            members.push(member);
        }
        Some(TransactionState {
            payload: Payload::Bundle(BundlePayload {
                members: members.into_boxed_slice(),
            }),
            cost,
            allocated_accounts_data_size,
            execution_worker: None,
        })
    }

    fn tip_distribution_account_with_bump(&self, epoch: Epoch) -> (Pubkey, u8) {
        Pubkey::find_program_address(
            &[
                TIP_DISTRIBUTION_ACCOUNT_SEED,
                self.distribution.vote_account.as_ref(),
                &epoch.to_le_bytes(),
            ],
            &self.tip_distribution_program,
        )
    }

    fn transactions(
        &self,
        fee_info: &BlockBuilderFeeInfo,
        state: &TipState,
    ) -> Vec<VersionedTransaction> {
        let (tip_distribution_account, bump) = self.tip_distribution_account_with_bump(state.epoch);
        let mut transactions = Vec::new();
        if !state.tip_distribution_account_exists {
            transactions.push(self.initialize_tip_distribution_account_transaction(
                tip_distribution_account,
                bump,
                state.blockhash,
            ));
        }
        let desired_config = TipPaymentConfig {
            tip_receiver: tip_distribution_account,
            block_builder: fee_info.block_builder,
            block_builder_commission: fee_info.commission,
        };
        if state.config != desired_config {
            transactions.push(self.change_tip_receiver_and_block_builder_transaction(
                &state.config,
                &desired_config,
                state.blockhash,
            ));
        }
        transactions
    }

    fn initialize_tip_distribution_account_transaction(
        &self,
        tip_distribution_account: Pubkey,
        bump: u8,
        blockhash: Hash,
    ) -> VersionedTransaction {
        let mut data = INITIALIZE_TIP_DISTRIBUTION_ACCOUNT_DISCRIMINATOR.to_vec();
        data.extend_from_slice(self.distribution.merkle_root_upload_authority.as_ref());
        data.extend_from_slice(&self.distribution.commission_bps.to_le_bytes());
        data.push(bump);
        let instruction = Instruction {
            program_id: self.tip_distribution_program,
            accounts: vec![
                AccountMeta::new_readonly(self.tip_distribution_config, false),
                AccountMeta::new(tip_distribution_account, false),
                AccountMeta::new_readonly(self.distribution.vote_account, false),
                AccountMeta::new(self.identity.pubkey(), true),
                AccountMeta::new_readonly(system_program::id(), false),
            ],
            data,
        };
        self.signed_transaction(&[instruction], blockhash)
    }

    fn change_tip_receiver_and_block_builder_transaction(
        &self,
        current: &TipPaymentConfig,
        desired: &TipPaymentConfig,
        blockhash: Hash,
    ) -> VersionedTransaction {
        let change_tip_receiver = Instruction {
            program_id: self.tip_payment_program,
            accounts: self.tip_payment_accounts([
                current.tip_receiver,
                desired.tip_receiver,
                current.block_builder,
            ]),
            data: CHANGE_TIP_RECEIVER_DISCRIMINATOR.to_vec(),
        };
        let mut data = CHANGE_BLOCK_BUILDER_DISCRIMINATOR.to_vec();
        data.extend_from_slice(&desired.block_builder_commission.to_le_bytes());
        let change_block_builder = Instruction {
            program_id: self.tip_payment_program,
            accounts: self.tip_payment_accounts([
                desired.tip_receiver,
                current.block_builder,
                desired.block_builder,
            ]),
            data,
        };
        self.signed_transaction(&[change_tip_receiver, change_block_builder], blockhash)
    }

    fn tip_payment_accounts(&self, receivers_and_builders: [Pubkey; 3]) -> Vec<AccountMeta> {
        let mut metas = vec![AccountMeta::new(self.tip_payment_config, false)];
        metas.extend(
            receivers_and_builders
                .into_iter()
                .chain(self.tip_accounts)
                .map(|account| AccountMeta::new(account, false)),
        );
        metas.push(AccountMeta::new(self.identity.pubkey(), true));
        metas
    }

    fn signed_transaction(
        &self,
        instructions: &[Instruction],
        blockhash: Hash,
    ) -> VersionedTransaction {
        VersionedTransaction::from(Transaction::new_signed_with_payer(
            instructions,
            Some(&self.identity.pubkey()),
            &[&self.identity],
            blockhash,
        ))
    }
}

impl TipPaymentConfig {
    pub(crate) fn decode(data: &[u8]) -> Option<Self> {
        let (discriminator, data) = data.split_first_chunk::<8>()?;
        if *discriminator != TIP_PAYMENT_CONFIG_DISCRIMINATOR {
            return None;
        }
        let (tip_receiver, data) = data.split_first_chunk::<32>()?;
        let (block_builder, data) = data.split_first_chunk::<32>()?;
        let (block_builder_commission, _bumps) = data.split_first_chunk::<8>()?;
        Some(Self {
            tip_receiver: Pubkey::new_from_array(*tip_receiver),
            block_builder: Pubkey::new_from_array(*block_builder),
            block_builder_commission: u64::from_le_bytes(*block_builder_commission),
        })
    }
}

fn resolve(
    allocator: &Allocator,
    reserved_account_keys: &HashSet<Pubkey, PubkeyHasherBuilder>,
    transaction: &VersionedTransaction,
) -> Option<ResolvedTransaction> {
    let bytes = wincode::serialize(transaction).ok()?;
    let transaction = copy_to_allocator(allocator, &bytes)?;
    // SAFETY: legacy transactions have no resolved pubkey allocation.
    let pubkeys = unsafe { OwnedPubkeysPtr::from_region(None, allocator) };
    // SAFETY: the transaction was allocated from `allocator`.
    unsafe { ResolvedTransaction::try_new(transaction, pubkeys, allocator, reserved_account_keys) }
        .ok()
}

#[cfg(test)]
mod tests {
    use {
        super::*,
        crate::tests::setup,
        solana_message::{Message, VersionedMessage},
        solana_sha256_hasher::hashv,
        test_case::test_case,
    };

    // Mainnet addresses the tip programs were initialized with.
    const MAINNET_TIP_PAYMENT_CONFIG: Pubkey =
        Pubkey::from_str_const("HgzT81VF1xZ3FT9Eq1pHhea7Wcfq2bv4tWTP3VvJ8Y9D");
    const MAINNET_TIP_DISTRIBUTION_CONFIG: Pubkey =
        Pubkey::from_str_const("STGR71TeAeycQUDKzku1GqPQdErQcTcdqxJuQmCjBu6");
    const MAINNET_TIP_ACCOUNTS: [Pubkey; NUM_TIP_ACCOUNTS] = [
        Pubkey::from_str_const("96gYZGLnJYVFmbjzopPSU6QiEV5fGqZNyN9nmNhvrZU5"),
        Pubkey::from_str_const("HFqU5x63VTqvQss8hp11i4wVV8bD44PvwucfZ2bU7gRe"),
        Pubkey::from_str_const("Cw8CFyM9FkoMi7K7Crf6HNQqf4uEMzpKw6QNghXLvLkY"),
        Pubkey::from_str_const("ADaUMid9yfUytqMBgopwjb2DTLSokTSzL1zt6iGPaS49"),
        Pubkey::from_str_const("DfXygSm4jCyNCybVYYK6DwvWqjKee8pbDmJGcLWNDXjh"),
        Pubkey::from_str_const("ADuUkR4vqLUMWXxW9gh6D6L8pMSawimctcNZ5pGwDcEt"),
        Pubkey::from_str_const("DttWaMuVvTiduZRnguLF7jNxTgiMBZ1hyAumKUiL2KRL"),
        Pubkey::from_str_const("3AVi9Tg9Uo68tJfuvoKvqKNWKkC5wPdSSdeBnizKZ6jT"),
    ];

    fn mainnet_receiver() -> TipReceiver {
        TipReceiver::new(
            MAINNET_TIP_PAYMENT_PROGRAM_ID,
            MAINNET_TIP_DISTRIBUTION_PROGRAM_ID,
            Arc::new(Keypair::new()),
            TipDistributionArgs {
                vote_account: Pubkey::new_unique(),
                merkle_root_upload_authority: Pubkey::new_unique(),
                commission_bps: 800,
            },
        )
    }

    fn fee_info() -> BlockBuilderFeeInfo {
        BlockBuilderFeeInfo {
            block_builder: Pubkey::new_unique(),
            commission: 3,
        }
    }

    fn new_epoch_state(fee_info: &BlockBuilderFeeInfo) -> TipState {
        TipState {
            epoch: 900,
            tip_distribution_account_exists: false,
            config: TipPaymentConfig {
                tip_receiver: Pubkey::new_unique(),
                block_builder: fee_info.block_builder,
                block_builder_commission: fee_info.commission,
            },
            blockhash: Hash::new_unique(),
        }
    }

    fn encode_config(config: &TipPaymentConfig) -> Vec<u8> {
        let mut data = TIP_PAYMENT_CONFIG_DISCRIMINATOR.to_vec();
        data.extend_from_slice(config.tip_receiver.as_ref());
        data.extend_from_slice(config.block_builder.as_ref());
        data.extend_from_slice(&config.block_builder_commission.to_le_bytes());
        let bumps = [0u8; 9];
        data.extend_from_slice(&bumps);
        data
    }

    fn expected_message(
        instructions: &[Instruction],
        receiver: &TipReceiver,
        blockhash: Hash,
    ) -> VersionedMessage {
        VersionedMessage::Legacy(Message::new_with_blockhash(
            instructions,
            Some(&receiver.identity.pubkey()),
            &blockhash,
        ))
    }

    #[test_case(
        INITIALIZE_TIP_DISTRIBUTION_ACCOUNT_DISCRIMINATOR,
        "global:initialize_tip_distribution_account"
    )]
    #[test_case(CHANGE_TIP_RECEIVER_DISCRIMINATOR, "global:change_tip_receiver")]
    #[test_case(CHANGE_BLOCK_BUILDER_DISCRIMINATOR, "global:change_block_builder")]
    #[test_case(TIP_PAYMENT_CONFIG_DISCRIMINATOR, "account:Config")]
    fn discriminator_is_anchor_hash(discriminator: [u8; 8], preimage: &str) {
        assert_eq!(discriminator, hashv(&[preimage.as_bytes()]).to_bytes()[..8]);
    }

    #[test]
    fn derives_mainnet_accounts() {
        let receiver = mainnet_receiver();
        assert_eq!(receiver.tip_payment_config(), MAINNET_TIP_PAYMENT_CONFIG);
        assert_eq!(receiver.tip_accounts, MAINNET_TIP_ACCOUNTS);
        assert_eq!(
            receiver.tip_distribution_config,
            MAINNET_TIP_DISTRIBUTION_CONFIG
        );
    }

    #[test]
    fn decodes_tip_payment_config() {
        let config = TipPaymentConfig {
            tip_receiver: Pubkey::new_unique(),
            block_builder: Pubkey::new_unique(),
            block_builder_commission: 3,
        };
        assert_eq!(
            TipPaymentConfig::decode(&encode_config(&config)),
            Some(config)
        );
    }

    #[test_case(|data| data.truncate(79); "truncated")]
    #[test_case(|data| data[0] ^= 1; "wrong discriminator")]
    fn rejects_invalid_tip_payment_config(corrupt: fn(&mut Vec<u8>)) {
        let config = TipPaymentConfig {
            tip_receiver: Pubkey::new_unique(),
            block_builder: Pubkey::new_unique(),
            block_builder_commission: 3,
        };
        let mut data = encode_config(&config);
        corrupt(&mut data);
        assert_eq!(TipPaymentConfig::decode(&data), None);
    }

    #[test]
    fn initializes_tip_distribution_account() {
        let receiver = mainnet_receiver();
        let epoch = 900;
        let (tip_distribution_account, bump) = receiver.tip_distribution_account_with_bump(epoch);
        let blockhash = Hash::new_unique();

        let transaction = receiver.initialize_tip_distribution_account_transaction(
            tip_distribution_account,
            bump,
            blockhash,
        );

        let distribution = &receiver.distribution;
        let mut data = INITIALIZE_TIP_DISTRIBUTION_ACCOUNT_DISCRIMINATOR.to_vec();
        data.extend_from_slice(distribution.merkle_root_upload_authority.as_ref());
        data.extend_from_slice(&distribution.commission_bps.to_le_bytes());
        data.push(bump);
        assert_eq!(data.len(), 43);
        let instruction = Instruction {
            program_id: MAINNET_TIP_DISTRIBUTION_PROGRAM_ID,
            accounts: vec![
                AccountMeta::new_readonly(MAINNET_TIP_DISTRIBUTION_CONFIG, false),
                AccountMeta::new(tip_distribution_account, false),
                AccountMeta::new_readonly(distribution.vote_account, false),
                AccountMeta::new(receiver.identity.pubkey(), true),
                AccountMeta::new_readonly(system_program::id(), false),
            ],
            data,
        };
        assert_eq!(
            transaction.message,
            expected_message(&[instruction], &receiver, blockhash)
        );
    }

    #[test]
    fn changes_tip_receiver_and_block_builder() {
        let receiver = mainnet_receiver();
        let current = TipPaymentConfig {
            tip_receiver: Pubkey::new_unique(),
            block_builder: Pubkey::new_unique(),
            block_builder_commission: 5,
        };
        let desired = TipPaymentConfig {
            tip_receiver: Pubkey::new_unique(),
            block_builder: Pubkey::new_unique(),
            block_builder_commission: 3,
        };
        let blockhash = Hash::new_unique();

        let transaction = receiver
            .change_tip_receiver_and_block_builder_transaction(&current, &desired, blockhash);

        let writable_accounts = |keys: [Pubkey; 3]| {
            let mut metas = vec![AccountMeta::new(MAINNET_TIP_PAYMENT_CONFIG, false)];
            metas.extend(
                keys.into_iter()
                    .chain(MAINNET_TIP_ACCOUNTS)
                    .map(|key| AccountMeta::new(key, false)),
            );
            metas.push(AccountMeta::new(receiver.identity.pubkey(), true));
            metas
        };
        let mut change_block_builder_data = CHANGE_BLOCK_BUILDER_DISCRIMINATOR.to_vec();
        change_block_builder_data
            .extend_from_slice(&desired.block_builder_commission.to_le_bytes());
        let instructions = [
            Instruction {
                program_id: MAINNET_TIP_PAYMENT_PROGRAM_ID,
                accounts: writable_accounts([
                    current.tip_receiver,
                    desired.tip_receiver,
                    current.block_builder,
                ]),
                data: CHANGE_TIP_RECEIVER_DISCRIMINATOR.to_vec(),
            },
            Instruction {
                program_id: MAINNET_TIP_PAYMENT_PROGRAM_ID,
                accounts: writable_accounts([
                    desired.tip_receiver,
                    current.block_builder,
                    desired.block_builder,
                ]),
                data: change_block_builder_data,
            },
        ];
        assert_eq!(
            transaction.message,
            expected_message(&instructions, &receiver, blockhash)
        );
    }

    #[test_case(true, true, true, true, &[]; "up to date")]
    #[test_case(false, false, true, true, &[INITIALIZE_TIP_DISTRIBUTION_ACCOUNT_DISCRIMINATOR, CHANGE_TIP_RECEIVER_DISCRIMINATOR]; "new epoch")]
    #[test_case(true, false, true, true, &[CHANGE_TIP_RECEIVER_DISCRIMINATOR]; "receiver differs")]
    #[test_case(true, true, false, true, &[CHANGE_TIP_RECEIVER_DISCRIMINATOR]; "block builder differs")]
    #[test_case(true, true, true, false, &[CHANGE_TIP_RECEIVER_DISCRIMINATOR]; "commission differs")]
    fn sends_only_what_differs(
        tip_distribution_account_exists: bool,
        receiver_matches: bool,
        block_builder_matches: bool,
        commission_matches: bool,
        expected_first_instructions: &[[u8; 8]],
    ) {
        let receiver = mainnet_receiver();
        let fee_info = fee_info();
        let epoch = 900;
        let our_tip_distribution_account = receiver.tip_distribution_account(epoch);
        let state = TipState {
            epoch,
            tip_distribution_account_exists,
            config: TipPaymentConfig {
                tip_receiver: if receiver_matches {
                    our_tip_distribution_account
                } else {
                    Pubkey::new_unique()
                },
                block_builder: if block_builder_matches {
                    fee_info.block_builder
                } else {
                    Pubkey::new_unique()
                },
                block_builder_commission: if commission_matches {
                    fee_info.commission
                } else {
                    fee_info.commission.saturating_add(1)
                },
            },
            blockhash: Hash::new_unique(),
        };

        let transactions = receiver.transactions(&fee_info, &state);

        let first_instructions = transactions
            .iter()
            .map(|transaction| {
                let instruction = transaction
                    .message
                    .instructions()
                    .first()
                    .expect("transactions have instructions");
                <[u8; 8]>::try_from(&instruction.data[..8]).unwrap()
            })
            .collect::<Vec<_>>();
        assert_eq!(first_instructions, expected_first_instructions);
    }

    #[test]
    fn bundles_transactions_in_shared_memory() {
        let (scheduler, _agave) = setup(1);
        let receiver = mainnet_receiver();
        let fee_info = fee_info();
        let state = new_epoch_state(&fee_info);

        let bundle = receiver
            .bundle(
                &scheduler.allocator,
                &scheduler.reserved_account_keys,
                &fee_info,
                &state,
            )
            .expect("a new epoch needs a bundle");

        let Payload::Bundle(payload) = &bundle.payload else {
            panic!("expected a bundle");
        };
        let expected = receiver
            .transactions(&fee_info, &state)
            .iter()
            .map(|transaction| wincode::serialize(transaction).unwrap())
            .collect::<Vec<_>>();
        let members = payload
            .members
            .iter()
            .map(|member| member.view.data().to_vec())
            .collect::<Vec<_>>();
        assert_eq!(members, expected);
        let instructions = 3;
        assert_eq!(
            bundle.cost,
            instructions * DEFAULT_INSTRUCTION_COMPUTE_UNIT_LIMIT
        );
        assert_eq!(
            bundle.allocated_accounts_data_size,
            TIP_DISTRIBUTION_ACCOUNT_SIZE
        );
        // SAFETY: the bundle exclusively owns its allocations.
        unsafe { bundle.free(&scheduler.allocator) };
        assert_eq!(scheduler.allocator.outstanding_allocation_bytes(), 0);
    }

    #[test]
    fn no_bundle_when_up_to_date() {
        let (scheduler, _agave) = setup(1);
        let receiver = mainnet_receiver();
        let fee_info = fee_info();
        let epoch = 900;
        let state = TipState {
            epoch,
            tip_distribution_account_exists: true,
            config: TipPaymentConfig {
                tip_receiver: receiver.tip_distribution_account(epoch),
                block_builder: fee_info.block_builder,
                block_builder_commission: fee_info.commission,
            },
            blockhash: Hash::new_unique(),
        };

        assert!(
            receiver
                .bundle(
                    &scheduler.allocator,
                    &scheduler.reserved_account_keys,
                    &fee_info,
                    &state,
                )
                .is_none()
        );
    }
}
