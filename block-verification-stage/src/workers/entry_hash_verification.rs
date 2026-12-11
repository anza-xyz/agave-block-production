use crate::messages::worker::EntryHashVerificationRequest;

pub(crate) const THREAD_NAME_PREFIX: &str = "solBlkVerHash";

pub(crate) fn verify_entry_hash(
    EntryHashVerificationRequest {
        start_hash,
        entry_verification_data,
    }: EntryHashVerificationRequest,
) -> bool {
    entry_verification_data.verify(&start_hash)
}
