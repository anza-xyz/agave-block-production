#!/usr/bin/env bash

set -eo pipefail

source ci/_
source ci/rust-version.sh nightly

# miri is very slow; so only run very few of selective tests!
# test big endian branch
_ cargo "+${rust_nightly}" miri test --features agave-unstable-api --target s390x-unknown-linux-gnu -p solana-vote -- "vote_state_view" --skip "arbitrary"
# test little endian branch for UB
_ cargo "+${rust_nightly}" miri test --features agave-unstable-api -p solana-vote -- "vote_state_view" --skip "arbitrary"
