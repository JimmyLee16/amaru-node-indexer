// Copyright 2026 PRAGMA
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use amaru_kernel::{
    Address, AsHash, Credential, MemoizedDatum, MemoizedTransactionOutput, RewardAccount, StakeReference,
    TransactionInput, Value,
};

use crate::types::{AddressIndexInfo, IndexedOutput};

/// Extract the indexable credential and textual representation of a Cardano address.
///
/// Pointer stake references are deliberately kept as pointers: the ledger address alone does not
/// contain the credential they point to, so resolving one here would require certificate history
/// that this function does not have.
pub fn extract_address_info(address: &Address) -> AddressIndexInfo {
    match address {
        Address::Byron(byron) => AddressIndexInfo {
            raw_address: byron.to_vec(),
            address_text: byron.to_base58(),
            address_type: "byron".to_string(),
            payment_credential: None,
            payment_credential_type: None,
            stake_ref_type: "byron",
            stake_credential: None,
            stake_credential_type: None,
            stake_address: None,
        },
        Address::Shelley(shelley) => {
            let (payment_credential, payment_credential_type) = credential_parts(*shelley.payment());

            let (address_type, stake_ref_type, stake_credential, stake_credential_type, stake_address) =
                match shelley.delegation() {
                    Some(StakeReference::Credential(credential)) => {
                        let (bytes, kind) = credential_parts(*credential);
                        let stake_address = RewardAccount::new(shelley.network(), *credential).to_bech32();
                        ("base", "credential", bytes, kind, Some(stake_address))
                    }
                    Some(StakeReference::Pointer(_)) => ("pointer", "pointer", None, None, None),
                    None => ("enterprise", "none", None, None, None),
                };

            AddressIndexInfo {
                raw_address: shelley.to_vec(),
                address_text: shelley.to_bech32(),
                address_type: address_type.to_string(),
                payment_credential,
                payment_credential_type,
                stake_ref_type,
                stake_credential,
                stake_credential_type,
                stake_address,
            }
        }
    }
}

/// Convert a ledger output at one input reference into the representation stored by the indexer.
///
/// Multiasset bundles are stored as their CBOR map encoding. The lovelace amount is always split
/// out into `lovelace`; coin-only outputs have no `assets_cbor`.
pub fn indexed_output(input: TransactionInput, output: &MemoizedTransactionOutput) -> IndexedOutput {
    let (lovelace, assets_cbor) = match &output.value {
        Value::Coin(lovelace) => (*lovelace, None),
        Value::Multiasset(lovelace, assets) => (*lovelace, Some(amaru_kernel::to_cbor(assets))),
    };

    let datum_hash = match &output.datum {
        MemoizedDatum::Hash(hash) => Some(hash.as_ref().to_vec()),
        MemoizedDatum::None | MemoizedDatum::Inline(_) => None,
    };

    IndexedOutput {
        input,
        address: extract_address_info(&output.address),
        lovelace,
        assets_cbor,
        datum_hash,
        script_ref_present: output.script.is_some(),
    }
}

fn credential_parts(credential: Credential) -> (Option<Vec<u8>>, Option<&'static str>) {
    let kind = match credential {
        Credential::KeyHash(_) => "key",
        Credential::ScriptHash(_) => "script",
    };

    (Some(credential.as_hash().as_ref().to_vec()), Some(kind))
}
