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

use amaru_indexer::address::{extract_address_info, indexed_output};
use amaru_kernel::{
    Address, AddressPointer, ByronAddress, Credential, Hash, MemoizedDatum, MemoizedTransactionOutput, Network,
    RewardAccount, ShelleyAddress, StakeReference, TransactionInput, Value,
};

fn key(byte: u8) -> Credential {
    Credential::KeyHash(Hash::from([byte; 28]))
}

fn script(byte: u8) -> Credential {
    Credential::ScriptHash(Hash::from([byte; 28]))
}

#[test]
fn extracts_base_key_address() {
    let payment = key(0x11);
    let stake = key(0x22);
    let shelley = ShelleyAddress::new(Network::Testnet, payment, Some(StakeReference::Credential(stake)));
    let address = Address::Shelley(shelley);

    let info = extract_address_info(&address);

    assert_eq!(info.raw_address, shelley.to_vec());
    assert_eq!(info.address_text, shelley.to_bech32());
    assert!(info.address_text.starts_with("addr_test"));
    assert_eq!(info.address_type, "base");
    assert_eq!(info.payment_credential.as_deref(), Some([0x11; 28].as_slice()));
    assert_eq!(info.payment_credential_type, Some("key"));
    assert_eq!(info.stake_ref_type, "credential");
    assert_eq!(info.stake_credential.as_deref(), Some([0x22; 28].as_slice()));
    assert_eq!(info.stake_credential_type, Some("key"));
    let expected_stake_address = RewardAccount::new(Network::Testnet, stake).to_bech32();
    assert_eq!(info.stake_address.as_deref(), Some(expected_stake_address.as_str()));
}

#[test]
fn extracts_enterprise_script_address() {
    let payment = script(0x33);
    let shelley = ShelleyAddress::new(Network::Mainnet, payment, None);
    let address = Address::Shelley(shelley);

    let info = extract_address_info(&address);

    assert_eq!(info.raw_address, shelley.to_vec());
    assert!(info.address_text.starts_with("addr1"));
    assert_eq!(info.address_type, "enterprise");
    assert_eq!(info.payment_credential.as_deref(), Some([0x33; 28].as_slice()));
    assert_eq!(info.payment_credential_type, Some("script"));
    assert_eq!(info.stake_ref_type, "none");
    assert_eq!(info.stake_credential, None);
    assert_eq!(info.stake_credential_type, None);
    assert_eq!(info.stake_address, None);
}

#[test]
fn extracts_pointer_without_inventing_stake_credential() {
    let payment = key(0x44);
    let pointer = AddressPointer { slot: 42, transaction: 7, certificate: 3 };
    let shelley = ShelleyAddress::new(Network::Testnet, payment, Some(StakeReference::Pointer(pointer)));
    let address = Address::Shelley(shelley);

    let info = extract_address_info(&address);

    assert_eq!(info.raw_address, shelley.to_vec());
    assert_eq!(info.address_type, "pointer");
    assert_eq!(info.payment_credential.as_deref(), Some([0x44; 28].as_slice()));
    assert_eq!(info.payment_credential_type, Some("key"));
    assert_eq!(info.stake_ref_type, "pointer");
    assert_eq!(info.stake_credential, None);
    assert_eq!(info.stake_credential_type, None);
    assert_eq!(info.stake_address, None);
}

#[test]
fn extracts_byron_address_as_raw_base58_only() {
    let base58 = "Ae2tdPwUPEZLs4HtbuNey7tK4hTKrwNwYtGqp7bDfCy2WdR3P6735W5Yfpe";
    let byron = ByronAddress::from_base58(base58).expect("valid Byron test vector");
    let address = Address::Byron(byron.clone());

    let info = extract_address_info(&address);

    assert_eq!(info.raw_address, byron.to_vec());
    assert_eq!(info.address_text, base58);
    assert_eq!(info.address_type, "byron");
    assert_eq!(info.payment_credential, None);
    assert_eq!(info.payment_credential_type, None);
    assert_eq!(info.stake_ref_type, "byron");
    assert_eq!(info.stake_credential, None);
    assert_eq!(info.stake_credential_type, None);
    assert_eq!(info.stake_address, None);
}

#[test]
fn converts_output_lovelace_datum_and_script_presence() {
    let payment = key(0x55);
    let shelley = ShelleyAddress::new(Network::Testnet, payment, None);
    let input = TransactionInput { transaction_id: Hash::from([0x66; 32]), index: 2 };
    let datum_hash = Hash::from([0x77; 32]);
    let output = MemoizedTransactionOutput::new(
        Address::Shelley(shelley),
        Value::Coin(1_234_567),
        MemoizedDatum::from(datum_hash),
        None,
    );

    let indexed = indexed_output(input, &output);

    assert_eq!(indexed.input, input);
    assert_eq!(indexed.lovelace, 1_234_567);
    assert_eq!(indexed.assets_cbor, None);
    assert_eq!(indexed.datum_hash.as_deref(), Some([0x77; 32].as_slice()));
    assert!(!indexed.script_ref_present);
    assert_eq!(indexed.address.address_type, "enterprise");
}
