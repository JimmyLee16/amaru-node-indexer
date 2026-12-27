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

//! Point queries against the ledger account state.
//!
//! Reward balances and stake delegation live in the ledger's accounts column, not in the UTxO
//! set, so they cannot be derived from the SQLite index. This module resolves a user-supplied
//! stake address, payment address or credential hash into a stake [`Credential`] and reads the
//! corresponding account row through the ledger's [`ReadStore`] interface.

use amaru_kernel::{Address, AsHash, Credential, Hash, Lovelace, Network, RewardAccount, StakeReference, bech32};
use amaru_ledger::store::ReadStore;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum AccountQueryError {
    #[error("cannot resolve a stake credential from input {0:?}: {1}")]
    UnresolvableInput(String, String),

    #[error("ledger account lookup failed: {0}")]
    Ledger(String),
}

/// Which textual form the user supplied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum InputKind {
    StakeAddress,
    PaymentAddress,
    CredentialHex,
}

impl InputKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            InputKind::StakeAddress => "stake_address",
            InputKind::PaymentAddress => "address",
            InputKind::CredentialHex => "credential_hex",
        }
    }
}

/// Everything the indexer can report about one stake credential.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AccountReport {
    pub input_kind: InputKind,
    /// Canonical bech32 stake address of the resolved credential, using the input's network
    /// when the input carried one and the ledger network otherwise.
    pub stake_address: String,
    pub credential_hex: String,
    pub credential_type: &'static str,
    /// `None` when no account row exists: the credential never registered a stake key.
    pub registered: bool,
    pub rewards_lovelace: Lovelace,
    pub deposit_lovelace: Lovelace,
    /// Bech32 pool id the stake is delegated to, if any.
    pub delegated_pool: Option<String>,
    /// Display representation of the DRep delegation, if any.
    pub drep: Option<String>,
}

/// Resolve a stake address, payment address or raw credential hex into a stake credential.
///
/// Returns the credential, the input classification and the network carried by the input when
/// it is a bech32 address. Payment addresses without a stake credential part (enterprise) or
/// with a pointer stake reference cannot be resolved because the credential they refer to is
/// not carried by the address itself.
pub fn resolve_input(input: &str) -> Result<(Credential, InputKind, Option<Network>), AccountQueryError> {
    let value = input.trim();
    let lower = value.to_lowercase();

    if lower.starts_with("stake1") || lower.starts_with("stake_test1") {
        let (_hrp, bytes) = bech32::decode(value).map_err(|error| {
            AccountQueryError::UnresolvableInput(value.to_string(), format!("invalid bech32: {error}"))
        })?;
        let account = RewardAccount::try_from(bytes.as_slice())
            .map_err(|error| AccountQueryError::UnresolvableInput(value.to_string(), error.to_string()))?;
        return Ok((account.credential(), InputKind::StakeAddress, Some(account.network())));
    }

    if lower.starts_with("addr1") || lower.starts_with("addr_test1") {
        let address = Address::from_bech32(value).ok_or_else(|| {
            AccountQueryError::UnresolvableInput(value.to_string(), "invalid payment address".to_string())
        })?;
        return match address {
            Address::Shelley(shelley) => match shelley.delegation() {
                Some(StakeReference::Credential(credential)) => {
                    Ok((*credential, InputKind::PaymentAddress, Some(shelley.network())))
                }
                Some(StakeReference::Pointer(_)) => Err(AccountQueryError::UnresolvableInput(
                    value.to_string(),
                    "pointer stake references do not carry their credential".to_string(),
                )),
                None => Err(AccountQueryError::UnresolvableInput(
                    value.to_string(),
                    "enterprise addresses have no stake credential".to_string(),
                )),
            },
            Address::Byron(_) => Err(AccountQueryError::UnresolvableInput(
                value.to_string(),
                "byron addresses have no stake credential".to_string(),
            )),
        };
    }

    if value.len() == 56 && value.bytes().all(|byte| byte.is_ascii_hexdigit()) {
        let bytes = hex::decode(value).map_err(|error| {
            AccountQueryError::UnresolvableInput(value.to_string(), format!("invalid hex: {error}"))
        })?;
        let mut array = [0_u8; 28];
        array.copy_from_slice(&bytes);
        // Hex inputs carry no key/script discriminator; the lookup tries both interpretations.
        return Ok((Credential::KeyHash(Hash::from(array)), InputKind::CredentialHex, None));
    }

    Err(AccountQueryError::UnresolvableInput(
        value.to_string(),
        "expected a stake address (stake1...), a payment address (addr1...) or a 28-byte credential hash in hex"
            .to_string(),
    ))
}

/// Read the account state of the resolved credential from the ledger.
///
/// Raw hex inputs are ambiguous between key and script credentials: the key interpretation is
/// tried first and the script one second, so an existing account is reported under whichever
/// type the ledger actually registered.
pub fn query_account(
    ledger: &impl ReadStore,
    input: &str,
    display_network: Network,
) -> Result<AccountReport, AccountQueryError> {
    let (credential, input_kind, input_network) = resolve_input(input)?;

    let lookup =
        |credential: &Credential| -> Result<Option<amaru_ledger::store::columns::accounts::Row>, AccountQueryError> {
            ledger.account(credential).map_err(|error| AccountQueryError::Ledger(error.to_string()))
        };

    let (credential, row) = if input_kind == InputKind::CredentialHex {
        match lookup(&credential)? {
            Some(row) => (credential, Some(row)),
            None => {
                let as_script = match credential {
                    Credential::KeyHash(hash) => Credential::ScriptHash(hash),
                    other => other,
                };
                let row = lookup(&as_script)?;
                (if row.is_some() { as_script } else { credential }, row)
            }
        }
    } else {
        let row = lookup(&credential)?;
        (credential, row)
    };

    let network = input_network.unwrap_or(display_network);
    let credential_type = match credential {
        Credential::KeyHash(_) => "key",
        Credential::ScriptHash(_) => "script",
    };

    Ok(AccountReport {
        input_kind,
        stake_address: RewardAccount::new(network, credential).to_bech32(),
        credential_hex: hex::encode(credential.as_hash().as_ref()),
        credential_type,
        registered: row.is_some(),
        rewards_lovelace: row.map(|row| row.rewards).unwrap_or(0),
        deposit_lovelace: row.map(|row| row.deposit).unwrap_or(0),
        delegated_pool: row.and_then(|row| row.pool).map(|(pool, _)| pool.to_bech32()),
        drep: row.and_then(|row| row.drep).map(|(drep, _)| drep.to_string()),
    })
}

#[cfg(test)]
mod tests {
    use amaru_kernel::{Address, Credential, Hash, Network, ShelleyAddress, StakeReference};

    use super::{InputKind, resolve_input};

    fn test_credential() -> Credential {
        Credential::KeyHash(Hash::from([7_u8; 28]))
    }

    #[test]
    fn resolves_bech32_stake_address() {
        let credential = test_credential();
        let account = amaru_kernel::RewardAccount::new(Network::Mainnet, credential);
        let bech32 = account.to_bech32();
        assert!(bech32.starts_with("stake1"));

        let (resolved, kind, network) = resolve_input(&bech32).expect("stake address resolves");
        assert_eq!(resolved, credential);
        assert_eq!(kind, InputKind::StakeAddress);
        assert_eq!(network, Some(Network::Mainnet));
    }

    #[test]
    fn resolves_payment_address_with_delegation() {
        let stake = test_credential();
        let payment = Credential::KeyHash(Hash::from([3_u8; 28]));
        let address = ShelleyAddress::new(Network::Mainnet, payment, Some(StakeReference::Credential(stake)));
        let bech32 = address.to_bech32();
        assert!(bech32.starts_with("addr1"));

        let (resolved, kind, _) = resolve_input(&bech32).expect("payment address resolves");
        assert_eq!(resolved, stake);
        assert_eq!(kind, InputKind::PaymentAddress);
    }

    #[test]
    fn rejects_enterprise_payment_address() {
        let payment = Credential::KeyHash(Hash::from([3_u8; 28]));
        let address = ShelleyAddress::new(Network::Mainnet, payment, None);
        let bech32 = address.to_bech32();

        let error = resolve_input(&bech32).expect_err("enterprise addresses have no stake credential");
        assert!(error.to_string().contains("enterprise"), "unexpected error: {error}");
    }

    #[test]
    fn resolves_credential_hex_as_key_hash() {
        let hex_input = hex::encode([9_u8; 28]);
        let (resolved, kind, network) = resolve_input(&hex_input).expect("credential hex resolves");
        assert_eq!(resolved, Credential::KeyHash(Hash::from([9_u8; 28])));
        assert_eq!(kind, InputKind::CredentialHex);
        assert_eq!(network, None);
    }

    #[test]
    fn rejects_garbage_input() {
        assert!(resolve_input("not an address").is_err());
        assert!(resolve_input("").is_err());
        // 56 hex chars of non-hex or wrong lengths must not classify as credentials.
        assert!(resolve_input("zzzz").is_err());
    }

    #[test]
    fn resolves_mainnet_user_stake_address() {
        // A real mainnet stake address; resolution must not depend on the payload content.
        let input = "stake1u8vlxeury9avfss5tff4rg36nc9d979fhqmjyvsj53dcmwgc6eshq";
        let (_, kind, network) = resolve_input(input).expect("real stake address resolves");
        assert_eq!(kind, InputKind::StakeAddress);
        assert_eq!(network, Some(Network::Mainnet));
    }

    #[test]
    fn address_type14_roundtrip_ignores_payment_types() {
        // Type 14/15 raw bytes are stake addresses, not payment addresses: Address::from_bytes
        // must reject them while RewardAccount accepts them.
        let account = amaru_kernel::RewardAccount::new(Network::Mainnet, test_credential());
        let bytes = account.to_vec();
        assert!(Address::from_bytes(&bytes).is_none());
        assert!(amaru_kernel::RewardAccount::try_from(bytes.as_slice()).is_ok());
    }
}
