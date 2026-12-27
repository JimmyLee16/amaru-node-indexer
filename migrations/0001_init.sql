PRAGMA journal_mode = WAL;
PRAGMA synchronous = NORMAL;
PRAGMA foreign_keys = ON;
PRAGMA temp_store = MEMORY;

CREATE TABLE IF NOT EXISTS meta (
  key TEXT PRIMARY KEY,
  value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS blocks (
  slot INTEGER PRIMARY KEY,
  hash BLOB NOT NULL UNIQUE,
  height INTEGER NOT NULL,
  epoch INTEGER NOT NULL,
  tx_count INTEGER NOT NULL DEFAULT 0,
  orphaned INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS addresses (
  id INTEGER PRIMARY KEY,
  raw_address BLOB NOT NULL UNIQUE,
  address_text TEXT NOT NULL,
  address_type TEXT NOT NULL,

  payment_credential BLOB,
  payment_credential_type TEXT,

  stake_ref_type TEXT,
  stake_credential BLOB,
  stake_credential_type TEXT,
  stake_address TEXT
);

CREATE INDEX IF NOT EXISTS idx_addresses_payment
ON addresses(payment_credential);

CREATE INDEX IF NOT EXISTS idx_addresses_stake
ON addresses(stake_credential);

CREATE INDEX IF NOT EXISTS idx_addresses_stake_address
ON addresses(stake_address);

CREATE INDEX IF NOT EXISTS idx_addresses_address_text
ON addresses(address_text);

CREATE TABLE IF NOT EXISTS utxos (
  tx_hash BLOB NOT NULL,
  output_index INTEGER NOT NULL,

  address_id INTEGER NOT NULL REFERENCES addresses(id),

  lovelace INTEGER NOT NULL,
  assets_cbor BLOB,
  datum_hash BLOB,
  script_ref_present INTEGER NOT NULL DEFAULT 0,

  created_slot INTEGER NOT NULL,
  created_height INTEGER,
  created_block_hash BLOB NOT NULL,

  spent_slot INTEGER,
  spent_height INTEGER,
  spent_block_hash BLOB,

  PRIMARY KEY (tx_hash, output_index)
);

CREATE INDEX IF NOT EXISTS idx_utxos_address
ON utxos(address_id);

CREATE INDEX IF NOT EXISTS idx_utxos_created_slot
ON utxos(created_slot);

CREATE INDEX IF NOT EXISTS idx_utxos_spent_slot
ON utxos(spent_slot);

CREATE TABLE IF NOT EXISTS ephemeral_inputs (
  slot INTEGER NOT NULL,
  block_hash BLOB NOT NULL,
  tx_hash BLOB NOT NULL,
  output_index INTEGER NOT NULL,
  PRIMARY KEY (slot, tx_hash, output_index)
);

CREATE INDEX IF NOT EXISTS idx_ephemeral_inputs_slot
ON ephemeral_inputs(slot);

CREATE TABLE IF NOT EXISTS indexer_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  slot INTEGER,
  block_hash BLOB,
  event_type TEXT NOT NULL,
  message TEXT,
  created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE VIEW IF NOT EXISTS v_live_utxos AS
SELECT
  hex(u.tx_hash) AS tx_hash_hex,
  u.output_index,
  a.address_text,
  hex(a.payment_credential) AS payment_credential_hex,
  a.stake_address,
  u.lovelace,
  u.created_slot,
  u.created_height
FROM utxos u
JOIN addresses a ON a.id = u.address_id
WHERE u.spent_slot IS NULL;
