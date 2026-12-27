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

use crate::types::{IndexerConfig, IndexerMode};

pub const DEFAULT_SEED_BATCH_SIZE: usize = 50_000;

pub fn default_mode() -> IndexerMode {
    IndexerMode::CurrentOnly
}

pub fn validate_config(config: &IndexerConfig) -> anyhow::Result<()> {
    if config.seed_batch_size == 0 {
        anyhow::bail!("seed batch size must be greater than zero");
    }
    Ok(())
}
