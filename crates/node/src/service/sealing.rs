//! Manual sealing with the fixed shield pair from Subtensor's `node/src/dev_keystore.rs`
//! at `c105acbefb108ef76170fcffeedd01a676ae2b40` (Apache-2.0).

use core::time::Duration;
use std::sync::Arc;

use futures::channel::mpsc;
use futures::stream::{self, BoxStream};
use futures::{FutureExt as _, StreamExt as _};
use parking_lot::Mutex;
use sc_client_api::HeaderBackend as _;
use sc_consensus_manual_seal::consensus::aura::AuraConsensusDataProvider;
use sc_consensus_manual_seal::{EngineCommand, ManualSealParams};
use sc_transaction_pool_api::TransactionPool as _;
use sp_core::H256;
use sp_timestamp::Timestamp;
use stc_shield::MemoryShieldKeystore;
use stp_shield::{ShieldKeystore, ShieldKeystorePtr};

use crate::cli::Sealing;
use crate::service::authoring::{Authoring, Trigger};

/// Subtensor's manual seal command channel capacity.
const COMMANDS: usize = 1000;

struct DevShield {
    public: Vec<u8>,
    inner: MemoryShieldKeystore,
}

impl ShieldKeystore for DevShield {
    fn roll_for_next_slot(&self) -> stp_shield::Result<()> {
        Ok(())
    }

    fn next_enc_key(&self) -> stp_shield::Result<Vec<u8>> {
        Ok(self.public.clone())
    }

    fn current_dec_key(&self) -> stp_shield::Result<Vec<u8>> {
        self.inner.current_dec_key()
    }
}

fn dev_shield() -> stp_shield::Result<ShieldKeystorePtr> {
    let inner = MemoryShieldKeystore::new();
    let public = inner.next_enc_key()?;
    inner.roll_for_next_slot()?;
    Ok(Arc::new(DevShield { public, inner }))
}

type Command = EngineCommand<H256>;

pub(crate) fn commands() -> (mpsc::Sender<Command>, mpsc::Receiver<Command>) {
    mpsc::channel(COMMANDS)
}

#[expect(clippy::result_large_err, reason = "the service uses the SDK error type")]
pub(crate) fn seal(
    author: &Authoring<'_>,
    mode: Sealing,
    receive: mpsc::Receiver<Command>,
    wall: Timestamp,
) -> Result<Trigger, sc_service::Error> {
    let commands_stream: BoxStream<'_, _> = match mode {
        Sealing::Manual => receive.boxed(),
        Sealing::Instant => stream::select(
            receive,
            author.pool.import_notification_stream().map(|_| EngineCommand::SealNewBlock {
                create_empty: false,
                finalize: false,
                parent_hash: None,
                sender: None,
            }),
        )
        .boxed(),
        Sealing::Interval(millis) => {
            let interval = tokio::time::interval(Duration::from_millis(millis.get()));
            stream::select(
                receive,
                stream::unfold(interval, async |mut timer| {
                    let _ = timer.tick().await;
                    let command = EngineCommand::SealNewBlock {
                        create_empty: true,
                        finalize: true,
                        parent_hash: None,
                        sender: None,
                    };
                    Some((command, timer))
                }),
            )
            .boxed()
        }
    };
    let shield = dev_shield().map_err(|error| sc_service::Error::Other(format!("{error}")))?;
    let (env, block_import, handoff) = author.builder(Arc::clone(&shield))?;
    let slot = sc_consensus_aura::slot_duration(&**author.client)?;
    let best = author.client.info().best_hash;
    let parent = crate::service::engines::timestamp(&author.client.state_at(best)?)
        .map_err(|error| sc_service::Error::Application(Box::new(error)))?;
    let clock = Mutex::new(wall.as_millis().max(parent));
    let aura = AuraConsensusDataProvider::new(Arc::clone(author.client));
    let run = sc_consensus_manual_seal::run_manual_seal(ManualSealParams {
        block_import,
        env,
        client: Arc::clone(author.client),
        pool: Arc::clone(author.pool),
        commands_stream,
        select_chain: sc_consensus::LongestChain::new(Arc::clone(author.store)),
        consensus_data_provider: Some(Box::new(aura)),
        create_inherent_data_providers: move |_, ()| {
            let mut now = clock.lock();
            *now = now.saturating_add(slot.as_millis());
            // Manual seal counts inherent entries to detect empty blocks. Aura goes in the digest only.
            let timestamp = sp_timestamp::InherentDataProvider::new(Timestamp::new(*now));
            let key = stc_shield::InherentDataProvider::new(Arc::clone(&shield));
            async move { Ok((timestamp, key)) }
        },
    });
    Ok(Trigger { run: run.boxed(), handoff })
}

#[cfg(test)]
mod tests;
