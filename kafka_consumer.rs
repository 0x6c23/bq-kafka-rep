use prost::Message as ProstMessage;
use rdkafka::Message;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{Consumer, StreamConsumer};

mod evm_messages {
    include!(concat!(env!("OUT_DIR"), "/evm_messages.rs"));
}

use evm_messages::PredictionMarketBlockMessage;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::domain::IndexerEvent;
use crate::event_bus::EventBus;
use crate::utils::normalize_tx_hash;

pub async fn run_bitquery_consumer(
    event_bus: EventBus,
) -> anyhow::Result<()> {
    let consumer: StreamConsumer = ClientConfig::new()
        .set(
            "bootstrap.servers",
            "rpk0.bitquery.io:9092,rpk1.bitquery.io:9092,rpk2.bitquery.io:9092",
        )
        .set("group.id", "")
        .set("security.protocol", "SASL_PLAINTEXT")
        .set("sasl.mechanism", "SCRAM-SHA-512")
        .set("sasl.username", "")
        .set("sasl.password", "")
        .set("auto.offset.reset", "latest")
        .set("enable.auto.commit", "false")
        .create()?;

    consumer.subscribe(&[
        "matic.broadcasted.predictions.proto",
        "matic.predictions.proto",
    ])?;

    loop {
        let msg =
            match tokio::time::timeout(std::time::Duration::from_secs(5), consumer.recv()).await {
                Ok(Ok(msg)) => msg,
                Ok(Err(e)) => {
                    tracing::warn!("bitquery consumer recv error: {e:?}");
                    continue;
                }
                Err(e) => {
                    tracing::error!("bitquery consumer recv error: {e:?}");
                    continue;
                }
            };

        let payload = match msg.payload() {
            Some(p) => p,
            None => {
                tracing::warn!("bitquery consumer payload is None");
                continue;
            }
        };

        let block_msg = match PredictionMarketBlockMessage::decode(payload) {
            Ok(m) => m,
            Err(e) => {
                tracing::warn!("bitquery proto decode error: {e:?}");
                let _ = consumer.commit_message(&msg, rdkafka::consumer::CommitMode::Async);
                continue;
            }
        };

        for trade in &block_msg.trade_events {
            let Some(ref tx_header) = trade.transaction_header else {
                tracing::error!("bitquery trade event without tx header");
                continue;
            };
            let tx_hash = normalize_tx_hash(&hex::encode(&tx_header.hash));
            event_bus.publish(IndexerEvent::BitTrade(tx_hash)).await;
        }

        if let Err(e) = consumer.commit_message(&msg, rdkafka::consumer::CommitMode::Async) {
            tracing::warn!("bitquery kafka commit error: {e:?}");
        }
    }

    Ok(())
}
