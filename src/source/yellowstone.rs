use {
    super::{Result, SourceConfig, SourceError, TimestampMap, TransactionSource, log_progress},
    async_trait::async_trait,
    futures::StreamExt,
    solana_signature::Signature,
    std::{
        collections::{HashMap, hash_map::Entry},
        sync::Arc,
        time::Instant,
    },
    tokio::sync::Barrier,
    tonic::transport::channel::ClientTlsConfig,
    tracing::{debug, info},
    yellowstone_grpc_client::GeyserGrpcClient,
    yellowstone_grpc_proto::prelude::{
        CommitmentLevel, SubscribeDeshredRequest, SubscribeRequest,
        SubscribeRequestFilterDeshredTransactions, SubscribeRequestFilterTransactions,
        subscribe_update::UpdateOneof as Update,
        subscribe_update_deshred::UpdateOneof as DeshredUpdate,
    },
};

async fn create_client(
    endpoint: &str,
    x_token: Option<String>,
) -> Result<GeyserGrpcClient<impl tonic::service::Interceptor + Clone>> {
    let tls_config = ClientTlsConfig::new().with_native_roots();
    GeyserGrpcClient::build_from_shared(endpoint.to_string())
        .map_err(|e| SourceError::YellowstoneConnect {
            endpoint: endpoint.to_string(),
            source: e,
        })?
        .x_token(x_token)
        .map_err(|e| SourceError::YellowstoneConnect {
            endpoint: endpoint.to_string(),
            source: e,
        })?
        .tls_config(tls_config)
        .map_err(|e| SourceError::YellowstoneConnect {
            endpoint: endpoint.to_string(),
            source: e,
        })?
        .max_decoding_message_size(1024 * 1024 * 256)
        .connect()
        .await
        .map_err(|e| SourceError::YellowstoneConnect {
            endpoint: endpoint.to_string(),
            source: e,
        })
}

pub struct YellowstoneTxSource;

#[async_trait]
impl TransactionSource for YellowstoneTxSource {
    fn name(&self) -> &'static str {
        "yellowstone-tx"
    }

    async fn collect(&self, config: &SourceConfig, barrier: Arc<Barrier>) -> Result<TimestampMap> {
        info!(endpoint = %config.endpoint, "Connecting to Yellowstone for transactions");
        let mut client = create_client(&config.endpoint, config.x_token.clone()).await?;
        info!(endpoint = %config.endpoint, "Connected to Yellowstone");

        let mut transactions = HashMap::new();
        transactions.insert(
            "bench".to_string(),
            SubscribeRequestFilterTransactions {
                vote: None,
                failed: None,
                signature: None,
                account_include: vec![],
                account_exclude: vec![],
                account_required: vec![],
            },
        );

        let request = SubscribeRequest {
            transactions,
            commitment: Some(CommitmentLevel::Processed as i32),
            ..Default::default()
        };

        let (_, mut stream) = client
            .subscribe_with_request(Some(request))
            .await
            .map_err(|e| SourceError::YellowstoneSubscribe {
                endpoint: config.endpoint.clone(),
                subscription_type: "transactions",
                source: e,
            })?;
        info!("Subscribed to transactions, waiting for other source...");

        barrier.wait().await;
        info!("Starting transaction collection");
        let deadline = Instant::now() + config.duration;
        let mut map = TimestampMap::new();
        let mut last_progress = Instant::now();
        let mut update_count = 0usize;
        let mut ping_count = 0usize;
        let mut pong_count = 0usize;
        let mut tx_count = 0usize;
        let mut duplicate_tx_count = 0usize;
        let mut other_count = 0usize;

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }

            match tokio::time::timeout(remaining, stream.next()).await {
                Ok(Some(msg)) => {
                    let msg = msg.map_err(SourceError::YellowstoneStream)?;
                    update_count += 1;
                    match msg.update_oneof {
                        Some(Update::Transaction(tx)) => {
                            tx_count += 1;
                            let tx_info = tx.transaction.expect("transaction info");
                            let signature = Signature::try_from(tx_info.signature.as_slice())
                                .expect("valid signature");
                            match map.entry(signature) {
                                Entry::Vacant(entry) => {
                                    entry.insert(Instant::now());
                                    debug!(%signature, "Received transaction");
                                    log_progress(
                                        &mut last_progress,
                                        "yellowstone-tx",
                                        map.len(),
                                        remaining,
                                    );
                                }
                                Entry::Occupied(_) => duplicate_tx_count += 1,
                            }
                        }
                        Some(Update::Ping(_)) => ping_count += 1,
                        Some(Update::Pong(_)) => pong_count += 1,
                        Some(_) => other_count += 1,
                        None => other_count += 1,
                    }
                }
                Ok(None) | Err(_) => break,
            }
        }

        info!(
            count = map.len(),
            updates = update_count,
            tx_updates = tx_count,
            duplicate_tx_updates = duplicate_tx_count,
            ping_updates = ping_count,
            pong_updates = pong_count,
            other_updates = other_count,
            "Transaction collection complete"
        );
        Ok(map)
    }
}

pub struct YellowstoneDeshredSource;

#[async_trait]
impl TransactionSource for YellowstoneDeshredSource {
    fn name(&self) -> &'static str {
        "yellowstone-deshred"
    }

    async fn collect(&self, config: &SourceConfig, barrier: Arc<Barrier>) -> Result<TimestampMap> {
        info!(endpoint = %config.endpoint, "Connecting to Yellowstone for deshred transactions");
        let mut client = create_client(&config.endpoint, config.x_token.clone()).await?;
        info!(endpoint = %config.endpoint, "Connected to Yellowstone");

        let mut deshred_transactions = HashMap::new();
        deshred_transactions.insert(
            "bench".to_string(),
            SubscribeRequestFilterDeshredTransactions {
                vote: None,
                account_include: vec![],
                account_exclude: vec![],
                account_required: vec![],
            },
        );

        let request = SubscribeDeshredRequest {
            deshred_transactions,
            ..Default::default()
        };

        let (_, mut stream) = client
            .subscribe_deshred_with_request(Some(request))
            .await
            .map_err(|e| SourceError::YellowstoneSubscribe {
                endpoint: config.endpoint.clone(),
                subscription_type: "deshred_transactions",
                source: e,
            })?;
        info!("Subscribed to deshred transactions, waiting for other source...");

        barrier.wait().await;
        info!("Starting deshred collection");
        let deadline = Instant::now() + config.duration;
        let mut map = TimestampMap::new();
        let mut last_progress = Instant::now();
        let mut update_count = 0usize;
        let mut ping_count = 0usize;
        let mut pong_count = 0usize;
        let mut deshred_count = 0usize;
        let mut duplicate_deshred_count = 0usize;
        let mut other_count = 0usize;

        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }

            match tokio::time::timeout(remaining, stream.next()).await {
                Ok(Some(msg)) => {
                    let msg = msg.map_err(SourceError::YellowstoneStream)?;
                    update_count += 1;
                    match msg.update_oneof {
                        Some(DeshredUpdate::DeshredTransaction(deshred)) => {
                            deshred_count += 1;
                            let tx_info = deshred.transaction.expect("transaction info");
                            let signature = Signature::try_from(tx_info.signature.as_slice())
                                .expect("valid signature");
                            match map.entry(signature) {
                                Entry::Vacant(entry) => {
                                    entry.insert(Instant::now());
                                    debug!(%signature, "Received deshred transaction");
                                    log_progress(
                                        &mut last_progress,
                                        "yellowstone-deshred",
                                        map.len(),
                                        remaining,
                                    );
                                }
                                Entry::Occupied(_) => duplicate_deshred_count += 1,
                            }
                        }
                        Some(DeshredUpdate::Ping(_)) => ping_count += 1,
                        Some(DeshredUpdate::Pong(_)) => pong_count += 1,
                        Some(_) | None => other_count += 1,
                    }
                }
                Ok(None) | Err(_) => break,
            }
        }

        info!(
            count = map.len(),
            updates = update_count,
            deshred_updates = deshred_count,
            duplicate_deshred_updates = duplicate_deshred_count,
            ping_updates = ping_count,
            pong_updates = pong_count,
            other_updates = other_count,
            "Deshred collection complete"
        );
        Ok(map)
    }
}
