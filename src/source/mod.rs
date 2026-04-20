mod yellowstone;

pub use yellowstone::{YellowstoneDeshredSource, YellowstoneTxSource};

use {
    async_trait::async_trait,
    solana_signature::Signature,
    std::{
        collections::HashMap,
        sync::Arc,
        time::{Duration, Instant},
    },
    thiserror::Error,
    tokio::sync::Barrier,
    tracing::info,
};

pub type TimestampMap = HashMap<Signature, Instant>;
pub type Result<T> = std::result::Result<T, SourceError>;

const PROGRESS_INTERVAL: Duration = Duration::from_secs(5);

fn log_progress(
    last_progress: &mut Instant,
    source: &'static str,
    count: usize,
    remaining: Duration,
) {
    if last_progress.elapsed() >= PROGRESS_INTERVAL {
        info!(
            source,
            count,
            remaining_secs = remaining.as_secs(),
            "Progress"
        );
        *last_progress = Instant::now();
    }
}

#[derive(Debug, Error)]
pub enum SourceError {
    #[error("failed to connect to Yellowstone at {endpoint}: {source}")]
    YellowstoneConnect {
        endpoint: String,
        #[source]
        source: yellowstone_grpc_client::GeyserGrpcBuilderError,
    },

    #[error("failed to subscribe to Yellowstone {subscription_type} at {endpoint}: {source}")]
    YellowstoneSubscribe {
        endpoint: String,
        subscription_type: &'static str,
        #[source]
        source: yellowstone_grpc_client::GeyserGrpcClientError,
    },

    #[error("Yellowstone stream error: {0}")]
    YellowstoneStream(#[source] tonic::Status),
}

#[derive(Clone, Debug)]
pub struct SourceConfig {
    pub endpoint: String,
    pub x_token: Option<String>,
    pub duration: Duration,
}

#[async_trait]
pub trait TransactionSource: Send + Sync {
    fn name(&self) -> &'static str;
    async fn collect(&self, config: &SourceConfig, barrier: Arc<Barrier>) -> Result<TimestampMap>;
}

#[derive(Clone, Copy, Debug, clap::ValueEnum)]
pub enum SourceType {
    #[value(name = "yellowstone-tx")]
    YellowstoneTx,
    #[value(name = "yellowstone-deshred")]
    YellowstoneDeshred,
}

impl SourceType {
    pub fn create_source(&self) -> Box<dyn TransactionSource> {
        match self {
            Self::YellowstoneTx => Box::new(YellowstoneTxSource),
            Self::YellowstoneDeshred => Box::new(YellowstoneDeshredSource),
        }
    }

    pub const fn name(&self) -> &'static str {
        match self {
            Self::YellowstoneTx => "yellowstone-tx",
            Self::YellowstoneDeshred => "yellowstone-deshred",
        }
    }
}
