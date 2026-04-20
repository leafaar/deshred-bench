use {
    clap::Parser,
    deshred_benchmark::{
        analyzer,
        config::{BenchmarkConfig, Command, Config, StatsConfig},
        csv,
        source::SourceConfig,
        stats,
    },
    std::{
        error::Error,
        sync::Arc,
        time::{Duration, Instant, SystemTime},
    },
    tokio::sync::Barrier,
    tracing::{Level, error, info, warn},
    tracing_subscriber::EnvFilter,
};

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env().add_directive(Level::INFO.into()))
        .init();

    rustls::crypto::ring::default_provider()
        .install_default()
        .expect("Failed to install rustls crypto provider");

    let config = Config::parse();

    let result = match config.command {
        Command::Benchmark(cfg) => run_benchmark(cfg).await,
        Command::Stats(ref cfg) => run_stats(cfg),
    };

    if let Err(e) = result {
        error!("{e}");
        let mut source = e.source();
        while let Some(cause) = source {
            error!("  caused by: {cause}");
            source = cause.source();
        }
        std::process::exit(1);
    }
}

async fn run_benchmark(config: BenchmarkConfig) -> Result<(), Box<dyn Error>> {
    let duration = Duration::from_secs(config.duration_secs);

    let source_a = config.source_a.create_source();
    let source_b = config.source_b.create_source();

    let config_a = SourceConfig {
        endpoint: config.endpoint_a.clone(),
        x_token: config.x_token_a.clone(),
        duration,
    };

    let config_b = SourceConfig {
        endpoint: config.endpoint_b().to_string(),
        x_token: config.x_token_b(),
        duration,
    };

    let barrier = Arc::new(Barrier::new(2));
    let base_instant = Instant::now();
    let base_system_time = SystemTime::now();

    info!(
        source_a = source_a.name(),
        endpoint_a = %config_a.endpoint,
        source_b = source_b.name(),
        endpoint_b = %config_b.endpoint,
        duration_secs = config.duration_secs,
        "Starting benchmark"
    );

    let source_a_name = source_a.name();
    let source_b_name = source_b.name();
    let endpoint_a = config_a.endpoint.clone();
    let endpoint_b = config_b.endpoint.clone();

    let barrier_a = Arc::clone(&barrier);
    let barrier_b = Arc::clone(&barrier);

    let handle_a = tokio::spawn(async move { source_a.collect(&config_a, barrier_a).await });

    let handle_b = tokio::spawn(async move { source_b.collect(&config_b, barrier_b).await });

    let (result_a, result_b) = tokio::join!(handle_a, handle_b);

    let map_a = result_a.expect("source_a task panicked")?;
    let map_b = result_b.expect("source_b task panicked")?;

    info!(
        source_a_count = map_a.len(),
        source_b_count = map_b.len(),
        "Collection complete"
    );

    let result = analyzer::analyze(
        &map_a,
        &map_b,
        source_a_name,
        &endpoint_a,
        source_b_name,
        &endpoint_b,
        base_instant,
        base_system_time,
    );

    info!(
        matched = result.records.len(),
        source_a_only = result.source_a_only,
        source_b_only = result.source_b_only,
        "Analysis complete"
    );

    csv::write_records(&config.output, &result.records)?;
    info!(output = %config.output.display(), "Results written");

    info!("");
    info!("=== Run Summary ===");
    info!("Source A: {} ({})", source_a_name, endpoint_a);
    info!("Source B: {} ({})", source_b_name, endpoint_b);
    info!(
        "Received: A={}, B={}, matched={}, A-only={}, B-only={}",
        map_a.len(),
        map_b.len(),
        result.records.len(),
        result.source_a_only,
        result.source_b_only
    );

    if map_a.is_empty() || map_b.is_empty() {
        warn!(
            "One source produced zero transactions. This usually means that stream is unsupported, disabled, or filtered differently on the endpoint."
        );
    }

    if result.records.is_empty() {
        warn!(
            "No matched transactions were written to CSV. `results.csv` stores only matched pairs, so an empty file is expected in this case."
        );
    }

    if !result.records.is_empty() {
        let computed_stats = stats::compute_stats(&result.records);
        stats::print_stats(&computed_stats);
    }

    Ok(())
}

fn run_stats(config: &StatsConfig) -> Result<(), Box<dyn Error>> {
    let records = csv::read_records(&config.input)?;
    info!(
        count = records.len(),
        input = %config.input.display(),
        "Loaded records"
    );

    if records.is_empty() {
        warn!(
            input = %config.input.display(),
            "No matched records found. This CSV only contains matched pairs, so an empty file usually means the benchmark had no overlap between sources."
        );
        return Ok(());
    }

    let computed_stats = stats::compute_stats(&records);
    stats::print_stats(&computed_stats);

    Ok(())
}
