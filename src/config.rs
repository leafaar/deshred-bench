use {
    crate::source::SourceType,
    clap::{Parser, Subcommand},
    std::path::PathBuf,
};

#[derive(Parser)]
#[clap(name = "deshred-benchmark")]
pub struct Config {
    #[command(subcommand)]
    pub command: Command,
}

#[derive(Subcommand)]
pub enum Command {
    Benchmark(BenchmarkConfig),
    Stats(StatsConfig),
}

#[derive(Parser, Clone, Debug)]
pub struct BenchmarkConfig {
    /// Source A type
    #[clap(long, value_enum, default_value = "yellowstone-deshred")]
    pub source_a: SourceType,

    /// Endpoint for source A (also used as default for source B)
    #[clap(short = 'e', long, default_value = "http://127.0.0.1:10000")]
    pub endpoint_a: String,

    /// X-Token for source A (also used as default for source B)
    #[clap(long)]
    pub x_token_a: Option<String>,

    /// Source B type
    #[clap(long, value_enum, default_value = "yellowstone-tx")]
    pub source_b: SourceType,

    /// Endpoint for source B (defaults to endpoint-a if not specified)
    #[clap(long)]
    pub endpoint_b: Option<String>,

    /// X-Token for source B (defaults to x-token-a if not specified)
    #[clap(long)]
    pub x_token_b: Option<String>,

    /// Duration of the benchmark in seconds
    #[clap(short, long, default_value = "30")]
    pub duration_secs: u64,

    /// Output CSV file path
    #[clap(short, long, default_value = "results.csv")]
    pub output: PathBuf,
}

impl BenchmarkConfig {
    pub fn endpoint_b(&self) -> &str {
        self.endpoint_b.as_deref().unwrap_or(&self.endpoint_a)
    }

    pub fn x_token_b(&self) -> Option<String> {
        self.x_token_b
            .clone()
            .or_else(|| self.x_token_a.clone())
    }
}

#[derive(Parser, Clone, Debug)]
pub struct StatsConfig {
    #[clap(short, long)]
    pub input: PathBuf,
}
