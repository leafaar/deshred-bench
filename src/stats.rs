use {crate::csv::LatencyRecord, tracing::info};

#[derive(Debug)]
pub struct SourceInfo {
    pub name: String,
    pub endpoint: String,
}

#[derive(Debug, Default)]
pub struct LatencyDistribution {
    pub count: u64,
    pub min: f64,
    pub max: f64,
    pub mean: f64,
    pub p50: f64,
    pub p75: f64,
    pub p90: f64,
    pub p95: f64,
    pub p99: f64,
}

#[derive(Debug)]
pub struct BenchmarkStats {
    pub source_a: SourceInfo,
    pub source_b: SourceInfo,
    pub total_matched: u64,
    /// Distribution of deltas when A was faster (values are positive, in us)
    pub a_faster: LatencyDistribution,
    /// Distribution of deltas when B was faster (values are positive, in us)
    pub b_faster: LatencyDistribution,
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn compute_distribution(values: &mut Vec<f64>) -> LatencyDistribution {
    if values.is_empty() {
        return LatencyDistribution::default();
    }

    let count = values.len() as u64;
    let min = values.iter().copied().fold(f64::INFINITY, f64::min);
    let max = values.iter().copied().fold(f64::NEG_INFINITY, f64::max);
    let mean = values.iter().sum::<f64>() / values.len() as f64;

    values.sort_by(|a, b| a.partial_cmp(b).expect("valid f64"));

    LatencyDistribution {
        count,
        min,
        max,
        mean,
        p50: percentile(values, 0.50),
        p75: percentile(values, 0.75),
        p90: percentile(values, 0.90),
        p95: percentile(values, 0.95),
        p99: percentile(values, 0.99),
    }
}

#[allow(clippy::cast_precision_loss)]
pub fn compute_stats(records: &[LatencyRecord]) -> BenchmarkStats {
    let source_a = records.first().map_or(
        SourceInfo {
            name: "source-a".to_string(),
            endpoint: "".to_string(),
        },
        |r| SourceInfo {
            name: r.source_a_name.clone(),
            endpoint: r.source_a_endpoint.clone(),
        },
    );
    let source_b = records.first().map_or(
        SourceInfo {
            name: "source-b".to_string(),
            endpoint: "".to_string(),
        },
        |r| SourceInfo {
            name: r.source_b_name.clone(),
            endpoint: r.source_b_endpoint.clone(),
        },
    );

    let mut a_faster_deltas: Vec<f64> = Vec::new();
    let mut b_faster_deltas: Vec<f64> = Vec::new();

    for record in records {
        if record.delta_us >= 0.0 {
            a_faster_deltas.push(record.delta_us);
        } else {
            b_faster_deltas.push(-record.delta_us); // Store as positive
        }
    }

    BenchmarkStats {
        source_a,
        source_b,
        total_matched: records.len() as u64,
        a_faster: compute_distribution(&mut a_faster_deltas),
        b_faster: compute_distribution(&mut b_faster_deltas),
    }
}

#[allow(clippy::cast_precision_loss)]
pub fn print_stats(stats: &BenchmarkStats) {
    let a = &stats.a_faster;
    let b = &stats.b_faster;
    let total = stats.total_matched;

    let a_pct = if total > 0 {
        100.0 * a.count as f64 / total as f64
    } else {
        0.0
    };
    let b_pct = if total > 0 {
        100.0 * b.count as f64 / total as f64
    } else {
        0.0
    };

    info!("");
    info!("=== Benchmark Results ===");
    info!("");
    info!("Source A: {} ({})", stats.source_a.name, stats.source_a.endpoint);
    info!("Source B: {} ({})", stats.source_b.name, stats.source_b.endpoint);
    info!("");
    info!("Matched transactions: {}", total);
    info!("");

    info!(
        "A faster: {} ({:.1}%) - by how much (us):",
        a.count, a_pct
    );
    if a.count > 0 {
        info!("  Min:  {:.1}", a.min);
        info!("  P50:  {:.1}", a.p50);
        info!("  P75:  {:.1}", a.p75);
        info!("  P90:  {:.1}", a.p90);
        info!("  P95:  {:.1}", a.p95);
        info!("  P99:  {:.1}", a.p99);
        info!("  Max:  {:.1}", a.max);
        info!("  Mean: {:.1}", a.mean);
    }
    info!("");

    info!(
        "B faster: {} ({:.1}%) - by how much (us):",
        b.count, b_pct
    );
    if b.count > 0 {
        info!("  Min:  {:.1}", b.min);
        info!("  P50:  {:.1}", b.p50);
        info!("  P75:  {:.1}", b.p75);
        info!("  P90:  {:.1}", b.p90);
        info!("  P95:  {:.1}", b.p95);
        info!("  P99:  {:.1}", b.p99);
        info!("  Max:  {:.1}", b.max);
        info!("  Mean: {:.1}", b.mean);
    }
}
