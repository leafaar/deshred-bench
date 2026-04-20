use {
    crate::{csv::LatencyRecord, source::TimestampMap},
    std::time::{Instant, SystemTime, UNIX_EPOCH},
};

pub struct AnalyzerResult {
    pub records: Vec<LatencyRecord>,
    pub source_a_only: usize,
    pub source_b_only: usize,
}

#[allow(clippy::cast_possible_truncation, clippy::cast_precision_loss)]
pub fn analyze(
    source_a_map: &TimestampMap,
    source_b_map: &TimestampMap,
    source_a_name: &str,
    source_a_endpoint: &str,
    source_b_name: &str,
    source_b_endpoint: &str,
    base_instant: Instant,
    base_system_time: SystemTime,
) -> AnalyzerResult {
    let mut records = Vec::new();
    let mut source_a_only = 0;
    let mut source_b_only = 0;

    for (signature, instant_a) in source_a_map {
        if let Some(instant_b) = source_b_map.get(signature) {
            let offset_a = instant_a.duration_since(base_instant);
            let offset_b = instant_b.duration_since(base_instant);

            let system_time_a = base_system_time + offset_a;
            let system_time_b = base_system_time + offset_b;

            let unix_ns_a = system_time_a
                .duration_since(UNIX_EPOCH)
                .expect("valid time")
                .as_nanos() as u64;
            let unix_ns_b = system_time_b
                .duration_since(UNIX_EPOCH)
                .expect("valid time")
                .as_nanos() as u64;

            // Positive delta = A was faster (received first)
            let delta_us = if *instant_b > *instant_a {
                (*instant_b - *instant_a).as_micros() as f64
            } else {
                -((*instant_a - *instant_b).as_micros() as f64)
            };

            records.push(LatencyRecord {
                signature: signature.to_string(),
                source_a_name: source_a_name.to_string(),
                source_a_endpoint: source_a_endpoint.to_string(),
                source_b_name: source_b_name.to_string(),
                source_b_endpoint: source_b_endpoint.to_string(),
                source_a_unix_ns: unix_ns_a,
                source_b_unix_ns: unix_ns_b,
                delta_us,
            });
        } else {
            source_a_only += 1;
        }
    }

    for signature in source_b_map.keys() {
        if !source_a_map.contains_key(signature) {
            source_b_only += 1;
        }
    }

    AnalyzerResult {
        records,
        source_a_only,
        source_b_only,
    }
}
