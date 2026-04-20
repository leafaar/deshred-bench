use {
    serde::{Deserialize, Serialize},
    std::{
        error::Error,
        fs::File,
        io::{BufReader, BufWriter},
        path::Path,
    },
};

#[derive(Debug, Serialize, Deserialize)]
pub struct LatencyRecord {
    pub signature: String,
    pub source_a_name: String,
    pub source_a_endpoint: String,
    pub source_b_name: String,
    pub source_b_endpoint: String,
    pub source_a_unix_ns: u64,
    pub source_b_unix_ns: u64,
    /// Positive = A faster (A received first), Negative = B faster
    pub delta_us: f64,
}

pub fn write_records<P: AsRef<Path>>(path: P, records: &[LatencyRecord]) -> Result<(), Box<dyn Error>> {
    let file = File::create(path)?;
    let writer = BufWriter::new(file);
    let mut csv_writer = csv::Writer::from_writer(writer);

    for record in records {
        csv_writer.serialize(record)?;
    }

    csv_writer.flush()?;
    Ok(())
}

pub fn read_records<P: AsRef<Path>>(path: P) -> Result<Vec<LatencyRecord>, Box<dyn Error>> {
    let file = File::open(path)?;
    let reader = BufReader::new(file);
    let mut csv_reader = csv::Reader::from_reader(reader);

    let mut records = Vec::new();
    for result in csv_reader.deserialize() {
        let record: LatencyRecord = result?;
        records.push(record);
    }

    Ok(records)
}
