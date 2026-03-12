struct Tracker {
    entries: HashMap<String, LatencyEntry>,
    last_report: Instant,
}

struct LatencyEntry {
    bor_at: Option<i64>,
    bit_at: Option<i64>,
}

impl Tracker {
    fn new() -> Self {
        Self {
            entries: HashMap::new(),
            last_report: Instant::now(),
        }
    }

    fn record_bor(&mut self, tx_hash: &str, ts: i64) {
        self.entries
            .entry(tx_hash.to_string())
            .or_insert(LatencyEntry {
                bor_at: None,
                bit_at: None,
            })
            .bor_at = Some(ts);
    }

    fn record_bit(&mut self, tx_hash: &str, ts: i64) {
        self.entries
            .entry(tx_hash.to_string())
            .or_insert(LatencyEntry {
                bor_at: None,
                bit_at: None,
            })
            .bit_at = Some(ts);
    }

    fn maybe_report(
        &mut self,
    ) {
        if self.last_report.elapsed() < Duration::from_secs(30) {
            return;
        }
        self.last_report = Instant::now();

        let mut deltas: Vec<i64> = Vec::new();
        let mut bit_only = 0u32;
        let mut bor_only = 0u32;
        let mut both = 0u32;

        for entry in self.entries.values() {
            match (entry.bit_at, entry.bor_at) {
                (Some(b), Some(r)) => {
                    deltas.push(r - b);
                    both += 1;
                }
                (Some(_), None) => bit_only += 1,
                (None, Some(_)) => bor_only += 1,
                _ => {}
            }
        }

        if !deltas.is_empty() {
            deltas.sort();
            let avg = deltas.iter().sum::<i64>() as f64 / deltas.len() as f64;
            let median = deltas[deltas.len() / 2];
            let min = deltas[0];
            let max = deltas[deltas.len() - 1];

            info!(
                "REPORT: matched={} avg={:.0}ms median={}ms min={}ms max={}ms | bit_only={} bor_only={}",
                both, avg, median, min, max, bit_only, bor_only
            );
        } else {
            info!(
                "REPORT: no matched pairs yet | bit_only={} bor_only={}",
                bit_only, bor_only
            );
        }
    }
