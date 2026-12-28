use std::collections::BTreeMap;
use std::sync::Mutex;
use std::time::Instant;

#[derive(Default, serde::Serialize)]
struct Metric {
    count: u64,
    total_ns: u128,
    max_ns: u128,
}

#[derive(Default)]
pub(super) struct Profile(Option<Mutex<BTreeMap<&'static str, Metric>>>);

impl Profile {
    pub(super) fn from_env() -> Self {
        Self((std::env::var("THEHOLE_METER_PROFILE").as_deref() == Ok("1")).then(Mutex::default))
    }

    pub(super) fn start(&self) -> Option<Instant> {
        self.0.as_ref().map(|_| Instant::now())
    }

    pub(super) fn record(&self, phase: &'static str, start: Option<Instant>) {
        if let (Some(metrics), Some(start)) = (&self.0, start) {
            let ns = start.elapsed().as_nanos();
            if let Ok(mut metrics) = metrics.lock() {
                let item = metrics.entry(phase).or_default();
                item.count += 1;
                item.total_ns += ns;
                item.max_ns = item.max_ns.max(ns);
            }
        }
    }

    pub(super) fn snapshot(&self, db: &rusqlite::Connection) -> Option<serde_json::Value> {
        let metrics = self.0.as_ref()?.lock().ok()?;
        let mut report = serde_json::to_value(&*metrics).ok()?;
        drop(metrics);
        for (key, pragma) in [
            ("journal", "journal_mode"),
            ("synchronous", "synchronous"),
            ("checkpoint_pages", "wal_autocheckpoint"),
            ("page_bytes", "page_size"),
        ] {
            report[key] = db
                .pragma_query_value(None, pragma, |row| {
                    row.get::<_, rusqlite::types::Value>(0).map(|v| match v {
                        rusqlite::types::Value::Text(s) => s.into(),
                        rusqlite::types::Value::Integer(i) => i.into(),
                        _ => serde_json::Value::Null,
                    })
                })
                .ok()?;
        }
        Some(report)
    }
}
