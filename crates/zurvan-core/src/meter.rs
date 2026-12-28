mod profile;
mod writer;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};
use writer::Operation;

use rusqlite::{Connection, params};
use serde::Deserialize;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_util::sync::CancellationToken;
use zurvan_common::{BoxedStream, Result, SessionMeta, TrafficCounters, ZurvanError};

#[derive(Clone, Debug, Deserialize, serde::Serialize)]
pub struct Grant {
    pub account: uuid::Uuid,
    pub epoch: uuid::Uuid,
    pub limit: Option<i64>,
    pub expires: Option<u64>,
    pub inbounds: Vec<String>,
    #[serde(default)]
    pub rates: BTreeMap<String, u16>,
    #[serde(default)]
    pub raw_limit: Option<i64>,
}

#[derive(Deserialize)]
pub struct Policy {
    pub previous_lease: uuid::Uuid,
    pub lease_id: uuid::Uuid,
    pub config_toml: String,
    pub ledger: uuid::Uuid,
    pub until: u64,
    pub grants: BTreeMap<String, Grant>,
}

struct Lease {
    deadline: Instant,
    until: u64,
    grants: BTreeMap<String, Grant>,
}

pub struct Meter {
    db: Mutex<Connection>,
    profile: profile::Profile,
    writer: tokio::sync::mpsc::Sender<writer::Request>,
    _owner: Option<std::fs::File>,
    maximum: u64,
    ledger: uuid::Uuid,
    lease: RwLock<Option<Lease>>,
    pub update: tokio::sync::Mutex<Option<String>>,
}

#[derive(Debug)]
pub(crate) struct Reservation {
    size: usize,
    rate: u16,
}

#[derive(Clone, Debug)]
pub struct Permit {
    meter: Arc<Meter>,
    user: String,
    tag: String,
    account: uuid::Uuid,
    epoch: uuid::Uuid,
}

fn failed(e: impl std::fmt::Display) -> ZurvanError {
    ZurvanError::Other(format!("meter: {e}"))
}

fn now() -> Result<u64> {
    Ok(SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(failed)?
        .as_secs())
}

impl Meter {
    fn fingerprint(config: &zurvan_config::Config) -> Result<String> {
        let value = serde_json::to_value(config).map_err(failed)?;
        Ok(blake3::hash(&serde_json::to_vec(&value).map_err(failed)?).to_string())
    }

    pub fn from_env(config: &zurvan_config::Config) -> Result<Option<Arc<Self>>> {
        std::env::var_os("THEHOLE_LEDGER")
            .map(|path| {
                if path.is_empty() || path == ":memory:" {
                    return Err(failed("persistent file required"));
                }
                let maximum = std::env::var("THEHOLE_OFFLINE_MAX_SECS")
                    .map_or(Ok(120), |v| v.parse::<u64>())
                    .map_err(failed)?;
                if !(120..=3600).contains(&maximum) {
                    return Err(failed("invalid offline limit"));
                }
                let owner = std::fs::File::options()
                    .create(true)
                    .append(true)
                    .open(&path)
                    .map_err(failed)?;
                owner.try_lock().map_err(failed)?;
                let digest = if maximum > 120 {
                    Self::fingerprint(config)?
                } else {
                    String::new()
                };
                Self::recover(
                    Connection::open(path).map_err(failed)?,
                    maximum,
                    &digest,
                    Some(owner),
                )
            })
            .transpose()
    }

    #[cfg(test)]
    fn open(db: Connection) -> Result<Arc<Self>> {
        Self::recover(db, 120, "", None)
    }

    fn recover(
        db: Connection,
        maximum: u64,
        digest: &str,
        owner: Option<std::fs::File>,
    ) -> Result<Arc<Self>> {
        db.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;
            CREATE TABLE IF NOT EXISTS offline(singleton INTEGER PRIMARY KEY CHECK(singleton=1),ledger TEXT,lease TEXT,issued INTEGER,until INTEGER,digest TEXT,grants TEXT);
            CREATE TABLE IF NOT EXISTS identity(id INTEGER PRIMARY KEY, value TEXT NOT NULL);
            INSERT OR IGNORE INTO identity VALUES(2,'00000000-0000-0000-0000-000000000000');
            CREATE TABLE IF NOT EXISTS usage(account TEXT, epoch TEXT, tag TEXT,
              up INTEGER NOT NULL DEFAULT 0, down INTEGER NOT NULL DEFAULT 0,
              pending INTEGER NOT NULL DEFAULT 0 CHECK(pending>=0),
              PRIMARY KEY(account,epoch,tag)) WITHOUT ROWID;
            BEGIN IMMEDIATE;
            CREATE TABLE IF NOT EXISTS charges(account TEXT, epoch TEXT,
              up INTEGER NOT NULL DEFAULT 0, down INTEGER NOT NULL DEFAULT 0,
              fraction INTEGER NOT NULL DEFAULT 0 CHECK(fraction BETWEEN 0 AND 99),
              reserved INTEGER NOT NULL DEFAULT 0 CHECK(reserved>=0),
              PRIMARY KEY(account,epoch)) WITHOUT ROWID;
            INSERT OR IGNORE INTO charges(account,epoch,up,down,reserved)
              SELECT account,epoch,sum(up),sum(down),sum(pending)*100 FROM usage GROUP BY account,epoch;
            COMMIT;",
        )
        .map_err(failed)?;
        db.execute(
            "INSERT OR IGNORE INTO identity VALUES(1,?)",
            [uuid::Uuid::new_v4().to_string()],
        )
        .map_err(failed)?;
        let id: String = db
            .query_row("SELECT value FROM identity WHERE id=1", [], |row| {
                row.get(0)
            })
            .map_err(failed)?;
        let time = now()?;
        let mut lease = None;
        if maximum > 120 {
            use rusqlite::OptionalExtension;
            let stored:Option<(u64,String)>=db.query_row("SELECT until,grants FROM offline WHERE ledger=? AND lease=(SELECT value FROM identity WHERE id=2) AND issued<=? AND until>? AND until-issued<=? AND digest=?",params![id,time,time,maximum,digest],|row| Ok((row.get(0)?,row.get(1)?))).optional().map_err(failed)?;
            if let Some((until, json)) = stored {
                lease = Some(Lease {
                    deadline: Instant::now() + Duration::from_secs(until - time),
                    until,
                    grants: serde_json::from_str(&json).map_err(failed)?,
                });
            }
        }
        if lease.is_none() {
            db.execute("DELETE FROM offline", []).map_err(failed)?;
        }
        Ok(Arc::new(Self {
            _owner: owner,
            maximum,
            db: Mutex::new(db),
            profile: profile::Profile::from_env(),
            writer: writer::start()?,
            ledger: id.parse().map_err(failed)?,
            lease: RwLock::new(lease),
            update: tokio::sync::Mutex::new(None),
        }))
    }

    fn applied_lease(db: &Connection) -> Result<uuid::Uuid> {
        let id: String = db
            .query_row("SELECT value FROM identity WHERE id=2", [], |row| {
                row.get(0)
            })
            .map_err(failed)?;
        id.parse().map_err(failed)
    }

    pub fn validate(&self, policy: &Policy) -> Result<()> {
        let t = now()?;
        let applied = Self::applied_lease(&*self.db.lock().map_err(failed)?)?;
        if policy.previous_lease != applied
            || policy.lease_id.is_nil()
            || policy.lease_id == applied
        {
            return Err(failed(
                "policy history mismatch, reconcile controller and ledger",
            ));
        }
        if policy.ledger != self.ledger
            || policy.until <= t
            || policy.until > t + self.maximum
            || policy.grants.values().any(|g| {
                g.limit.is_some_and(|n| n < 0)
                    || g.raw_limit.is_some_and(|n| n < 0)
                    || g.rates.values().any(|r| *r > 1000)
                    || (!g.rates.is_empty() && !g.inbounds.is_empty())
            })
        {
            return Err(failed("wrong ledger, invalid grant or expired policy"));
        }
        Ok(())
    }

    pub fn install(&self, policy: Policy) -> Result<()> {
        self.validate(&policy)?;
        let deadline = Instant::now() + Duration::from_secs(policy.until.saturating_sub(now()?));
        let cached = if self.maximum > 120 {
            let config = zurvan_config::load_from_str(
                &policy.config_toml,
                Some(zurvan_config::ConfigFormat::Toml),
            )
            .map_err(failed)?;
            Some((
                Self::fingerprint(&config)?,
                serde_json::to_string(&policy.grants).map_err(failed)?,
            ))
        } else {
            None
        };
        let mut db = self.db.lock().map_err(failed)?;
        let tx = db.transaction().map_err(failed)?;
        let updated = tx
            .execute(
                "UPDATE identity SET value=?1 WHERE id=2 AND value=?2",
                params![
                    policy.lease_id.to_string(),
                    policy.previous_lease.to_string()
                ],
            )
            .map_err(failed)?;
        if updated != 1 {
            return Err(failed("policy changed during installation"));
        }
        if let Some((digest, json)) = cached {
            tx.execute(
                "INSERT OR REPLACE INTO offline VALUES(1,?,?,?,?,?,?)",
                params![
                    self.ledger.to_string(),
                    policy.lease_id.to_string(),
                    now()?,
                    policy.until,
                    digest,
                    json
                ],
            )
            .map_err(failed)?;
        }
        tx.commit().map_err(failed)?;
        *self.lease.write().map_err(failed)? = Some(Lease {
            deadline,
            until: policy.until,
            grants: policy.grants,
        });
        Ok(())
    }

    fn grant(&self, name: &str, tag: &str) -> Result<Grant> {
        let time = now()?;
        let lease = self.lease.read().map_err(failed)?;
        lease
            .as_ref()
            .filter(|l| Instant::now() < l.deadline && time < l.until)
            .and_then(|l| l.grants.get(name))
            .filter(|g| {
                g.expires.is_none_or(|t| time < t)
                    && (g.rates.contains_key(tag) || g.inbounds.iter().any(|s| s == tag))
            })
            .cloned()
            .ok_or(ZurvanError::Cancelled)
    }

    pub fn permit(self: &Arc<Self>, meta: &SessionMeta) -> Result<Permit> {
        let user = meta.user_id.as_deref().ok_or(ZurvanError::Cancelled)?;
        let g = self.grant(user, &meta.inbound_tag)?;
        Ok(Permit {
            meter: self.clone(),
            user: user.into(),
            tag: meta.inbound_tag.to_string(),
            account: g.account,
            epoch: g.epoch,
        })
    }

    pub fn snapshot(&self) -> Result<serde_json::Value> {
        let db = self.db.lock().map_err(failed)?;
        let collect = |select: &str| -> Result<Vec<serde_json::Value>> {
            let mut query = db.prepare(select).map_err(failed)?;
            let rows = query
                .query_map([], |r| {
                    Ok(serde_json::json!({
                        "name":r.get::<_,String>(0)?, "bytes_up":r.get::<_,i64>(1)?,
                        "bytes_down":r.get::<_,i64>(2)?, "unsettled":r.get::<_,i64>(3)?
                    }))
                })
                .map_err(failed)?;
            rows.collect::<rusqlite::Result<Vec<_>>>().map_err(failed)
        };
        let mut report = serde_json::json!({
            "runtime_id":self.ledger, "durable":true,
            "applied_lease": Self::applied_lease(&db)?,
            "users":collect("SELECT account||'/'||epoch,up,down,(reserved+99)/100 FROM charges")?,
            "raw_users":collect("SELECT account||'/'||epoch,sum(up),sum(down),sum(pending) FROM usage GROUP BY account,epoch")?,
            "inbounds":collect("SELECT tag,sum(up),sum(down),sum(pending) FROM usage GROUP BY tag")?
        });
        if let Some(profile) = self.profile.snapshot(&db) {
            report["meter_profile"] = profile;
        }
        Ok(report)
    }
}

impl Permit {
    pub fn check(&self) -> Result<Grant> {
        let g = self.meter.grant(&self.user, &self.tag)?;
        if g.account != self.account || g.epoch != self.epoch {
            return Err(ZurvanError::Cancelled);
        }
        Ok(g)
    }

    pub(crate) async fn reserve(&self, len: usize, whole: bool) -> Result<Reservation> {
        let wanted = i64::try_from(len).map_err(failed)?;
        self.submit(Operation::Reserve { wanted, whole })
            .await?
            .ok_or_else(|| failed("missing reservation"))
    }

    pub(crate) async fn check_admission(&self) -> Result<()> {
        let grant = self.check()?;
        if grant.limit.is_none() && grant.raw_limit.is_none() {
            return Ok(());
        }
        self.submit(Operation::Admit).await.map(|_| ())
    }

    fn admit_sync(&self, db: &Connection) -> Result<()> {
        if self.available(db, &self.check()?, 1)? < 1 {
            return Err(failed("quota exhausted"));
        }
        Ok(())
    }

    fn available(&self, db: &Connection, grant: &Grant, wanted: i64) -> Result<i64> {
        let key = self.account.to_string();
        let epoch = self.epoch.to_string();
        let rate = grant.rates.get(&self.tag).copied().unwrap_or(100);
        let mut n = wanted;
        if let Some(cap) = grant.raw_limit {
            let used: i64 = db.query_row("SELECT coalesce(sum(up+down+pending),0) FROM usage WHERE account=?1 AND epoch=?2", params![key,epoch], |r|r.get(0)).map_err(failed)?;
            n = n.min(cap.saturating_sub(used));
        }
        if let Some(cap) = grant.limit.filter(|_| rate != 0) {
            let (used, extra): (i64, i64) = db
                .query_row(
                    "SELECT coalesce(sum(up+down),0),coalesce(sum(fraction+reserved),0) FROM charges WHERE account=? AND epoch=?",
                    params![key, epoch],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )
                .map_err(failed)?;
            let budget = (i128::from(cap) - i128::from(used)) * 100 - i128::from(extra);
            n = i64::try_from(i128::from(n).min(budget / i128::from(rate))).map_err(failed)?;
        }
        Ok(n)
    }

    fn reserve_sync(&self, tx: &Connection, wanted: i64, whole: bool) -> Result<Reservation> {
        let grant = self.check()?;
        let key = self.account.to_string();
        let epoch = self.epoch.to_string();
        let rate = grant.rates.get(&self.tag).copied().unwrap_or(100);
        tx.execute(
            "INSERT OR IGNORE INTO charges(account,epoch) VALUES(?,?)",
            params![key, epoch],
        )
        .map_err(failed)?;
        let n = self.available(tx, &grant, wanted)?;
        if n <= 0 || (whole && n < wanted) {
            return Err(failed("quota exhausted"));
        }
        let cost = n
            .checked_mul(i64::from(rate))
            .ok_or_else(|| failed("reservation overflow"))?;
        tx.execute(
            "UPDATE charges SET reserved=reserved+? WHERE account=? AND epoch=?",
            params![cost, key, epoch],
        )
        .map_err(failed)?;
        tx.execute(
            "INSERT INTO usage(account,epoch,tag,pending) VALUES(?,?,?,?)
                ON CONFLICT(account,epoch,tag) DO UPDATE SET pending=pending+excluded.pending",
            params![key, epoch, self.tag, n],
        )
        .map_err(failed)?;
        Ok(Reservation {
            size: usize::try_from(n).map_err(failed)?,
            rate,
        })
    }

    pub(crate) async fn settle(
        &self,
        reservation: Reservation,
        written: usize,
        up: bool,
    ) -> Result<()> {
        if written > reservation.size {
            return Err(failed("invalid settlement"));
        }
        self.submit(Operation::Settle {
            ticket: reservation,
            written,
            up,
        })
        .await
        .map(|_| ())
    }

    fn settle_sync(
        &self,
        tx: &Connection,
        reservation: &Reservation,
        written: usize,
        up: bool,
    ) -> Result<()> {
        let key = self.account.to_string();
        let epoch = self.epoch.to_string();
        let rate = i64::from(reservation.rate);
        let cost = i64::try_from(written).map_err(failed)? * rate;
        let reserved = i64::try_from(reservation.size).map_err(failed)? * rate;
        if tx
            .execute(
                "UPDATE usage SET pending=pending-?1, up=up+?2, down=down+?3
                WHERE account=?4 AND epoch=?5 AND tag=?6",
                params![
                    reservation.size,
                    if up { written } else { 0 },
                    if up { 0 } else { written },
                    key,
                    epoch,
                    self.tag
                ],
            )
            .map_err(failed)?
            != 1
            || tx
                .execute(
                    "UPDATE charges SET reserved=reserved-?1,
                up=up+CASE WHEN ?2 THEN (fraction+?3)/100 ELSE 0 END,
                down=down+CASE WHEN ?2 THEN 0 ELSE (fraction+?3)/100 END,
                fraction=(fraction+?3)%100 WHERE account=?4 AND epoch=?5",
                    params![reserved, up, cost, key, epoch],
                )
                .map_err(failed)?
                != 1
        {
            return Err(failed("lost reservation"));
        }
        Ok(())
    }

    async fn transfer(
        &self,
        mut reader: impl AsyncRead + Unpin,
        mut writer: impl AsyncWrite + Unpin,
        counters: &TrafficCounters,
        up: bool,
    ) -> Result<()> {
        const MAX_BUFFER: usize = 64 * 1024;
        let mut buf = vec![0_u8; 8 * 1024];
        loop {
            let count = reader.read(&mut buf).await?;
            if count == 0 {
                writer.shutdown().await?;
                return Ok(());
            }
            let mut offset = 0;
            while offset < count {
                let ticket = self.reserve(count - offset, false).await?;
                let n = ticket.size;
                self.check()?;
                let result = writer.write(&buf[offset..offset + n]).await;
                let sent = result.as_ref().copied().unwrap_or_default();
                self.settle(ticket, sent, up).await?;
                if result? == 0 {
                    return Err(failed("write zero"));
                }
                if up {
                    counters.record_up(sent as u64);
                } else {
                    counters.record_down(sent as u64);
                }
                offset += sent;
            }
            writer.flush().await?;
            if count == buf.len() && count < MAX_BUFFER {
                buf.resize((count * 2).min(MAX_BUFFER), 0);
            }
        }
    }

    pub async fn relay(
        &self,
        inbound: BoxedStream,
        outbound: BoxedStream,
        counters: Arc<TrafficCounters>,
        cancel: CancellationToken,
        idle: Duration,
    ) -> Result<()> {
        let (ir, iw) = tokio::io::split(inbound);
        let (or, ow) = tokio::io::split(outbound);
        let mut last = (0, 0);
        let mut active = Instant::now();
        let watchdog = async {
            loop {
                tokio::time::sleep(Duration::from_millis(250)).await;
                self.check()?;
                let s = counters.snapshot();
                if (s.bytes_up, s.bytes_down) != last {
                    active = Instant::now();
                    last = (s.bytes_up, s.bytes_down);
                }
                if active.elapsed() >= idle {
                    return Err(ZurvanError::Cancelled);
                }
            }
        };
        tokio::select! {
            biased;
            () = cancel.cancelled()=>Ok(()),
            r = watchdog => r,
            result = async {tokio::try_join!(self.transfer(ir,ow,&counters,true),self.transfer(or,iw,&counters,false))} => result.map(|_|()),
        }
    }
}

impl std::fmt::Debug for Meter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Meter")
            .field("ledger", &self.ledger)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for Policy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Policy")
            .field("until", &self.until)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn start_together<F: Future>(permit: &Permit, operations: &mut [std::pin::Pin<Box<F>>]) {
        let _db = permit.meter.db.lock().unwrap();
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        for operation in operations {
            assert!(operation.as_mut().poll(&mut cx).is_pending());
        }
    }

    #[tokio::test]
    async fn concurrent_writes_share_wal_frames_and_publish_only_durable_balances() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger");
        let p = funded(Connection::open(&path).unwrap(), 48);
        let reader = Connection::open(&path).unwrap();
        reader
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
        let mut requests: Vec<_> = (0..24).map(|_| Box::pin(p.reserve(2, true))).collect();
        start_together(&p, &mut requests);
        let mut tickets = Vec::new();
        for r in requests {
            tickets.push(r.await.unwrap());
        }
        let pending = || {
            reader
                .query_row("SELECT pending, up FROM usage", [], |row| {
                    Ok((row.get::<_, i64>(0)?, row.get::<_, i64>(1)?))
                })
                .unwrap()
        };
        assert_eq!(pending(), (48, 0));
        let mut writes: Vec<_> = tickets
            .into_iter()
            .map(|r| Box::pin(p.settle(r, 1, true)))
            .collect();
        start_together(&p, &mut writes);
        for w in writes {
            w.await.unwrap();
        }
        assert_eq!(pending(), (0, 24));
        let frames: i64 = reader
            .query_row("PRAGMA wal_checkpoint(PASSIVE)", [], |row| row.get(1))
            .unwrap();
        assert_eq!(frames, 4, "two pages each for reservation and settlement");
    }

    #[tokio::test]
    async fn failed_usage_update_cannot_consume_sibling_quota() {
        let p = funded(Connection::open_in_memory().unwrap(), 10);
        p.meter.db.lock().unwrap().execute_batch(
            "CREATE TRIGGER reject_three BEFORE INSERT ON usage WHEN NEW.pending=3 BEGIN SELECT RAISE(FAIL,'blocked'); END;"
        ).unwrap();
        let mut requests = [Box::pin(p.reserve(3, true)), Box::pin(p.reserve(10, true))];
        start_together(&p, &mut requests);
        let [bad, good] = requests;
        assert!(bad.await.is_err());
        let ticket = good.await.unwrap();
        assert_eq!(p.meter.snapshot().unwrap()["users"][0]["unsettled"], 10);
        p.settle(ticket, 10, true).await.unwrap();
        assert!(p.reserve(1, true).await.is_err());
    }

    #[tokio::test]
    async fn failed_commit_cannot_acknowledge_any_reservation() {
        let p = funded(Connection::open_in_memory().unwrap(), 10);
        p.meter.db.lock().unwrap().execute_batch(
            "PRAGMA foreign_keys=ON;
             CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(id INTEGER REFERENCES parent(id) DEFERRABLE INITIALLY DEFERRED);
             CREATE TRIGGER reject_commit AFTER INSERT ON usage BEGIN INSERT INTO child VALUES(1); END;"
        ).unwrap();
        let mut requests = [Box::pin(p.reserve(3, true)), Box::pin(p.reserve(7, true))];
        start_together(&p, &mut requests);
        for request in requests {
            assert!(request.await.is_err());
        }
        let snapshot = p.meter.snapshot().unwrap();
        assert_eq!(snapshot["users"], serde_json::json!([]));
        assert_eq!(snapshot["raw_users"], serde_json::json!([]));
    }

    #[tokio::test]
    async fn cancellation_skips_unstarted_reserves_but_finishes_submitted_settlements() {
        let p = funded(Connection::open_in_memory().unwrap(), 10);
        let ticket = p.reserve(5, true).await.unwrap();
        {
            let _db = p.meter.db.lock().unwrap();
            let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
            assert!(
                Box::pin(p.reserve(5, true))
                    .as_mut()
                    .poll(&mut cx)
                    .is_pending()
            );
            assert!(
                Box::pin(p.settle(ticket, 4, true))
                    .as_mut()
                    .poll(&mut cx)
                    .is_pending()
            );
        }
        let last = p.reserve(6, true).await.unwrap();
        p.settle(last, 6, false).await.unwrap();
        let report = p.meter.snapshot().unwrap();
        assert_eq!(report["users"][0]["unsettled"], 0);
        assert_eq!(report["users"][0]["bytes_up"], 4);
        assert_eq!(report["users"][0]["bytes_down"], 6);
    }

    #[tokio::test]
    async fn process_kill_preserves_acknowledged_writes_and_pending_quota() {
        if let Some(path) = std::env::var_os("ZURVAN_CHILD_LEDGER_TEST") {
            let path = std::path::PathBuf::from(path);
            let p = funded(Connection::open(&path).unwrap(), 64);
            let mut requests: Vec<_> = (0..8).map(|_| Box::pin(p.reserve(8, true))).collect();
            start_together(&p, &mut requests);
            let mut tickets = Vec::new();
            for r in requests {
                tickets.push(r.await.unwrap());
            }
            let mut writes: Vec<_> = tickets
                .into_iter()
                .take(7)
                .map(|r| Box::pin(p.settle(r, 7, true)))
                .collect();
            start_together(&p, &mut writes);
            for w in writes {
                w.await.unwrap();
            }
            std::fs::write(path.with_extension("ready"), b"").unwrap();
            std::thread::sleep(Duration::from_secs(30));
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger");
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "meter::tests::process_kill_preserves_acknowledged_writes_and_pending_quota",
            ])
            .env("ZURVAN_CHILD_LEDGER_TEST", &path)
            .spawn()
            .unwrap();
        let start = Instant::now();
        while !path.with_extension("ready").exists() && start.elapsed() < Duration::from_secs(10) {
            assert!(child.try_wait().unwrap().is_none());
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        child.kill().unwrap();
        assert!(!child.wait().unwrap().success());
        assert!(path.with_extension("ready").exists());
        let reopened = Meter::open(Connection::open(path).unwrap()).unwrap();
        let report = reopened.snapshot().unwrap();
        assert_eq!(report["raw_users"], report["users"]);
        assert_eq!(report["users"][0]["bytes_up"], 49);
        assert_eq!(report["users"][0]["unsettled"], 8);
    }

    #[test]
    fn saturated_meter_progresses_without_blocking_pool_capacity() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .max_blocking_threads(1)
            .enable_time()
            .build()
            .unwrap();
        rt.block_on(async {
            let p = funded(Connection::open_in_memory().unwrap(), 300);
            let mut tickets = Vec::new();
            for _ in 0..270 {
                tickets.push(p.reserve(1, true).await.unwrap());
            }
            let (release, wait) = std::sync::mpsc::channel::<()>();
            let (started, ready) = tokio::sync::oneshot::channel();
            let blocker = tokio::task::spawn_blocking(move || {
                started.send(()).unwrap();
                let _ = wait.recv_timeout(Duration::from_secs(8));
            });
            ready.await.unwrap();
            let mut writes: Vec<_> = tickets
                .into_iter()
                .map(|r| Box::pin(p.settle(r, 1, true)))
                .collect();
            start_together(&p, &mut writes);
            drop(writes);
            let progress = tokio::time::timeout(Duration::from_secs(3), async {
                p.check_admission().await.unwrap();
                while p.meter.snapshot().unwrap()["users"][0]["unsettled"] != 0 {
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            })
            .await;
            drop(release);
            blocker.await.unwrap();
            assert!(progress.is_ok());
            assert_eq!(p.meter.snapshot().unwrap()["users"][0]["bytes_up"], 270);
        });
    }

    #[tokio::test]
    async fn saturated_queue_keeps_cancelled_settlements_and_enforces_both_caps() {
        let p = funded(Connection::open_in_memory().unwrap(), 270);
        let mut tickets = Vec::new();
        for _ in 0..270 {
            tickets.push(p.reserve(1, true).await.unwrap());
        }
        let mut settlements: Vec<_> = tickets
            .into_iter()
            .map(|r| Box::pin(p.settle(r, 1, true)))
            .collect();
        start_together(&p, &mut settlements);
        drop(settlements);
        tokio::time::timeout(Duration::from_secs(10), async {
            while p.meter.snapshot().unwrap()["users"][0]["unsettled"] != 0 {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        let report = p.meter.snapshot().unwrap();
        assert_eq!(report["raw_users"], report["users"]);
        assert_eq!(report["users"][0]["bytes_up"], 270);
        assert!(p.reserve(1, true).await.is_err());
    }

    #[tokio::test]
    async fn growing_transfer_preserves_bytes_and_quota() {
        let data: Vec<u8> = (0..=255).cycle().take(196_611).collect();
        let p = funded(Connection::open_in_memory().unwrap(), data.len() as i64);
        let counters = TrafficCounters::default();
        let mut out = Vec::new();
        p.transfer(data.as_slice(), &mut out, &counters, true)
            .await
            .unwrap();
        assert_eq!(out.len(), data.len());
        assert_eq!(out, data);
        assert_eq!(counters.snapshot().bytes_up, data.len() as u64);
        assert_eq!(counters.snapshot().packets_up, 6);
        assert!(p.check_admission().await.is_err());
        let usage = p.meter.snapshot().unwrap();
        assert_eq!(usage["users"][0]["bytes_up"], data.len());
        assert_eq!(usage["users"][0]["unsettled"], 0);
    }

    fn funded(db: Connection, budget: i64) -> Permit {
        let meter = Meter::open(db).unwrap();
        let account = uuid::Uuid::new_v4();
        let epoch = uuid::Uuid::new_v4();
        let grant = Grant {
            account,
            epoch,
            limit: Some(budget),
            expires: None,
            inbounds: vec!["lab".into()],
            rates: BTreeMap::new(),
            raw_limit: Some(budget),
        };
        meter
            .install(Policy {
                previous_lease: uuid::Uuid::nil(),
                lease_id: uuid::Uuid::new_v4(),
                ledger: meter.ledger,
                config_toml: String::new(),
                until: now().unwrap() + 100,
                grants: BTreeMap::from([("test".into(), grant)]),
            })
            .unwrap();
        Permit {
            meter,
            user: "test".into(),
            tag: "lab".into(),
            account,
            epoch,
        }
    }

    #[tokio::test]
    async fn meter_profile_tracks_durable_operations() {
        let dir = tempfile::tempdir().unwrap();
        let permit = funded(Connection::open(dir.path().join("ledger")).unwrap(), 10);
        let ticket = permit.reserve(8, true).await.unwrap();
        permit.settle(ticket, 5, true).await.unwrap();
        let report = permit.meter.snapshot().unwrap();
        if std::env::var("THEHOLE_METER_PROFILE").as_deref() != Ok("1") {
            assert!(report.get("meter_profile").is_none());
            return;
        }
        let profile = &report["meter_profile"];
        for phase in ["reserve", "settle", "lock", "begin", "sql", "commit"] {
            let count = if matches!(phase, "reserve" | "settle") {
                1
            } else {
                2
            };
            assert_eq!(profile[phase]["count"], count, "{phase}");
            assert!(profile[phase]["total_ns"].as_u64().unwrap() > 0);
        }
        assert_eq!(profile["journal"], "wal");
        assert_eq!(profile["synchronous"], 2);
    }

    #[test]
    fn offline_recovery_is_bounded_and_bound_to_config_and_history() {
        let config = r#"[[outbounds]]
tag="direct"
type="direct"
[route]
final="direct"
"#;
        let parsed =
            zurvan_config::load_from_str(config, Some(zurvan_config::ConfigFormat::Toml)).unwrap();
        let digest = Meter::fingerprint(&parsed).unwrap();
        for (change, expected) in [
            ("SELECT 1", true),
            ("UPDATE offline SET until=0", false),
            ("UPDATE offline SET issued=issued+600", false),
            ("UPDATE offline SET digest='other'", false),
            ("UPDATE offline SET ledger='other'", false),
            ("UPDATE offline SET lease='other'", false),
            ("UPDATE offline SET until=issued+901", false),
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("ledger");
            let open =
                || Meter::recover(Connection::open(&path).unwrap(), 900, &digest, None).unwrap();
            let m = open();
            let until = now().unwrap() + 800;
            let policy = Policy {
                ledger: m.ledger,
                lease_id: uuid::Uuid::new_v4(),
                previous_lease: uuid::Uuid::nil(),
                config_toml: config.into(),
                until,
                grants: BTreeMap::new(),
            };
            m.install(policy).unwrap();
            m.db.lock().unwrap().execute_batch(change).unwrap();
            drop(m);
            let restored = open();
            assert_eq!(
                restored.lease.read().unwrap().as_ref().map(|l| l.until),
                expected.then_some(until)
            );
        }
    }

    #[test]
    fn rejects_replayed_grant_after_restart() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ledger");
        let open = || Meter::open(Connection::open(&path).unwrap()).unwrap();
        let meter = open();
        let ledger = meter.ledger;
        let policy = |previous_lease, lease_id| Policy {
            ledger,
            lease_id,
            previous_lease,
            until: now().unwrap() + 30,
            grants: BTreeMap::new(),
            config_toml: String::new(),
        };
        let first = uuid::Uuid::new_v4();
        let next = uuid::Uuid::new_v4();
        meter.install(policy(uuid::Uuid::nil(), first)).unwrap();
        meter.install(policy(first, next)).unwrap();
        drop(meter);
        let reopened = open();
        assert!(reopened.install(policy(first, next)).is_err());
        assert!(reopened.install(policy(uuid::Uuid::nil(), first)).is_err());
        assert!(reopened.install(policy(next, next)).is_err());
        assert!(reopened.install(policy(next, uuid::Uuid::new_v4())).is_ok());
    }

    #[tokio::test]
    async fn concurrent_reservations_cannot_exceed_budget() {
        let meter = Meter::open(Connection::open_in_memory().unwrap()).unwrap();
        let account = uuid::Uuid::new_v4();
        let epoch = uuid::Uuid::new_v4();
        let grant = Grant {
            account,
            epoch,
            limit: Some(1024),
            expires: None,
            inbounds: vec!["test".into()],
            rates: BTreeMap::new(),
            raw_limit: None,
        };
        let permit = Permit {
            meter: meter.clone(),
            user: "tester".into(),
            tag: "test".into(),
            account,
            epoch,
        };
        assert!(permit.check().is_err());
        let policy = Policy {
            lease_id: uuid::Uuid::new_v4(),
            previous_lease: uuid::Uuid::nil(),
            config_toml: String::new(),
            ledger: meter.ledger,
            until: now().unwrap() + 15,
            grants: BTreeMap::from([("tester".into(), grant)]),
        };
        meter.install(policy).unwrap();
        let mut jobs = tokio::task::JoinSet::new();
        for _ in 0..32 {
            let client = permit.clone();
            jobs.spawn(async move { client.reserve(99, false).await.map_or(0, |r| r.size) });
        }
        let mut reserved = 0;
        while let Some(n) = jobs.join_next().await {
            reserved += n.unwrap();
        }
        assert_eq!(reserved, 1024);
        assert!(permit.check_admission().await.is_err());
        permit
            .settle(
                Reservation {
                    size: 1024,
                    rate: 100,
                },
                1000,
                true,
            )
            .await
            .unwrap();
        assert!(permit.check_admission().await.is_ok());
        assert_eq!(permit.reserve(64, false).await.unwrap().size, 24);
        assert!(permit.reserve(1, true).await.is_err());
    }

    #[test]
    fn legacy_accounts_migrate_once_with_outstanding_reservations() {
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("old");
        let account = uuid::Uuid::new_v4().to_string();
        let epoch = uuid::Uuid::new_v4().to_string();
        let conn = Connection::open(&db).unwrap();
        conn.execute_batch("CREATE TABLE usage(account TEXT, epoch TEXT, tag TEXT, up INTEGER, down INTEGER, pending INTEGER, PRIMARY KEY(account,epoch,tag)) WITHOUT ROWID;").unwrap();
        conn.execute(
            "INSERT INTO usage VALUES (?1,?2,'a',5,4,1),(?1,?2,'b',2,1,2)",
            params![account, epoch],
        )
        .unwrap();
        let meter = Meter::open(conn).unwrap();
        let first = meter.snapshot().unwrap();
        assert_eq!(first["users"], first["raw_users"]);
        assert_eq!(first["users"][0]["bytes_up"], 7);
        assert_eq!(first["users"][0]["unsettled"], 3);
        drop(meter);
        let reopened = Meter::open(Connection::open(&db).unwrap()).unwrap();
        assert_eq!(first, reopened.snapshot().unwrap());
    }

    #[tokio::test]
    async fn mixed_routes_partial_writes_reload_and_restart() {
        let temp = tempfile::tempdir().unwrap();
        let db = temp.path().join("test");
        let open = || Meter::open(Connection::open(&db).unwrap()).unwrap();
        let meter = open();
        let account = uuid::Uuid::new_v4();
        let epoch = uuid::Uuid::new_v4();
        let install = |rate| {
            let previous_lease = Meter::applied_lease(&meter.db.lock().unwrap()).unwrap();
            meter.install(Policy {
                previous_lease,
                lease_id: uuid::Uuid::new_v4(),
                config_toml: String::new(),
                ledger: meter.ledger,
                until: now().unwrap() + 60,
                grants: BTreeMap::from([(
                    "one".into(),
                    Grant {
                        account,
                        epoch,
                        limit: Some(6),
                        raw_limit: Some(12),
                        expires: None,
                        inbounds: vec![],
                        rates: BTreeMap::from([
                            ("half".into(), rate),
                            ("premium".into(), 200),
                            ("free".into(), 0),
                        ]),
                    },
                )]),
            })
        };
        let route = |tag: &str| Permit {
            meter: meter.clone(),
            user: "one".into(),
            account,
            epoch,
            tag: tag.into(),
        };
        assert!(install(1001).is_err());
        install(50).unwrap();
        let half = route("half");
        let premium = route("premium");
        let free = route("free");
        let ticket = half.reserve(5, false).await.unwrap();
        assert!(premium.reserve(2, true).await.is_err());
        install(100).unwrap();
        half.settle(ticket, 3, true).await.unwrap();
        install(50).unwrap();
        half.settle(half.reserve(1, true).await.unwrap(), 1, false)
            .await
            .unwrap();
        premium
            .settle(premium.reserve(2, true).await.unwrap(), 2, true)
            .await
            .unwrap();
        assert!(half.reserve(1, false).await.is_err());
        let ticket = free.reserve(15, false).await.unwrap();
        assert_eq!(ticket.size, 6);
        free.settle(ticket, 6, false).await.unwrap();
        assert!(free.reserve(1, false).await.is_err());
        let report = open().snapshot().unwrap();
        assert_eq!(report["users"][0]["bytes_up"], 5);
        assert_eq!(report["users"][0]["bytes_down"], 1);
        assert_eq!(report["raw_users"][0]["bytes_down"], 7);
        assert_eq!(report["raw_users"][0]["bytes_up"], 5);
        assert_eq!(report["users"][0]["unsettled"], 0);
    }
}
