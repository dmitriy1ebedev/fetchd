use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::{path::Path, time::Duration};
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub url: String,
    pub destination: String,
    pub sha256: Option<String>,
    pub expected_size: Option<i64>,
    pub state: String,
    pub priority: i64,
    pub downloaded: i64,
    pub attempts: i64,
    pub worker: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NewJob {
    pub url: String,
    pub destination: String,
    pub sha256: Option<String>,
    pub expected_size: Option<i64>,
    pub priority: i64,
    pub idempotency_key: String,
}

pub struct Queue {
    conn: Connection,
}

const COLUMNS: &str = "id,url,destination,sha256,expected_size,state,\
     priority,downloaded,attempts,worker,error";

fn read_job(row: &rusqlite::Row<'_>) -> rusqlite::Result<Job> {
    Ok(Job {
        id: row.get(0)?,
        url: row.get(1)?,
        destination: row.get(2)?,
        sha256: row.get(3)?,
        expected_size: row.get(4)?,
        state: row.get(5)?,
        priority: row.get(6)?,
        downloaded: row.get(7)?,
        attempts: row.get(8)?,
        worker: row.get(9)?,
        error: row.get(10)?,
    })
}

impl Queue {
    pub fn open(path: &Path) -> Result<Self> {
        static INIT: std::sync::Mutex<()> = std::sync::Mutex::new(());
        let _init = INIT
            .lock()
            .map_err(|_| anyhow::anyhow!("database initialization poisoned"))?;
        let conn = Connection::open(path)?;

        conn.busy_timeout(Duration::from_secs(5))?;

        conn.pragma_update(None, "journal_mode", "WAL")?;
        conn.pragma_update(None, "synchronous", "FULL")?;
        conn.pragma_update(None, "foreign_keys", "ON")?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS jobs (
                id TEXT PRIMARY KEY,
                url TEXT NOT NULL,
                destination TEXT NOT NULL,
                sha256 TEXT,
                expected_size INTEGER,
                state TEXT NOT NULL DEFAULT 'QUEUED'
                    CHECK(state IN (
                        'QUEUED','RUNNING','PAUSED',
                        'VERIFYING','COMPLETED','FAILED',
                        'CANCELLED','RETRY_WAIT',
                        'RECOVERING','PAUSING'
                    )),
                priority INTEGER NOT NULL DEFAULT 0,
                downloaded INTEGER NOT NULL DEFAULT 0
                    CHECK(downloaded >= 0),
                attempts INTEGER NOT NULL DEFAULT 0,
                worker TEXT,
                error TEXT,
                idempotency_key TEXT NOT NULL UNIQUE,
                created_at INTEGER NOT NULL DEFAULT
                    (unixepoch()),
                updated_at INTEGER NOT NULL DEFAULT
                    (unixepoch())
            );

            CREATE UNIQUE INDEX IF NOT EXISTS
                active_destination
            ON jobs(destination)
            WHERE state NOT IN (
                'COMPLETED','FAILED','CANCELLED'
            );

            CREATE INDEX IF NOT EXISTS
                queue_priority
            ON jobs(state, priority DESC, created_at);",
        )?;

        conn.execute_batch("CREATE TABLE IF NOT EXISTS job_digests(job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,sha256 TEXT NOT NULL)")?;
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS worker_leases (
                job_id TEXT PRIMARY KEY
                    REFERENCES jobs(id) ON DELETE CASCADE,
                owner TEXT NOT NULL,
                expires_at INTEGER NOT NULL
            );

            CREATE INDEX IF NOT EXISTS lease_expiration
                ON worker_leases(expires_at);",
        )?;

        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS job_control (
            job_id TEXT PRIMARY KEY REFERENCES jobs(id) ON DELETE CASCADE,
            action TEXT NOT NULL CHECK(action IN ('pause','cancel'))
        );",
        )?;
        conn.execute_batch(
            "CREATE TRIGGER IF NOT EXISTS clear_job_control AFTER UPDATE OF state ON jobs
          WHEN NEW.state IN ('PAUSED','CANCELLED','COMPLETED','FAILED')
          BEGIN DELETE FROM job_control WHERE job_id=NEW.id; END;",
        )?;
        Ok(Self { conn })
    }

    pub fn add(&mut self, job: &NewJob) -> Result<String> {
        ensure!(
            !job.idempotency_key.is_empty() && job.idempotency_key.len() <= 128,
            "invalid idempotency key"
        );

        ensure!((-100..=100).contains(&job.priority), "invalid priority");

        ensure!(
            Path::new(&job.destination).is_absolute(),
            "destination must be absolute"
        );

        let url = reqwest::Url::parse(&job.url)?;

        ensure!(
            matches!(url.scheme(), "http" | "https")
                && url.host_str().is_some()
                && url.username().is_empty()
                && url.password().is_none(),
            "invalid URL"
        );

        if let Some(size) = job.expected_size {
            ensure!(size >= 0, "invalid size");
        }

        if let Some(sha) = &job.sha256 {
            ensure!(
                sha.len() == 64 && sha.bytes().all(|b| b.is_ascii_hexdigit()),
                "invalid SHA256"
            );
        }

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let existing = tx
            .query_row(
                "SELECT id,url,destination,sha256,
                    expected_size,priority
             FROM jobs WHERE idempotency_key=?1",
                [&job.idempotency_key],
                |row| {
                    Ok((
                        row.get::<_, String>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<i64>>(4)?,
                        row.get::<_, i64>(5)?,
                    ))
                },
            )
            .optional()?;

        if let Some((id, url, dst, sha, size, priority)) = existing {
            ensure!(
                url == job.url
                    && dst == job.destination
                    && sha == job.sha256
                    && size == job.expected_size
                    && priority == job.priority,
                "idempotency key conflict"
            );

            tx.commit()?;
            return Ok(id);
        }

        let id = Uuid::new_v4().to_string();

        tx.execute(
            "INSERT INTO jobs(
                id,url,destination,sha256,
                expected_size,priority,idempotency_key
             ) VALUES (?1,?2,?3,?4,?5,?6,?7)",
            params![
                id,
                job.url,
                job.destination,
                job.sha256,
                job.expected_size,
                job.priority,
                job.idempotency_key,
            ],
        )?;

        tx.commit()?;
        Ok(id)
    }

    pub fn get(&self, id: &str) -> Result<Option<Job>> {
        let sql = format!("SELECT {COLUMNS} FROM jobs WHERE id=?1");

        Ok(self.conn.query_row(&sql, [id], read_job).optional()?)
    }

    pub fn list(&self) -> Result<Vec<Job>> {
        let sql = format!(
            "SELECT {COLUMNS} FROM jobs
             ORDER BY priority DESC, created_at, rowid"
        );

        let mut stmt = self.conn.prepare(&sql)?;

        let jobs = stmt
            .query_map([], read_job)?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        Ok(jobs)
    }

    pub fn claim(&mut self, worker: &str) -> Result<Option<Job>> {
        ensure!(!worker.is_empty(), "empty worker ID");

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let id: Option<String> = tx
            .query_row(
                "SELECT id FROM jobs
             WHERE state='QUEUED' OR (state='RETRY_WAIT' AND updated_at<=unixepoch())
             ORDER BY priority DESC, created_at, rowid
             LIMIT 1",
                [],
                |row| row.get(0),
            )
            .optional()?;

        let Some(id) = id else {
            tx.commit()?;
            return Ok(None);
        };

        let changed = tx.execute(
            "UPDATE jobs
             SET state='RUNNING',
                 worker=?1,
                 attempts=attempts+1,
                 error=NULL,
                 updated_at=unixepoch()
             WHERE id=?2 AND (state='QUEUED' OR (state='RETRY_WAIT' AND updated_at<=unixepoch()))",
            params![worker, id],
        )?;

        ensure!(changed == 1, "claim conflict");

        let sql = format!("SELECT {COLUMNS} FROM jobs WHERE id=?1");

        let job = tx.query_row(&sql, [&id], read_job)?;

        tx.commit()?;

        Ok(Some(job))
    }

    pub fn progress(&self, id: &str, worker: &str, downloaded: i64) -> Result<()> {
        ensure!(downloaded >= 0, "invalid progress");

        let changed = self.conn.execute(
            "UPDATE jobs
             SET downloaded=?1,
                 updated_at=unixepoch()
             WHERE id=?2
               AND worker=?3
               AND state='RUNNING'

               AND NOT EXISTS (
                   SELECT 1 FROM worker_leases
                   WHERE job_id=jobs.id
               )
               AND downloaded<=?1
               AND (
                   expected_size IS NULL
                   OR expected_size>=?1
               )",
            params![downloaded, id, worker],
        )?;

        ensure!(changed == 1, "progress rejected");

        Ok(())
    }

    pub fn transition(&self, id: &str, worker: &str, from: &str, to: &str) -> Result<()> {
        ensure!(
            matches!(
                (from, to),
                ("RUNNING", "VERIFYING")
                    | ("RUNNING", "FAILED")
                    | ("VERIFYING", "COMPLETED")
                    | ("VERIFYING", "FAILED")
            ),
            "invalid state transition"
        );

        let changed = self.conn.execute(
            "UPDATE jobs
             SET state=?1,
                 worker=CASE
                     WHEN ?1='VERIFYING' THEN worker
                     ELSE NULL
                 END,
                 updated_at=unixepoch()
             WHERE id=?2
               AND worker=?3
               AND state=?4
               AND NOT EXISTS (
                   SELECT 1 FROM worker_leases
                   WHERE job_id=jobs.id
               )",
            params![to, id, worker, from],
        )?;

        ensure!(changed == 1, "transition conflict");

        Ok(())
    }

    pub fn cancel_queued(&self, id: &str) -> Result<()> {
        let changed = self.conn.execute(
            "UPDATE jobs
             SET state='CANCELLED',
                 updated_at=unixepoch()
             WHERE id=?1 AND state='QUEUED'",
            [id],
        )?;

        ensure!(changed == 1, "job cannot be cancelled");

        Ok(())
    }
}

impl Queue {
    pub fn claim_leased(&mut self, ttl: i64) -> Result<Option<Job>> {
        ensure!((10..=3600).contains(&ttl), "invalid lease TTL");

        let owner = Uuid::new_v4().to_string();

        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let id: Option<String> = tx
            .query_row(
                "SELECT id FROM jobs
             WHERE state='QUEUED' OR (state='RETRY_WAIT' AND updated_at<=unixepoch())
             ORDER BY priority DESC, created_at, rowid
             LIMIT 1",
                [],
                |r| r.get(0),
            )
            .optional()?;

        let Some(id) = id else {
            tx.commit()?;
            return Ok(None);
        };

        let changed = tx.execute(
            "UPDATE jobs
             SET state='RUNNING',
                 worker=?1,
                 attempts=attempts+1,
                 error=NULL,
                 updated_at=unixepoch()
             WHERE id=?2 AND (state='QUEUED' OR (state='RETRY_WAIT' AND updated_at<=unixepoch()))",
            params![owner, id],
        )?;

        ensure!(changed == 1, "claim conflict");

        tx.execute(
            "INSERT INTO worker_leases(
                job_id,owner,expires_at
             ) VALUES (?1,?2,unixepoch()+?3)",
            params![id, owner, ttl],
        )?;

        let sql = format!("SELECT {COLUMNS} FROM jobs WHERE id=?1");

        let job = tx.query_row(&sql, [&id], read_job)?;

        tx.commit()?;

        Ok(Some(job))
    }

    pub fn renew_lease(&self, id: &str, owner: &str, ttl: i64) -> Result<()> {
        ensure!((10..=3600).contains(&ttl), "invalid lease TTL");

        let changed = self.conn.execute(
            "UPDATE worker_leases
             SET expires_at=unixepoch()+?1
             WHERE job_id=?2
               AND owner=?3
               AND expires_at>unixepoch()
               AND EXISTS (
                   SELECT 1 FROM jobs
                   WHERE id=?2 AND worker=?3
                   AND state IN ('RUNNING','VERIFYING')
               )",
            params![ttl, id, owner],
        )?;

        ensure!(changed == 1, "lease renewal rejected");

        Ok(())
    }

    pub fn lease_valid(&self, id: &str, owner: &str) -> Result<bool> {
        let valid: bool = self.conn.query_row(
            "SELECT EXISTS(
                SELECT 1
                FROM worker_leases l
                JOIN jobs j ON j.id=l.job_id
                WHERE l.job_id=?1
                  AND l.owner=?2
                  AND j.worker=?2
                  AND l.expires_at>unixepoch()
                  AND j.state IN ('RUNNING','VERIFYING')
             )",
            params![id, owner],
            |r| r.get(0),
        )?;

        Ok(valid)
    }

    pub fn recover_expired(&mut self) -> Result<usize> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let changed = tx.execute(
            "UPDATE jobs
             SET state='RECOVERING',
                 worker=NULL,
                 error='Worker lease expired',
                 updated_at=unixepoch()
             WHERE state IN ('RUNNING','VERIFYING')
               AND EXISTS (
                   SELECT 1 FROM worker_leases l
                   WHERE l.job_id=jobs.id
                     AND l.owner=jobs.worker
                     AND l.expires_at<=unixepoch()
               )",
            [],
        )?;

        tx.execute(
            "DELETE FROM worker_leases
             WHERE job_id IN (
                 SELECT id FROM jobs
                 WHERE state='RECOVERING'
             )",
            [],
        )?;

        tx.commit()?;

        Ok(changed)
    }

    pub fn finish_leased(&mut self, id: &str, owner: &str, success: bool) -> Result<()> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        let state = if success { "COMPLETED" } else { "FAILED" };

        let changed = tx.execute(
            "UPDATE jobs
             SET state=?1,
                 worker=NULL,
                 error=CASE WHEN ?1='FAILED'
                     THEN 'Transport failed'
                     ELSE NULL END,
                 updated_at=unixepoch()
             WHERE id=?2
               AND worker=?3
               AND state IN ('RUNNING','VERIFYING')
               AND NOT EXISTS (SELECT 1 FROM job_control WHERE job_id=?2)
               AND EXISTS (
                   SELECT 1 FROM worker_leases l
                   WHERE l.job_id=?2
                     AND l.owner=?3
                     AND l.expires_at>unixepoch()
               )",
            params![state, id, owner],
        )?;

        ensure!(changed == 1, "lease completion rejected");

        tx.execute(
            "DELETE FROM worker_leases
             WHERE job_id=?1 AND owner=?2",
            params![id, owner],
        )?;

        tx.commit()?;

        Ok(())
    }
}

impl Queue {
    pub fn progress_leased(&self, id: &str, owner: &str, downloaded: i64) -> Result<()> {
        ensure!(downloaded >= 0, "invalid progress");

        let changed = self.conn.execute(
            "UPDATE jobs
             SET downloaded=?1,
                 updated_at=unixepoch()
             WHERE id=?2
               AND worker=?3
               AND state IN ('RUNNING','VERIFYING')
               AND (
                   expected_size IS NULL
                   OR expected_size>=?1
               )
               AND EXISTS (
                   SELECT 1 FROM worker_leases
                   WHERE job_id=?2
                     AND owner=?3
                     AND expires_at>unixepoch()
               )",
            params![downloaded, id, owner],
        )?;

        ensure!(changed == 1, "leased progress rejected");

        Ok(())
    }
}

impl Queue {
    pub(crate) fn requeue_recovered(&self, id: &str, max_attempts: i64) -> Result<bool> {
        ensure!(
            (1..=20).contains(&max_attempts),
            "invalid recovery attempt limit"
        );

        let changed = self.conn.execute(
            "UPDATE jobs
             SET state=CASE
                     WHEN EXISTS (SELECT 1 FROM job_control WHERE job_id=jobs.id AND action='cancel') THEN 'CANCELLED'
                     WHEN EXISTS (SELECT 1 FROM job_control WHERE job_id=jobs.id AND action='pause') THEN 'PAUSED'
                     WHEN attempts>=?2 THEN 'FAILED'
                     ELSE 'QUEUED'
                 END,
                 worker=NULL,
                 downloaded=0,
                 error=CASE
                     WHEN attempts>=?2
                         THEN 'Recovery attempt limit reached'
                     ELSE NULL
                 END,
                 updated_at=unixepoch()
             WHERE id=?1
               AND state='RECOVERING'
               AND NOT EXISTS (
                   SELECT 1 FROM worker_leases
                   WHERE job_id=jobs.id
               )",
            params![id, max_attempts],
        )?;

        Ok(changed == 1)
    }
}

impl Queue {
    pub(crate) fn complete_recovered(&self, id: &str, size: i64) -> Result<bool> {
        ensure!(size >= 0, "invalid recovered size");
        let changed = self.conn.execute(
            "UPDATE jobs SET state='COMPLETED', worker=NULL,
             downloaded=?2, error=NULL, updated_at=unixepoch()
             WHERE id=?1 AND state='RECOVERING'
             AND (sha256 IS NOT NULL OR EXISTS(SELECT 1 FROM job_digests WHERE job_id=jobs.id))
             AND (expected_size IS NULL OR expected_size=?2)
             AND NOT EXISTS (SELECT 1 FROM worker_leases WHERE job_id=jobs.id)",
            params![id, size],
        )?;
        Ok(changed == 1)
    }
}

impl Queue {
    pub fn control(&self, id: &str, action: &str, priority: Option<i64>) -> Result<bool> {
        if matches!(action, "pause" | "cancel") {
            let n = self.conn.execute("INSERT INTO job_control(job_id,action)
                SELECT id,?2 FROM jobs WHERE id=?1 AND state='RUNNING'
                AND EXISTS (SELECT 1 FROM worker_leases WHERE job_id=jobs.id AND expires_at>unixepoch())
                ON CONFLICT(job_id) DO UPDATE SET action=excluded.action
                WHERE job_control.action='pause' AND excluded.action='cancel'", params![id,action])?;
            if n == 1 {
                return Ok(true);
            }
        }
        let n=match action {
            "pause"=>self.conn.execute("UPDATE jobs SET state='PAUSED',updated_at=unixepoch() WHERE id=?1 AND state IN ('QUEUED','RETRY_WAIT') AND worker IS NULL",[id])?,
            "resume"=>self.conn.execute("UPDATE jobs SET state='QUEUED',updated_at=unixepoch() WHERE id=?1 AND state='PAUSED' AND worker IS NULL",[id])?,
            "cancel"=>self.conn.execute("UPDATE jobs SET state='CANCELLED',updated_at=unixepoch() WHERE id=?1 AND state IN ('QUEUED','PAUSED','RETRY_WAIT') AND worker IS NULL",[id])?,
            "retry"=>self.conn.execute("UPDATE jobs SET state='QUEUED',attempts=0,error=NULL,updated_at=unixepoch() WHERE id=?1 AND state='FAILED' AND worker IS NULL AND NOT EXISTS (SELECT 1 FROM jobs other WHERE other.destination=jobs.destination AND other.state NOT IN ('COMPLETED','FAILED','CANCELLED'))",[id])?,
            "priority"=>{let p=priority.unwrap_or(101);ensure!((-100..=100).contains(&p),"invalid priority");self.conn.execute("UPDATE jobs SET priority=?2,updated_at=CASE WHEN state='RETRY_WAIT' THEN updated_at ELSE unixepoch() END WHERE id=?1 AND state IN ('QUEUED','PAUSED','RETRY_WAIT')",params![id,p])?},
            _=>anyhow::bail!("unsupported action"),
        };
        Ok(n == 1)
    }
}

impl Queue {
    pub(crate) fn open_existing(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.pragma_update(None, "foreign_keys", "ON")?;
        Ok(Self { conn })
    }
    pub(crate) fn requested_control(&self, id: &str) -> Result<Option<String>> {
        Ok(self
            .conn
            .query_row(
                "SELECT action FROM job_control WHERE job_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()?)
    }
    pub(crate) fn begin_publication(&self, id: &str, owner: &str) -> Result<()> {
        let n=self.conn.execute("UPDATE jobs SET state='VERIFYING' WHERE id=?1 AND worker=?2 AND state='RUNNING'
          AND NOT EXISTS (SELECT 1 FROM job_control WHERE job_id=?1)
          AND EXISTS (SELECT 1 FROM worker_leases WHERE job_id=?1 AND owner=?2 AND expires_at>unixepoch())",params![id,owner])?;
        ensure!(n == 1, "publication fenced");
        Ok(())
    }
    pub(crate) fn settle_control(&mut self, id: &str, owner: &str) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let n=tx.execute("UPDATE jobs SET state=CASE (SELECT action FROM job_control WHERE job_id=?1) WHEN 'pause' THEN 'PAUSED' ELSE 'CANCELLED' END,worker=NULL,updated_at=unixepoch()
        WHERE id=?1 AND worker=?2 AND state='RUNNING' AND EXISTS (SELECT 1 FROM job_control WHERE job_id=?1)
        AND EXISTS (SELECT 1 FROM worker_leases WHERE job_id=?1 AND owner=?2 AND expires_at>unixepoch())",params![id,owner])?;
        if n == 1 {
            tx.execute("DELETE FROM job_control WHERE job_id=?1", [id])?;
            tx.execute(
                "DELETE FROM worker_leases WHERE job_id=?1 AND owner=?2",
                params![id, owner],
            )?;
        }
        tx.commit()?;
        Ok(n == 1)
    }
}

impl Queue {
    pub(crate) fn schedule_retry(
        &mut self,
        id: &str,
        owner: &str,
        max_attempts: i64,
    ) -> Result<bool> {
        let tx = self
            .conn
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let n=tx.execute("UPDATE jobs SET state='RETRY_WAIT',worker=NULL,error='Transient transport failure',updated_at=unixepoch()+min(300,5*(1 << min(attempts-1,6)))
          WHERE id=?1 AND worker=?2 AND state='RUNNING' AND attempts<?3
          AND NOT EXISTS (SELECT 1 FROM job_control WHERE job_id=?1)
          AND EXISTS (SELECT 1 FROM worker_leases WHERE job_id=?1 AND owner=?2 AND expires_at>unixepoch())",params![id,owner,max_attempts])?;
        if n == 1 {
            tx.execute(
                "DELETE FROM worker_leases WHERE job_id=?1 AND owner=?2",
                params![id, owner],
            )?;
        }
        tx.commit()?;
        Ok(n == 1)
    }
}

impl Queue {
    pub fn computed_digest(&self, id: &str) -> Result<Option<String>> {
        use rusqlite::OptionalExtension;
        Ok(self
            .conn
            .query_row(
                "SELECT sha256 FROM job_digests WHERE job_id=?1",
                [id],
                |r| r.get(0),
            )
            .optional()?)
    }
    pub fn record_digest(&self, id: &str, owner: &str, digest: &str) -> Result<()> {
        ensure!(
            digest.len() == 64 && digest.bytes().all(|b| b.is_ascii_hexdigit()),
            "invalid digest"
        );
        let n=self.conn.execute("INSERT INTO job_digests(job_id,sha256) SELECT id,?3 FROM jobs WHERE id=?1 AND worker=?2 AND state='VERIFYING' AND EXISTS(SELECT 1 FROM worker_leases WHERE job_id=?1 AND owner=?2 AND expires_at>unixepoch()) ON CONFLICT(job_id) DO UPDATE SET sha256=excluded.sha256",params![id,owner,digest])?;
        ensure!(n == 1, "digest lease rejected");
        Ok(())
    }
}
