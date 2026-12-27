use crate::{
    daemon::{DaemonConfig, DaemonGuard},
    recovery::{RecoveryReport, recover},
    worker::{Outcome, Worker},
};
use anyhow::{Context, Result};
use std::{path::PathBuf, time::Duration};
use tokio::{
    sync::watch,
    task::{JoinHandle, JoinSet},
    time::{MissedTickBehavior, interval, timeout},
};

#[derive(Debug, Default, PartialEq, Eq)]
pub struct SchedulerReport {
    pub completed: u64,
    pub failed: u64,
    pub idle: u64,
    pub worker_errors: u64,
    pub recovery_errors: u64,
    pub aborted: usize,
    pub interrupted: usize,
}
fn record(result: Result<Result<Outcome>, tokio::task::JoinError>, report: &mut SchedulerReport) {
    match result {
        Ok(Ok(Outcome::Completed(id))) => {
            report.completed += 1;
            tracing::info!(job_id=%id,"job completed");
        }
        Ok(Ok(Outcome::Failed(id))) => {
            report.failed += 1;
            tracing::warn!(job_id=%id,"job failed");
        }
        Ok(Ok(Outcome::Controlled(id))) => tracing::info!(job_id=%id,"job controlled"),
        Ok(Ok(Outcome::Interrupted(id))) => {
            report.interrupted += 1;
            tracing::info!(job_id=%id,"job interrupted by shutdown; attempt refunded on recovery");
        }
        Ok(Ok(Outcome::Idle)) => report.idle += 1,
        _ => {
            report.worker_errors += 1;
            tracing::error!("worker execution error; lease recovery scheduled");
        }
    }
}
fn recovery_task(db: PathBuf, attempts: i64) -> JoinHandle<Result<RecoveryReport>> {
    tokio::task::spawn_blocking(move || recover(&db, attempts))
}
fn record_recovery(
    result: Result<Result<RecoveryReport>, tokio::task::JoinError>,
    report: &mut SchedulerReport,
) {
    match result {
        Ok(Ok(r)) => {
            if r.expired + r.completed + r.requeued + r.failed + r.deferred + r.locked > 0 {
                tracing::info!(
                    expired = r.expired,
                    completed = r.completed,
                    requeued = r.requeued,
                    failed = r.failed,
                    deferred = r.deferred,
                    locked = r.locked,
                    "recovery cycle"
                );
            }
        }
        _ => {
            report.recovery_errors += 1;
            tracing::error!("recovery cycle failed");
        }
    }
}
pub async fn run_scheduler(
    guard: DaemonGuard,
    config: DaemonConfig,
    shutdown: watch::Receiver<bool>,
) -> Result<SchedulerReport> {
    let (_reload_tx, reload_rx) = watch::channel(None);
    run_scheduler_reloadable(guard, config, shutdown, reload_rx).await
}

pub async fn run_scheduler_reloadable(
    guard: DaemonGuard,
    config: DaemonConfig,
    shutdown: watch::Receiver<bool>,
    reload: watch::Receiver<Option<(DaemonConfig, String)>>,
) -> Result<SchedulerReport> {
    let (active, _) = watch::channel(String::new());
    run_scheduler_observed(guard, config, shutdown, reload, active).await
}

pub async fn run_scheduler_observed(
    guard: DaemonGuard,
    mut config: DaemonConfig,
    mut shutdown: watch::Receiver<bool>,
    mut reload: watch::Receiver<Option<(DaemonConfig, String)>>,
    active: watch::Sender<String>,
) -> Result<SchedulerReport> {
    config.validate()?;
    let mut reload_open = true;
    let mut pending: Option<(DaemonConfig, String)> = None;

    let db = guard.database();
    let queue = crate::queue::Queue::open(&db)?;
    let mut report = SchedulerReport::default();
    let mut workers = JoinSet::new();
    let mut governor = crate::resources::Governor::new(config.concurrency);
    let initial = recovery_task(db.clone(), config.max_attempts)
        .await
        .context("startup recovery task failed")??;
    tracing::info!(
        recovered = initial.completed,
        requeued = initial.requeued,
        concurrency = config.concurrency,
        "scheduler ready"
    );
    let mut poll = interval(Duration::from_millis(config.poll_millis));
    poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut recovery_tick = interval(Duration::from_secs(config.recovery_interval_seconds));
    recovery_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    recovery_tick.tick().await;
    let mut recovery: Option<JoinHandle<Result<RecoveryReport>>> = None;
    loop {
        if *shutdown.borrow() {
            break;
        }
        if pending.is_some()
            && workers.is_empty()
            && recovery.is_none()
            && let Some((candidate, revision)) = pending.take()
        {
            config = candidate;
            governor = crate::resources::Governor::new(config.concurrency);
            poll = interval(Duration::from_millis(config.poll_millis));
            poll.set_missed_tick_behavior(MissedTickBehavior::Delay);
            recovery_tick = interval(Duration::from_secs(config.recovery_interval_seconds));
            recovery_tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
            recovery_tick.tick().await;
            active.send_replace(revision.clone());
            tracing::info!(revision=%revision,concurrency=config.concurrency,"config reload applied");
        }
        tokio::select! {
            biased;
            changed=shutdown.changed()=> {
                if changed.is_err() || *shutdown.borrow() { break; }
            }
            changed=reload.changed(), if reload_open => {
                if changed.is_err() {
                    reload_open=false;
                } else {
                    let update=reload.borrow_and_update().clone();
                    if let Some((candidate,revision))=update {
                        if candidate.validate().is_err() {
                            tracing::warn!("config reload rejected by scheduler");
                            continue;
                        }
                        tracing::info!(revision=%revision,active=workers.len(),"config reload queued");
                        pending=Some((candidate,revision));
                    }
                }
            }
            result=workers.join_next(), if !workers.is_empty()=> {
                if let Some(result)=result { record(result,&mut report); }
            }
            _=recovery_tick.tick()=> {
                if recovery.is_none() && pending.is_none() { recovery=Some(recovery_task(db.clone(),config.max_attempts)); }
            }
            _=poll.tick()=> {
                if recovery.as_ref().is_some_and(|task| task.is_finished()) && let Some(task) = recovery.take() { record_recovery(task.await, &mut report); }
                if recovery.is_none() && pending.is_none() {
                    let ready=queue.ready_count()?;
                    if ready==0 {continue;}
                    let sample=if config.resources.adaptive {crate::resources::sample(db.parent().context("missing state directory")?).ok()}else{None};
                    let limit=governor.update(&config.resources,config.concurrency,sample);
                    let pressure=if config.resources.adaptive && config.resources.memory_guard {crate::resources::memory_pressure().ok()}else{None};
                    let limit=limit.min(governor.memory_limit(&config.resources,config.concurrency,pressure));
                    let spawn=ready.min(limit.saturating_sub(workers.len()));
                    for _ in 0..spawn {
                        let worker=Worker::new(db.clone(),config.lease_seconds,Duration::from_secs(config.transfer_timeout_seconds))?.with_max_attempts(config.max_attempts)?.with_segments(config.segment_parallel)?.with_shutdown(shutdown.clone());
                        workers.spawn(async move { worker.run_once().await });
                    }
                }
            }
        }
    }
    tracing::info!(active = workers.len(), "scheduler draining");
    let drained = timeout(
        Duration::from_secs(config.shutdown_timeout_seconds),
        async {
            while let Some(result) = workers.join_next().await {
                record(result, &mut report);
            }
        },
    )
    .await;
    if drained.is_err() {
        report.aborted = workers.len();
        workers.shutdown().await;
        tracing::warn!(
            aborted = report.aborted,
            "shutdown deadline; remaining leases recover on restart"
        );
    }
    if let Some(task) = recovery.take() {
        record_recovery(task.await, &mut report);
    }
    if report.aborted > 0 || report.interrupted > 0 {
        crate::queue::Queue::open(&db)?.expire_shutdown_leases()?;
        record_recovery(
            recovery_task(db.clone(), config.max_attempts).await,
            &mut report,
        );
    }
    drop(guard);
    Ok(report)
}
