//! Recover durable state and coordinate source capture, publication, and maintenance.

pub(crate) mod blocked;
mod health;
mod pending;
mod prefold;
mod table;

use self::{
    blocked::{BlockedTable, BlockedTables, PUBLICATION_CHANGED, TABLE_REMOVED},
    health::{HealthCheckResult, check_health, observe_health, record_publication_changed},
    pending::{EPOCH_MAX_BYTES, EPOCH_MUTATION_TRIGGER, PendingWork, schedule_transactions},
    prefold::Prefolds,
    table::{
        BuildAdmission, BuildLane, CompactionCandidate, CompletedBuild, CompletedPreparation,
        FinalizationLane, PrefoldLink, StartedBuild, StartedPreparation, TableCompletion,
        TableOutcome, TableWork, WorkOptions, retry_table_work,
    },
};
use crate::{
    bootstrap::{bootstrap, persist_bootstrap, tables},
    config::Config,
    lifecycle::SourceHealthStatus,
    services::{catalog, ledger},
    source::{CaptureProgress, PublicationChanged, capture_loop, connect, validate_publication},
};
use anyhow::{Context, Result, ensure};
use flow_coordinator::{
    BuildScope, PreparationWait, Priority, ReadyCompaction, ReplanRequired, Scheduler,
    SourceLedger, TableMaintenance, TablePublisher,
};
use flow_model::{FileId, OperationId, PgLsn, SourceId, TableId, TableSchema};
use flow_pg_source::Acknowledgement;
use flow_state_store::{ControlStore, OperationKind, StateStore};
use futures::{FutureExt, StreamExt, future::BoxFuture, stream::FuturesUnordered};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque},
    future::Future,
    path::PathBuf,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context as TaskContext, Poll},
    time::{Duration, Instant},
};
use tokio::sync::watch;

pub use crate::bootstrap::initialize;

/// Print the local observation and return whether the service is ready.
pub fn status(config: Config) -> Result<bool> {
    let status = crate::lifecycle::read(&config)?;
    println!("{}", serde_json::to_string_pretty(&status)?);
    Ok(status.ready())
}

#[cfg(test)]
pub async fn run(config: Config, compaction: bool) -> Result<()> {
    let (_reload, reloads) = watch::channel(config.tables.clone());
    run_with_reloads(config, compaction, reloads).await
}

/// [`run`], also applying each table list `reloads` publishes: added tables
/// are copied beside capture and removed ones retired, without a restart.
pub async fn run_with_reloads(
    config: Config,
    compaction: bool,
    reloads: watch::Receiver<Vec<crate::config::Table>>,
) -> Result<()> {
    let state_dir = config.state_dir.clone();
    let witness = crate::generation::ShutdownWitness::default();
    let result = run_service(config, compaction, reloads, &witness).await;
    witness.finish(&state_dir, &result);
    result
}

async fn run_service(
    config: Config,
    compaction: bool,
    reloads: watch::Receiver<Vec<crate::config::Table>>,
    witness: &crate::generation::ShutdownWitness,
) -> Result<()> {
    let mut observation = crate::observation::Observation::install()?;
    let control = crate::services::open_control(&config).await?;
    let opened = crate::generation::open(&config, control.clone());
    if let Ok(store) = &opened {
        witness.observe(store);
    }
    let lifecycle = crate::lifecycle::Lifecycle::start(&config)?;
    observation.record_source_health(lifecycle.source_health());
    crate::lifecycle::refuse_if_resync_required(&config)?;
    let mut boot = bootstrap(&control, &config)?;
    let mut config = config;
    // The bootstrap's tables first, in its order; added tables follow and are
    // registered and copied below, beside capture. Removed tables retire below.
    let (recorded, removed) = crate::bootstrap::order_tables(&mut config, &mut boot)?;
    crate::bootstrap::validate_identity(&config, &boot)?;
    for (index, configured) in config.tables.iter().enumerate().take(recorded) {
        ensure!(
            configured.schema(boot.schemas[index].table_id.0) == boot.schemas[index]
                && (
                    configured.target_namespace.clone(),
                    configured.target_table.clone()
                ) == boot.targets[index],
            crate::exit::config(
                "configured schema or target changed; apply a coordinated schema migration before restarting"
            )
        );
    }
    let catalog = crate::retry::startup("catalog", || catalog(&config)).await?;
    // An intact completed bootstrap has durable target identity. Load each
    // target in its worker so a remote table outage cannot block startup.
    // Bootstrap, legacy identity adoption and index rebuild still need all tables.
    let isolated_start =
        opened.is_ok() && boot.copied && boot.layout > 0 && !boot.target_uuids.is_empty();
    let mut tables = if isolated_start {
        BTreeMap::new()
    } else {
        crate::retry::startup("target tables", || tables(catalog.as_ref(), &boot)).await?
    };
    if boot.target_uuids.is_empty() {
        // Upgrade only an intact legacy index with retained source history.
        // A missing index cannot establish the identity of a replaced target.
        let store = opened.as_ref().map_err(|error| {
            crate::exit::resync(format!(
                "legacy target identity cannot be established after index loss: {error}"
            ))
        })?;
        for schema in &boot.schemas {
            let table = &tables[&schema.table_id];
            let indexed = store.table_state(&schema.table_id)?;
            ensure!(
                indexed
                    .snapshot_id
                    .is_some_and(|id| table.metadata().snapshot_by_id(id).is_some())
                    && table.metadata().snapshots().any(|snapshot| snapshot
                        .summary()
                        .additional_properties
                        .get("streaming.source-id")
                        == Some(&boot.source_id)),
                crate::exit::resync(
                    "legacy target identity has no retained source proof; explicit migration is required"
                )
            );
            boot.target_uuids.push(table.metadata().uuid());
        }
        persist_bootstrap(store, &boot)?;
    }
    ensure!(
        boot.target_uuids.len() == boot.schemas.len(),
        "invalid persisted target identities"
    );
    for (schema, uuid) in boot.schemas.iter().zip(&boot.target_uuids) {
        ensure!(
            tables
                .get(&schema.table_id)
                .is_none_or(|table| table.metadata().uuid() == *uuid),
            crate::exit::resync(
                "target table was replaced; refusing to reuse its source watermark"
            )
        );
    }
    let store = match opened {
        Ok(store) => store,
        Err(error)
            if error
                .downcast_ref::<flow_state_store::Error>()
                .is_some_and(flow_state_store::Error::requires_index_rebuild) =>
        {
            tracing::warn!(%error, "rebuilding the row index from durable control and Iceberg");
            // A table removed while stopped is recorded until it retires
            // below, and may hold an unfinished operation: index it too.
            let mut schemas = boot.schemas.clone();
            for table in &removed {
                let (namespace, name) = &table.target;
                let id = crate::services::target(namespace, name)?;
                let target = crate::retry::startup("target tables", || async {
                    Ok(catalog.load_table(&id).await?)
                })
                .await?;
                ensure!(
                    target.metadata().uuid() == table.uuid,
                    crate::exit::resync("removed table's target was replaced")
                );
                tables.insert(table.schema.table_id, target);
                schemas.push(table.schema.clone());
            }
            let mut attempt = 0u32;
            loop {
                match crate::generation::rebuild(
                    &config,
                    control.clone(),
                    catalog.clone(),
                    &schemas,
                    &tables,
                    &boot.retired,
                )
                .await
                {
                    Ok(store) => break store,
                    Err(error)
                        if crate::retry::transient(&error)
                            || error.downcast_ref::<ReplanRequired>().is_some() =>
                    {
                        tracing::warn!(%error, attempt, "index recovery interrupted; retrying with durable authority");
                        tokio::time::sleep(crate::retry::delay(attempt)).await;
                        attempt = attempt.saturating_add(1);
                    }
                    Err(error) => return Err(error),
                }
            }
        }
        Err(error) => return Err(error),
    };
    witness.observe(&store);
    // Recovery may have loaded every table's snapshot history. Workers reload
    // targets on admission, so do not retain this inventory for the daemon's lifetime.
    drop(tables);
    if !boot.copied || boot.layout == 0 {
        let resumed =
            crate::bootstrap::resume(&config, store.clone(), catalog.clone(), &mut boot).await;
        crate::lifecycle::record_publication_changed(&config, resumed)?;
    }
    // Added tables are checked before any removed one retires, so a change
    // that cannot apply leaves the recorded tables as they were.
    let additions = if boot.schemas.len() < config.tables.len() {
        let removing: Vec<_> = removed.iter().map(|table| table.schema.table_id).collect();
        Some(
            crate::bootstrap::validate_additions(
                &config,
                catalog.as_ref(),
                &boot,
                boot.schemas.len(),
                &removing,
            )
            .await?,
        )
    } else {
        None
    };
    retire_removed(&config, &store, catalog.clone(), &mut boot, removed).await?;
    if let Some(additions) = additions {
        crate::bootstrap::record_additions(&config, &store, catalog.as_ref(), &mut boot, additions)
            .await?;
    }
    // Added tables publish nothing until their base is copied beside capture.
    let copying = crate::bootstrap::pending_copies(&store, &boot)?;
    // Recovery may truncate only a torn tail above what the ledger recorded.
    let mut ledger = ledger(&store, &config)?;
    let (journal, recovery) = crate::source::open_source_journal(&config, &ledger)?;
    ensure!(
        journal.durable_lsn() >= ledger.watermarks().journal_durable_lsn,
        crate::exit::resync(
            "journal lost previously durable transactions; source recovery is required before acknowledgement"
        )
    );
    if recovery.truncated_bytes > 0 {
        tracing::warn!(
            bytes = recovery.truncated_bytes,
            "journal tail truncated during recovery"
        );
    }
    observation.table_sources(&config, &boot.schemas);
    // Each attempt reconnects; blocking a violating table is idempotent.
    crate::retry::startup("source validation", || {
        let (config, store, schemas) = (&config, &store, &boot.schemas);
        async move {
            let sql = connect(config, false).await?;
            let mut registry = crate::schema::SchemaRegistry::new(
                store.clone(),
                SourceId(config.source.id.clone()),
                schemas,
            )?;
            let validated = validate_publication(&sql, config, schemas, false).await;
            // Table-scoped violations block only those tables; the rest start.
            // Latch them before schema refresh, which would report a schema cause.
            for violation in crate::lifecycle::record_publication_changed(config, validated)? {
                registry.block_publication(violation.table, &violation.reason)?;
            }
            registry.initialize(&sql, &config.tables).await?;
            Ok(())
        }
    })
    .await?;
    // Tables that sketch distinct values: their compaction output and
    // initial copy are sketched, and maintenance publishes the statistics.
    let mut sketches = std::collections::HashMap::new();
    for (table, schema) in config.tables.iter().zip(&boot.schemas) {
        if let Some(selection) = table.sketch_selection(&config.statistics, schema)? {
            sketches.insert(schema.table_id, Arc::new(selection));
        }
    }
    let publisher = Arc::new(
        TablePublisher::new(
            store.clone(),
            catalog.clone(),
            crate::services::writer_config(&config),
            config.limits.batch_rows,
            config.limits.batch_bytes,
        )?
        .with_read_limits(config.parquet_read.clone())?
        .with_sketches(sketches.clone()),
    );
    let maintenance = Arc::new(
        TableMaintenance::new(
            store.clone(),
            catalog.clone(),
            config.compaction.clone(),
            crate::services::compacted_writer_config(&config),
        )?
        .with_read_limits(config.parquet_read.clone())?
        .with_manifest_cache(publisher.manifest_cache().clone())
        .with_partition_conversion(
            config
                .tables
                .iter()
                .zip(&boot.schemas)
                .filter(|(table, _)| {
                    table.partition_convert == crate::config::PartitionConvert::Background
                })
                .map(|(_, schema)| schema.table_id),
        )
        .with_statistics(config.statistics.policy(), sketches),
    );
    for operation in store.pending_operations()? {
        ensure!(
            boot.schemas
                .iter()
                .any(|schema| schema.table_id == operation.operation.table_id),
            "pending operation has no configured table"
        );
        ensure!(
            matches!(
                operation.operation.kind,
                OperationKind::Ingest
                    | OperationKind::Rewrite
                    | OperationKind::Reconcile
                    | OperationKind::ManifestRewrite
            ),
            "index reconciliation must complete before source capture"
        );
    }
    let retired = reconcile_source_progress(&store, &mut ledger)?;
    if retired > 0 {
        tracing::info!(
            retired,
            "retired applied operations after source-ledger recovery"
        );
    }
    let abandoned = flow_coordinator::discard_abandoned_builds(&store)?;
    if abandoned > 0 {
        tracing::info!(
            abandoned,
            "discarded compaction builds from the previous process"
        );
    }
    // The control database excludes another daemon, recovery is complete and
    // no worker has started. These stores contain temporary mappings only.
    remove_abandoned_scratch(&config)?;
    let reader = journal.reader();
    let (events, mut receive) = watch::channel(CaptureProgress {
        durable_lsn: journal.durable_lsn(),
        error: None,
        publication_changed: false,
        tables_revision: 0,
    });
    let (ack_send, ack_receive) = watch::channel(feedback(&ledger));
    let (capture_tables, capture_receive) = watch::channel(crate::source::CaptureTables {
        revision: 0,
        config: config.clone(),
        schemas: boot.schemas.clone(),
    });
    let capture_store = store.clone();
    let capture = tokio::task::spawn_blocking(move || {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?
            .block_on(capture_loop(
                capture_receive,
                capture_store,
                journal,
                events,
                ack_receive,
            ))
    });
    // Workers and health checks share the immutable admission configuration.
    // Evolving source schemas are read from the durable schema registry.
    let config = Arc::new(config);
    let mut copies = TableCopies::start(store.clone(), catalog.clone());
    copies.exclude(copying.iter().copied());
    copies.copy(&config, &boot, &copying)?;
    let publishing = PublishRuntime {
        copies,
        capture_tables,
        reloads,
        work: TableWork {
            config: config.clone(),
            store: store.clone(),
            control,
            reader,
            catalog,
            targets: Arc::new(table_targets(&boot)?),
            publisher,
            maintenance,
            garbage_checked: Arc::default(),
            metadata_backoff: Arc::default(),
            compaction,
            configured: Arc::new(
                boot.schemas
                    .iter()
                    .enumerate()
                    .map(|(index, schema)| (schema.table_id, index))
                    .collect(),
            ),
            sort_checked: Arc::default(),
        },
        profiles: boot
            .schemas
            .iter()
            .zip(&config.tables)
            .map(|(schema, table)| (schema.table_id, table.priority))
            .collect(),
        schemas: boot
            .schemas
            .iter()
            .map(|schema| (schema.table_id, schema.clone()))
            .collect(),
        boot,
    };
    let result = publishing
        .run(&mut ledger, &mut receive, &ack_send, &mut observation)
        .await;
    // The stopped state and exit reason must follow the last observation.
    let flushed = observation.flush_status();
    let result = match (result, flushed) {
        (Ok(()), flushed) => flushed,
        (Err(error), Err(flush)) => {
            tracing::warn!(error = %flush, "could not write the final status observation");
            Err(error)
        }
        (result, Ok(())) => result,
    };
    drop(receive);
    drop(ack_send);
    // Closing both channels interrupts a healthy capture actor. Socket operations
    // may finish later, so do not wait indefinitely during shutdown.
    match tokio::time::timeout(Duration::from_secs(10), capture).await {
        Ok(joined) => {
            joined??;
        }
        Err(_) => {
            witness.capture_detached();
            tracing::warn!("capture shutdown timed out; journal remains replayable");
        }
    }
    result
}

/// Retire tables removed from the configuration while the daemon was
/// stopped: finish any unfinished operation on their targets, settle their
/// journaled changes and forget their copy and block records. Each target
/// stays in the catalog as it was. The bootstrap records a table as retired
/// only after that, so an interrupted retirement repeats on the next start.
/// Tables retired earlier settle again: a crash may have stopped their
/// settlement after journal registration.
async fn retire_removed(
    config: &Config,
    store: &StateStore,
    catalog: Arc<dyn iceberg::Catalog>,
    boot: &mut crate::bootstrap::Bootstrap,
    removed: Vec<crate::bootstrap::RemovedTable>,
) -> Result<()> {
    let mut ledger = ledger(store, config)?;
    let mut blocked = BlockedTables::load(store, &SourceId(config.source.id.clone()))?;
    for table in &boot.retired {
        crate::bootstrap::settle_table(&mut ledger, store, *table)?;
        crate::bootstrap::forget_copy(config, store, *table)?;
        blocked.forget(*table)?;
    }
    let mut retired = Vec::with_capacity(removed.len());
    for removed in removed {
        let id = removed.schema.table_id;
        if store.table_state(&id)?.pending_operation.is_some() {
            let (namespace, name) = &removed.target;
            let table = catalog
                .load_table(&crate::services::target(namespace, name)?)
                .await?;
            ensure!(
                table.metadata().uuid() == removed.uuid,
                crate::exit::resync("removed table's target was replaced")
            );
            let publisher = TablePublisher::new(
                store.clone(),
                catalog.clone(),
                crate::services::writer_config(config),
                config.limits.batch_rows,
                config.limits.batch_bytes,
            )?
            .with_read_limits(config.parquet_read.clone())?;
            let maintenance = TableMaintenance::new(
                store.clone(),
                catalog.clone(),
                config.compaction.clone(),
                crate::services::compacted_writer_config(config),
            )?
            .with_read_limits(config.parquet_read.clone())?;
            table::recover_pending(store, &publisher, &maintenance, &table, id).await?;
        }
        crate::bootstrap::settle_table(&mut ledger, store, id)?;
        crate::bootstrap::forget_copy(config, store, id)?;
        blocked.forget(id)?;
        tracing::info!(
            event = "table_removed",
            table_id = id.0,
            target = %format!("{}.{}", removed.target.0.join("."), removed.target.1),
            "table removed; its target keeps the rows it last published"
        );
        retired.push(id);
    }
    if !retired.is_empty() {
        boot.retired.extend(retired);
        persist_bootstrap(store, boot)?;
    }
    Ok(())
}

/// What registering a reload's added tables recorded: `boot` and `config`
/// include each table recorded before any `error`.
struct Registration {
    boot: crate::bootstrap::Bootstrap,
    config: Config,
    error: Option<anyhow::Error>,
    /// Tables the same reload removes, once its added tables are recorded.
    removed: Vec<TableId>,
}

/// Each table's target and its durable identity, by table.
fn table_targets(
    boot: &crate::bootstrap::Bootstrap,
) -> Result<BTreeMap<TableId, (iceberg::TableIdent, uuid::Uuid)>> {
    boot.schemas
        .iter()
        .zip(&boot.targets)
        .zip(&boot.target_uuids)
        .map(|((schema, (namespace, name)), uuid)| {
            Ok((
                schema.table_id,
                (crate::services::target(namespace, name)?, *uuid),
            ))
        })
        .collect()
}

/// Reconnect capture with every configured table except removed ones.
fn send_capture_tables(
    capture: &watch::Sender<crate::source::CaptureTables>,
    revision: u64,
    config: &Config,
    boot: &crate::bootstrap::Bootstrap,
    removing: &BTreeMap<TableId, u64>,
) {
    let mut config = config.clone();
    let mut schemas = Vec::with_capacity(boot.schemas.len());
    let mut tables = std::mem::take(&mut config.tables).into_iter();
    for schema in &boot.schemas {
        let table = tables
            .next()
            .expect("configured tables pair with the bootstrap");
        if !removing.contains_key(&schema.table_id) {
            config.tables.push(table);
            schemas.push(schema.clone());
        }
    }
    capture.send_replace(crate::source::CaptureTables {
        revision,
        config,
        schemas,
    });
}

/// Retired tables never publish: their share of newly registered
/// transactions, journaled before capture stopped, completes at once.
fn settle_retired(
    ledger: &mut SourceLedger,
    store: &StateStore,
    retired: &[TableId],
    transactions: &[flow_model::SourceTransaction],
) -> Result<()> {
    for table in retired {
        let ends: Vec<_> = transactions
            .iter()
            .filter(|transaction| transaction.affected_tables.contains(table))
            .map(|transaction| transaction.end_lsn)
            .collect();
        if !ends.is_empty() {
            let snapshot = store.table_state(table)?.snapshot_id.unwrap_or(0);
            ledger.table_materialized_batch(&ends, *table, snapshot)?;
        }
    }
    Ok(())
}

/// A table whose block requires a resync never publishes again, so its
/// transactions complete without publication. Call only while no run owns the
/// table: its outcome may still complete its transactions at a new snapshot,
/// which must not race an earlier completion. Builds and preparations never
/// complete transactions.
/// - An unfinished operation first needs a recovery-only attempt; its
///   transactions complete through the ordinary applied-operation path.
/// - Otherwise one bounded page of transactions the table journaled before the
///   latch completes at its unchanged snapshot, so they stop holding the
///   acknowledgement frontier. Returns whether a page was completed.
fn settle_resync_table(
    ledger: &mut SourceLedger,
    store: &StateStore,
    blocked: &mut BlockedTables,
    table: TableId,
) -> Result<bool> {
    let state = store.table_state(&table)?;
    if state.pending_operation.is_some() {
        blocked.schedule_recovery(table);
        return Ok(false);
    }
    let ends = ledger
        .pending_table_transactions_after(table, PgLsn(0))
        .take(ledger.batch_capacity())
        .map(|transaction| transaction.map(|transaction| transaction.end_lsn))
        .collect::<Result<Vec<_>>>()?;
    if ends.is_empty() {
        return Ok(false);
    }
    ledger.table_materialized_batch(&ends, table, state.snapshot_id.unwrap_or(0))?;
    Ok(true)
}

/// A finished candidate taken from a table that will never publish again.
enum Released<B, P> {
    Build(B),
    Preparation(P),
}

/// A table that will never publish again cannot activate compaction, and its
/// finished candidates would hold build slots forever. Take them for
/// retirement and release each lane's build state. A build or preparation
/// still running completes into these maps and is released on a later tick.
#[allow(clippy::too_many_arguments)]
fn release_blocked_candidates<B, P>(
    table: TableId,
    ready_builds: &mut BTreeMap<(TableId, BuildLane), B>,
    ready_preparations: &mut BTreeMap<TableId, P>,
    preparing: &mut HashMap<TableId, BuildLane>,
    build_active: &mut HashSet<TableId>,
    side_active: &mut HashSet<TableId>,
    activation_pending: &mut HashSet<TableId>,
    waiting_for_build: &mut HashSet<TableId>,
    retiring_builds: &mut HashSet<(TableId, BuildLane)>,
) -> Vec<(BuildLane, Released<B, P>)> {
    let mut released = Vec::new();
    for lane in [BuildLane::Main, BuildLane::Side] {
        if let Some(build) = ready_builds.remove(&(table, lane)) {
            released.push((lane, Released::Build(build)));
        }
    }
    if let Some(preparation) = ready_preparations.remove(&table) {
        let lane = preparing.remove(&table).unwrap_or_default();
        released.push((lane, Released::Preparation(preparation)));
    }
    for (lane, _) in &released {
        match lane {
            BuildLane::Main => build_active.remove(&table),
            BuildLane::Side => side_active.remove(&table),
        };
        activation_pending.remove(&table);
        waiting_for_build.remove(&table);
        retiring_builds.insert((table, *lane));
    }
    released
}

/// Whether any lane of `table` has a worker retiring after a deadline.
fn retiring(retiring_builds: &HashSet<(TableId, BuildLane)>, table: TableId) -> bool {
    [BuildLane::Main, BuildLane::Side]
        .into_iter()
        .any(|lane| retiring_builds.contains(&(table, lane)))
}

/// Whether a side build may start beside `table`'s running main build once
/// its maintenance is due. Hard pressure waiting for that build makes it due
/// at once and admits it without optional capacity; a declined probe makes
/// it due again a second later.
#[allow(clippy::too_many_arguments)]
fn side_build_ready(
    table: TableId,
    now: Instant,
    optional_allowed: bool,
    lanes_free: bool,
    main_inputs: &HashMap<TableId, Arc<BTreeSet<FileId>>>,
    side_active: &HashSet<TableId>,
    waiting_for_build: &HashSet<TableId>,
    maintenance_due: &BTreeMap<TableId, Instant>,
) -> bool {
    lanes_free
        && main_inputs.contains_key(&table)
        && !side_active.contains(&table)
        && (optional_allowed || waiting_for_build.contains(&table))
        && maintenance_due.get(&table).is_some_and(|due| *due <= now)
}

/// One periodic visit runs at a time: the most overdue eligible table.
fn next_periodic_visit(
    due: &BTreeMap<TableId, Instant>,
    active: bool,
    now: Instant,
    eligible: impl Fn(&TableId) -> bool,
) -> Option<TableId> {
    if active {
        return None;
    }
    due.iter()
        .filter(|(id, due)| **due <= now && eligible(id))
        .min_by_key(|(_, due)| **due)
        .map(|(id, _)| *id)
}

/// Every outcome of an admitted periodic visit releases the single periodic
/// slot. A visit that only recovered an unfinished operation did not maintain
/// the table, so the table stays due.
fn finish_periodic_visit(
    table: TableId,
    outcome: &TableOutcome,
    active: &mut bool,
    due: &mut BTreeMap<TableId, Instant>,
    now: Instant,
) {
    *active = false;
    match outcome {
        TableOutcome::PeriodicComplete {
            next_due: Some(next),
        } => {
            due.insert(table, *next);
        }
        TableOutcome::PeriodicComplete { next_due: None } | TableOutcome::Blocked { .. } => {
            due.remove(&table);
        }
        TableOutcome::Recovered => {
            due.entry(table).or_insert(now + OPTIONAL_MAINTENANCE_DELAY);
        }
        _ => {}
    }
}

fn feedback(ledger: &SourceLedger) -> Acknowledgement {
    Acknowledgement {
        received: ledger.watermarks().received_lsn,
        durable: ledger.acknowledgement(),
        materialized: ledger.watermarks().materialized_lsn,
    }
}

fn reconcile_source_progress(store: &StateStore, ledger: &mut SourceLedger) -> Result<usize> {
    // An Applied ingest operation is the durable proof used to recover the
    // crash between index application and ledger completion. Never remove it
    // until reconciliation has persisted that source progress.
    ledger.reconcile_table_progress()?;
    let mut retired = 0usize;
    loop {
        let operations = store.applied_operations(store.batch_rows())?;
        if operations.is_empty() {
            return Ok(retired);
        }
        let ids = operations
            .into_iter()
            .map(|record| record.operation.id)
            .collect::<Vec<_>>();
        store.forget_applied_batch(&ids)?;
        retired = retired
            .checked_add(ids.len())
            .context("applied-operation retirement count overflow")?;
    }
}

fn remove_abandoned_scratch(config: &Config) -> Result<()> {
    for name in ["compaction", "reconcile"] {
        let directory = config.state_dir.join(name);
        let entries = match std::fs::read_dir(&directory) {
            Ok(entries) => entries,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
            Err(error) => return Err(error.into()),
        };
        for entry in entries {
            let entry = entry?;
            if entry.file_type()?.is_dir()
                && entry.file_name().to_str().is_some_and(|name| {
                    uuid::Uuid::parse_str(name).is_ok_and(|id| id.to_string() == name)
                })
            {
                std::fs::remove_dir_all(entry.path())?;
            }
        }
    }
    Ok(())
}

/// Applied operations whose source progress the runtime has yet to record.
/// Only table actors apply operations and only completion paths retire them,
/// so the bounded OPERATIONS scan reruns after those instead of every loop.
struct AppliedOperations {
    limit: usize,
    cached: Option<Vec<AppliedOperation>>,
}

#[derive(Clone)]
struct AppliedOperation {
    id: OperationId,
    table_id: TableId,
    last_lsn: PgLsn,
}

impl AppliedOperations {
    fn new(limit: usize) -> Self {
        Self {
            limit,
            cached: None,
        }
    }

    fn get(&mut self, store: &StateStore) -> Result<&[AppliedOperation]> {
        if self.cached.is_none() {
            let operations = store.applied_operations(self.limit)?;
            self.cached = Some(
                operations
                    .into_iter()
                    .map(|record| AppliedOperation {
                        id: record.operation.id,
                        table_id: record.operation.table_id,
                        last_lsn: record.operation.last_lsn,
                    })
                    .collect(),
            );
        }
        Ok(self.cached.as_deref().unwrap_or_default())
    }

    fn invalidate(&mut self) {
        self.cached = None;
    }
}

/// Remove a joined worker's scratch store off the scheduler task. Paths are
/// never reused, and a directory left behind only holds disk until the next
/// start removes abandoned scratch.
fn remove_scratch(path: PathBuf) -> tokio::task::JoinHandle<()> {
    tokio::task::spawn_blocking(move || match std::fs::remove_dir_all(&path) {
        Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
            tracing::warn!(path = %path.display(), %error,
                "could not remove compaction scratch; the next start removes it");
        }
        _ => {}
    })
}

/// Added tables whose base is being copied beside capture, one table at a
/// time. They are excluded from all work, so their journaled changes hold the
/// acknowledgement until the base is published.
struct TableCopies {
    pending: HashSet<TableId>,
    jobs: tokio::sync::mpsc::UnboundedSender<CopyJob>,
    done: tokio::sync::mpsc::UnboundedReceiver<Result<TableId>>,
    _driver: AbortOnDrop,
}

/// One added table's copy, with the configuration that positions it.
struct CopyJob {
    config: Arc<Config>,
    index: usize,
    schema: TableSchema,
    uuid: uuid::Uuid,
}

struct AbortOnDrop(tokio::task::JoinHandle<()>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        self.0.abort();
    }
}

impl TableCopies {
    fn start(store: StateStore, catalog: Arc<dyn iceberg::Catalog>) -> Self {
        let (send, done) = tokio::sync::mpsc::unbounded_channel();
        let (jobs, mut queued) = tokio::sync::mpsc::unbounded_channel::<CopyJob>();
        let driver = AbortOnDrop(tokio::spawn(async move {
            while let Some(CopyJob {
                config,
                index,
                schema,
                uuid,
            }) = queued.recv().await
            {
                let mut attempt = 0u32;
                let result = loop {
                    match crate::bootstrap::copy_addition(
                        &config,
                        &store,
                        catalog.clone(),
                        index,
                        &schema,
                        uuid,
                    )
                    .await
                    {
                        Ok(cut) => {
                            tracing::info!(event = "table_copy_completed", table_id = schema.table_id.0, lsn = %cut, "added table base published");
                            break Ok(schema.table_id);
                        }
                        Err(error) if crate::retry::transient(&error) => {
                            tracing::warn!(event = "table_copy_retry", table_id = schema.table_id.0, attempt, error = %format!("{error:#}"), "added table copy interrupted; retrying");
                            tokio::time::sleep(
                                crate::retry::delay(attempt).min(Duration::from_secs(60)),
                            )
                            .await;
                            attempt = attempt.saturating_add(1);
                        }
                        // A copy that cannot succeed would hold the
                        // acknowledgement, and the source's WAL, forever.
                        Err(error) => {
                            break Err(error.context(format!(
                                "initial copy of added table {}",
                                schema.table_id.0
                            )));
                        }
                    }
                };
                let failed = result.is_err();
                if send.send(result).is_err() || failed {
                    return;
                }
            }
        }));
        Self {
            pending: HashSet::new(),
            jobs,
            done,
            _driver: driver,
        }
    }

    /// Exclude `tables` from all work until their base is published.
    fn exclude(&mut self, tables: impl IntoIterator<Item = TableId>) {
        self.pending.extend(tables);
        metrics::gauge!("flow_tables_copying").set(self.pending.len() as f64);
    }

    /// Queue the copies of excluded `tables`, which `config` and `boot`
    /// pair by position. Capture must already journal their changes.
    fn copy(
        &mut self,
        config: &Arc<Config>,
        boot: &crate::bootstrap::Bootstrap,
        tables: &[TableId],
    ) -> Result<()> {
        for (index, (schema, uuid)) in boot.schemas.iter().zip(&boot.target_uuids).enumerate() {
            if tables.contains(&schema.table_id) {
                ensure!(
                    self.pending.contains(&schema.table_id),
                    "copy of an unexcluded table"
                );
                self.jobs
                    .send(CopyJob {
                        config: config.clone(),
                        index,
                        schema: schema.clone(),
                        uuid: *uuid,
                    })
                    .context("added-table copy driver stopped")?;
            }
        }
        Ok(())
    }

    fn finished(&mut self, table: TableId) {
        self.pending.remove(&table);
        metrics::gauge!("flow_tables_copying").set(self.pending.len() as f64);
    }
}

struct PublishRuntime {
    copies: TableCopies,
    /// Capture's tables; each reload that changes them sends a new revision.
    capture_tables: watch::Sender<crate::source::CaptureTables>,
    reloads: watch::Receiver<Vec<crate::config::Table>>,
    work: TableWork,
    schemas: BTreeMap<TableId, TableSchema>,
    profiles: BTreeMap<TableId, Priority>,
    /// The bootstrap, which pairs with `work.config.tables` by position.
    boot: crate::bootstrap::Bootstrap,
}

/// WAL pressure must reduce warehouse work that cannot advance the source ACK.
/// Existing candidates and mandatory recovery keep their ownership and may finish.
#[derive(Default)]
struct MaintenanceAdmission {
    source_pressure: bool,
}

impl MaintenanceAdmission {
    fn observe(&mut self, health: SourceHealthStatus) {
        match health {
            SourceHealthStatus::Healthy => self.source_pressure = false,
            SourceHealthStatus::Warning
            | SourceHealthStatus::AtRisk
            | SourceHealthStatus::SlotLost
            | SourceHealthStatus::PublicationChanged => {
                self.source_pressure = true;
            }
            // Losing the health connection is not proof that WAL pressure cleared.
            SourceHealthStatus::Unknown | SourceHealthStatus::Unavailable => {}
        }
    }

    fn optional_allowed(
        &self,
        table_workers: usize,
        free_workers: usize,
        cdc_waiting: bool,
    ) -> bool {
        // A shared single actor keeps its bounded CDC/maintenance alternation.
        // Pools can reserve a separate lane before starting speculative work.
        !self.source_pressure && free_workers > usize::from(table_workers > 1 && cdc_waiting)
    }

    fn periodic_allowed(
        &self,
        table_workers: usize,
        free_workers: usize,
        cdc_waiting: bool,
        cdc_running: bool,
    ) -> bool {
        // Periodic work is bounded and yields to a CDC dispatch between visits.
        // An already-running CDC actor keeps its lane; requiring an additional
        // idle lane can starve GC forever when two hot actors finish in turns.
        self.optional_allowed(table_workers, free_workers, cdc_waiting)
            || (!self.source_pressure && free_workers > 0 && cdc_running)
    }
}

impl PublishRuntime {
    async fn run(
        self,
        ledger: &mut SourceLedger,
        receive: &mut watch::Receiver<CaptureProgress>,
        ack: &watch::Sender<Acknowledgement>,
        observation: &mut crate::observation::Observation,
    ) -> Result<()> {
        let Self {
            mut copies,
            capture_tables,
            mut reloads,
            mut work,
            mut schemas,
            mut profiles,
            mut boot,
        } = self;
        // Only tables change while running: reloads replace `work.config`.
        let startup_config = work.config.clone();
        let config = &startup_config;
        let store = &work.store.clone();
        let mut reloads_open = true;
        // A reload's added tables register off the scheduler loop.
        let mut registration: Option<tokio::task::JoinHandle<Registration>> = None;
        // Added tables whose copy waits for capture to journal them, with the
        // capture revision that does.
        let mut awaiting_capture: Vec<(u64, Vec<TableId>)> = Vec::new();
        // Removed tables, with the capture revision that stops journaling them.
        let mut removing = BTreeMap::<TableId, u64>::new();
        let mut capture_revision = 0u64;
        let mut blocked = BlockedTables::load(store, &SourceId(config.source.id.clone()))?
            .with_external_grace(Duration::from_secs(
                config.limits.external_mutation_grace_secs,
            ));
        let mut excluded: HashSet<_> = blocked
            .ids()
            .chain(copies.pending.iter().copied())
            .collect();
        observation.set_copying(copies.pending.iter().copied());
        let mut recovering: HashSet<TableId>;
        let mut retrying = HashSet::new();
        let mut pending = PendingWork::with_epoch_limit(config.limits.epoch_max_transactions);
        let mut scheduler = Scheduler::new(
            EPOCH_MUTATION_TRIGGER,
            EPOCH_MAX_BYTES,
            config.limits.commits_per_second,
            Instant::now(),
        )?;
        pending.refill(
            ledger,
            &mut scheduler,
            &profiles,
            config.limits.pending_transactions,
            &excluded,
        )?;
        let mut capture_goal = receive.borrow_and_update().durable_lsn;
        let mut busy = HashSet::new();
        let mut prefolds = Prefolds::new(
            SourceId(config.source.id.clone()),
            store.clone(),
            work.reader.clone(),
            work.collapse_limits(),
            config.limits.collapse_prefold,
        );
        let mut running = FuturesUnordered::<BoxFuture<'static, Result<TableCompletion>>>::new();
        // At most two speculative builds share the worker budget with CDC,
        // leaving one actor slot reusable for publication. Reservations span
        // capture, build, preparation, ready candidates and finalization.
        let background_build_limit = config.limits.table_workers.saturating_sub(1).min(2);
        // Main-lane reservations: any background build, from capture through
        // finalization.
        let mut build_active = HashSet::new();
        // Side-lane reservations: an L0 build beside a running main build.
        // Both lanes share `background_build_limit`.
        let mut side_active = HashSet::<TableId>::new();
        // The inputs of each running main build, which a side build excludes.
        let mut main_inputs = HashMap::<TableId, Arc<BTreeSet<FileId>>>::new();
        // The lane whose candidate holds a table's single preparation and
        // activation pipeline, from handoff until activation or retirement.
        let mut preparing = HashMap::<TableId, BuildLane>::new();
        let mut builds = FuturesUnordered::<BoxFuture<'static, BuildCompletion>>::new();
        let mut ready_builds = BTreeMap::<(TableId, BuildLane), CompletedBuild>::new();
        let mut preparations = FuturesUnordered::<BoxFuture<'static, PreparationCompletion>>::new();
        let mut retirements = FuturesUnordered::<BoxFuture<'static, RetirementCompletion>>::new();
        let mut ready_preparations = BTreeMap::<TableId, CompletedPreparation>::new();
        let mut waiting_for_build = HashSet::new();
        // Timed-out workers retain durable ownership and resource accounting,
        // but are no longer candidates that may pause foreground publication.
        // New builds wait until every retiring worker has joined.
        let mut retiring_builds = HashSet::<(TableId, BuildLane)>::new();
        // Preparation reads a frozen index snapshot. Briefly gate this table's
        // next epoch, then allow CDC while slower candidates finish off-lane.
        let mut activation_pending = HashSet::new();
        // Publication-blocked tables with journaled transactions left to settle.
        let mut settling = BTreeSet::new();
        let mut fenced_fallback = HashSet::new();
        let mut health = tokio::time::interval(Duration::from_secs(5));
        health.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut health_client = None;
        let mut health_checks = FuturesUnordered::new();
        let mut checkpoints = FuturesUnordered::new();
        let mut idle_work: VecDeque<_> = schemas
            .keys()
            .filter(|id| !excluded.contains(id) && blocked.get(**id).is_none())
            .copied()
            .collect();
        // Quiet tables also retain maintenance debt across restart. The idle
        // queue yields to CDC and may be cleared during catch-up; seed the
        // bounded fair-admission queues without requiring a new source write.
        let first_maintenance = Instant::now() + OPTIONAL_MAINTENANCE_DELAY;
        let mut maintenance_due: BTreeMap<TableId, Instant> = idle_work
            .iter()
            .map(|id| (*id, first_maintenance))
            .collect();
        let mut periodic_due = maintenance_due.clone();
        let mut applied = AppliedOperations::new(schemas.len().max(1));
        let mut periodic_active = false;
        let mut cdc_running = HashSet::new();
        let mut periodic_yield_to_cdc = false;
        let mut retry_yield_to_cdc = false;
        let mut maintenance_admission = MaintenanceAdmission::default();
        let mut checkpoint_at = Instant::now();
        let shutdown = crate::lifecycle::shutdown_signal();
        tokio::pin!(shutdown);
        observation.table_states(store, ledger, &blocked, schemas.keys().copied())?;
        observation.write(config, ledger, capture_goal, true)?;
        loop {
            // Liveness: every select arm is bounded and the health tick wakes
            // an idle loop every five seconds.
            crate::lifecycle::run_loop_progress();
            recovering = applied
                .get(store)?
                .iter()
                .map(|operation| operation.table_id)
                .filter(|id| !busy.contains(id) && !copies.pending.contains(id))
                .collect();
            excluded = blocked
                .ids()
                .filter(|id| !retrying.contains(id))
                .chain(recovering.iter().copied())
                .chain(copies.pending.iter().copied())
                .collect();
            for id in &recovering {
                pending.defer(*id, &mut scheduler);
            }
            let free_workers = config.limits.table_workers.saturating_sub(
                running.len() + builds.len() + preparations.len() + retirements.len(),
            );
            let available = free_workers > 0;
            let cdc_waiting = pending.has_work()
                || pending.has_runnable_unloaded(ledger, &excluded)
                || ledger.watermarks().journal_durable_lsn < capture_goal;
            let disk_available = !crate::disk::capture_paused_for_space(&config.state_dir);
            let optional_allowed = maintenance_admission.optional_allowed(
                config.limits.table_workers,
                free_workers,
                cdc_waiting,
            ) && disk_available;
            let cdc_deadline = scheduler.next_deadline();
            let periodic_allowed = maintenance_admission.periodic_allowed(
                config.limits.table_workers,
                free_workers,
                cdc_waiting,
                !cdc_running.is_empty(),
            ) && disk_available
                && !periodic_active
                && !(periodic_yield_to_cdc
                    && cdc_deadline.is_some_and(|due| due <= Instant::now()));
            let lanes_free = work.compaction
                && config.compaction.data_rewrite_scope
                    != flow_compactor::DataRewriteScope::Disabled
                && build_active.len() + side_active.len() < background_build_limit
                && retiring_builds.is_empty();
            let deadline = if (optional_allowed
                && idle_work
                    .iter()
                    .any(|id| !excluded.contains(id) && blocked.get(*id).is_none()))
                || ready_builds.keys().any(|(id, _)| {
                    !busy.contains(id)
                        && !excluded.contains(id)
                        && blocked.get(*id).is_none()
                        && !preparing.contains_key(id)
                })
                || ready_preparations.keys().any(|id| {
                    !busy.contains(id) && !excluded.contains(id) && blocked.get(*id).is_none()
                }) {
                Instant::now()
            } else {
                cdc_deadline
                    .into_iter()
                    .chain(
                        maintenance_due
                            .iter()
                            .filter(|(id, _)| optional_allowed || fenced_fallback.contains(*id))
                            .chain(periodic_due.iter().filter(|_| periodic_allowed))
                            .filter(|(id, _)| {
                                !busy.contains(*id)
                                    && !excluded.contains(*id)
                                    && blocked.get(**id).is_none()
                                    && !build_active.contains(*id)
                                    && !side_active.contains(*id)
                                    && !retiring(&retiring_builds, **id)
                            })
                            .map(|(_, due)| *due),
                    )
                    .chain(
                        // A side build beside a running main build.
                        main_inputs
                            .keys()
                            .filter(|id| {
                                !busy.contains(*id)
                                    && !excluded.contains(*id)
                                    && blocked.get(**id).is_none()
                                    && side_build_ready(
                                        **id,
                                        Instant::now() + Duration::from_secs(3600),
                                        optional_allowed,
                                        lanes_free,
                                        &main_inputs,
                                        &side_active,
                                        &waiting_for_build,
                                        &maintenance_due,
                                    )
                            })
                            .map(|id| maintenance_due[id]),
                    )
                    .chain(
                        blocked
                            .records()
                            .filter(|record| {
                                !busy.contains(&record.table_id)
                                    && !recovering.contains(&record.table_id)
                            })
                            .filter_map(|record| blocked.deadline_for(record.table_id)),
                    )
                    .min()
                    .unwrap_or_else(|| Instant::now() + Duration::from_secs(3600))
            };
            tokio::select! {
                signal = &mut shutdown => {
                    signal?;
                    observation.write(config, ledger, capture_goal, false)?;
                    tracing::info!("shutdown requested; remaining work is durable in the journal");
                    return Ok(());
                }
                copied = copies.done.recv(), if !copies.pending.is_empty() => {
                    let id = copied
                        .context("added-table copy stopped before publishing every base")??;
                    // The base covers the table's journaled changes at or
                    // before its cut; later ones publish from here on.
                    ledger.reconcile_table(id)?;
                    copies.finished(id);
                    // The copy retired its own base operation.
                    applied.invalidate();
                    observation.set_copying(copies.pending.iter().copied());
                    ack.send(feedback(ledger))?;
                }
                changed = receive.changed() => {
                    let progress = receive.borrow_and_update().clone();
                    if let Some(error) = progress.failure() {
                        if error.is::<PublicationChanged>() {
                            record_publication_changed(observation, config, ledger, capture_goal, &error);
                        }
                        return Err(crate::exit::capture_failure(error));
                    }
                    changed.context("source actor stopped")?;
                    capture_goal = capture_goal.max(progress.durable_lsn).max(ledger.watermarks().journal_durable_lsn);
                    capture_revision = progress.tables_revision;
                    // Capture now journals these tables' changes from a
                    // position before any snapshot their copy takes.
                    while let Some(position) = awaiting_capture.iter().position(|(revision, _)| *revision <= capture_revision) {
                        let (_, added) = awaiting_capture.remove(position);
                        // A table removed before its copy started retires uncopied.
                        let (added, removed): (Vec<_>, Vec<_>) = added.into_iter().partition(|id| !removing.contains_key(id));
                        for id in removed {
                            copies.finished(id);
                        }
                        observation.set_copying(copies.pending.iter().copied());
                        copies.copy(&work.config, &boot, &added)?;
                    }
                }
                changed = reloads.changed(), if reloads_open && registration.is_none() => {
                    if changed.is_err() {
                        reloads_open = false;
                        continue;
                    }
                    let next = reloads.borrow_and_update().clone();
                    let planned = crate::bootstrap::plan_reload(&work.config.tables, next).and_then(|(added, removed)| {
                        let removed: Vec<_> = removed.into_iter().map(|index| boot.schemas[index].table_id).collect();
                        if let Some(id) = removing.keys().find(|id| !removed.contains(id)) {
                            anyhow::bail!("table {} is being removed; adding it again requires a resync", id.0);
                        }
                        Ok((added, removed))
                    });
                    let (added, removed) = match planned {
                        Ok(planned) => planned,
                        Err(error) => {
                            tracing::error!(event = "table_reload_refused", error = %format!("{error:#}"),
                                "table reload refused; the running tables are unchanged");
                            continue;
                        }
                    };
                    let removed: Vec<_> = removed.into_iter().filter(|id| !removing.contains_key(id)).collect();
                    if added.is_empty() && removed.is_empty() {
                        tracing::info!(event = "table_reload_unchanged", "table reload has no table changes");
                    }
                    if added.is_empty() {
                        if !removed.is_empty() {
                            let revision = capture_tables.borrow().revision + 1;
                            for id in removed {
                                removing.insert(id, revision);
                                tracing::info!(event = "table_removing", table_id = id.0,
                                    "table removed from the configuration; capture stops and its unpublished changes settle");
                            }
                            send_capture_tables(&capture_tables, revision, &work.config, &boot, &removing);
                        }
                    } else {
                        // Removals wait for the added tables: a reload that
                        // cannot add them leaves the running tables unchanged.
                        let mut next = (*work.config).clone();
                        next.tables.extend(added);
                        let (mut next_boot, store, catalog) = (boot.clone(), store.clone(), work.catalog.clone());
                        registration = Some(tokio::spawn(async move {
                            let recorded = next_boot.schemas.len();
                            let result = crate::bootstrap::register_additions(&next, &store, catalog.as_ref(), &mut next_boot, recorded).await;
                            Registration { boot: next_boot, config: next, error: result.err(), removed }
                        }));
                    }
                }
                registered = async { registration.as_mut().expect("registration").await }, if registration.is_some() => {
                    registration = None;
                    let Registration { boot: next_boot, config: mut next, error, mut removed } = registered?;
                    if let Some(error) = error {
                        tracing::error!(event = "table_reload_refused", error = %format!("{error:#}"),
                            "tables could not be added; tables recorded before the failure are copied and none is removed");
                        removed.clear();
                    }
                    // Tables the registration recorded before any failure.
                    next.tables.truncate(next_boot.schemas.len());
                    let added: Vec<_> = next_boot.schemas[boot.schemas.len()..].iter().map(|schema| schema.table_id).collect();
                    if !added.is_empty() {
                        boot = next_boot;
                        for (schema, table) in boot.schemas.iter().zip(&next.tables).skip(boot.schemas.len() - added.len()) {
                            schemas.insert(schema.table_id, schema.clone());
                            profiles.insert(schema.table_id, table.priority);
                            work.maintenance.add_table(
                                schema.table_id,
                                table.sketch_selection(&next.statistics, schema)?.map(Arc::new),
                                table.partition_convert == crate::config::PartitionConvert::Background,
                            );
                        }
                        // The applied-operation scan is bounded by the table count.
                        applied = AppliedOperations::new(schemas.len().max(1));
                        work.config = Arc::new(next);
                        work.configured = Arc::new(boot.schemas.iter().enumerate().map(|(index, schema)| (schema.table_id, index)).collect());
                        work.targets = Arc::new(table_targets(&boot)?);
                        copies.exclude(added.iter().copied());
                        observation.table_sources(&work.config, &boot.schemas);
                        observation.set_copying(copies.pending.iter().copied());
                    }
                    if !added.is_empty() || !removed.is_empty() {
                        let revision = capture_tables.borrow().revision + 1;
                        for id in removed {
                            removing.insert(id, revision);
                            tracing::info!(event = "table_removing", table_id = id.0,
                                "table removed from the configuration; capture stops and its unpublished changes settle");
                        }
                        if !added.is_empty() {
                            awaiting_capture.push((revision, added));
                        }
                        send_capture_tables(&capture_tables, revision, &work.config, &boot, &removing);
                    }
                }
                _ = tokio::task::yield_now(), if ledger.watermarks().journal_durable_lsn < capture_goal => {
                    let registration_started = Instant::now();
                    let transactions = work.reader.transactions_after(ledger.watermarks().journal_durable_lsn)?
                        .take(config.limits.pending_transactions.min(ledger.batch_capacity()))
                        .collect::<flow_ingress_journal::Result<Vec<_>>>()?;
                    let registered = ledger.journaled_batch(&transactions)?;
                    ensure!(registered > 0, "capture progress has no durable journal transaction");
                    settle_retired(ledger, store, &boot.retired, &transactions)?;
                    metrics::histogram!("flow_source_registration_seconds")
                        .record(registration_started.elapsed().as_secs_f64());
                    metrics::histogram!("flow_source_registration_transactions")
                        .record(registered as f64);
                    // The disk cursor may observe a just-synced terminal before
                    // its coalesced notification reaches this task.
                    capture_goal = capture_goal.max(ledger.watermarks().journal_durable_lsn);
                    ack.send(feedback(ledger))?;
                }
                _ = tokio::task::yield_now(), if settling.iter().any(|id| !busy.contains(id)) => {
                    // One bounded page per loop iteration, like other completion work.
                    let id = *settling.iter().find(|id| !busy.contains(*id)).expect("settling table");
                    if !settle_resync_table(ledger, store, &mut blocked, id)? {
                        settling.remove(&id);
                    }
                    ledger.drain_completed_prefix()?;
                    ack.send(feedback(ledger))?;
                }
                _ = tokio::task::yield_now(), if !recovering.is_empty() || ledger.has_completed_prefix()? => {
                    // A copying table's base operation belongs to its copy.
                    if let Some(operation) = applied.get(store)?
                        .iter().find(|operation| !busy.contains(&operation.table_id)
                            && !copies.pending.contains(&operation.table_id)).cloned() {
                        applied.invalidate();
                        let id = operation.table_id;
                        let transactions = ledger.pending_table_transactions_after(id, PgLsn(0))
                            .take(ledger.batch_capacity()).collect::<Result<Vec<_>>>()?;
                        let ends = transactions.iter()
                            .take_while(|transaction| transaction.end_lsn <= operation.last_lsn)
                            .map(|transaction| transaction.end_lsn).collect::<Vec<_>>();
                        if ends.is_empty() {
                            store.forget_applied(&operation.id)?;
                        } else {
                            ledger.table_materialized_batch(&ends, id,
                                store.table_state(&id)?.snapshot_id.unwrap_or(0))?;
                        }
                    } else {
                        ledger.drain_completed_prefix()?;
                    }
                    ack.send(feedback(ledger))?;
                }
                _ = prefolds.woken() => {}
                Some(result) = running.next(), if !running.is_empty() => {
                    let TableCompletion { id, transactions, outcome, elapsed, reserved_build, lane, finalization_lane, periodic_maintenance } = result?;
                    // Every outcome of a reserved run except a started build or
                    // preparation ends that lane's reservation.
                    let release_lane = |build_active: &mut HashSet<TableId>,
                                        side_active: &mut HashSet<TableId>,
                                        preparing: &mut HashMap<TableId, BuildLane>,
                                        activation_pending: &mut HashSet<TableId>,
                                        waiting_for_build: &mut HashSet<TableId>| {
                        match lane {
                            BuildLane::Main => build_active.remove(&id),
                            BuildLane::Side => side_active.remove(&id),
                        };
                        if preparing.get(&id) == Some(&lane) {
                            preparing.remove(&id);
                            activation_pending.remove(&id);
                        }
                        waiting_for_build.remove(&id);
                    };
                    // Only a published CDC epoch leaves the next epoch's fold valid.
                    if !matches!(outcome, TableOutcome::Complete { operation: Some(_), .. }) {
                        prefolds.discard(id, "epoch_not_published");
                    }
                    // The actor may have applied, recovered or retired operations.
                    applied.invalidate();
                    busy.remove(&id);
                    cdc_running.remove(&id);
                    retrying.remove(&id);
                    if let Some(lane) = finalization_lane {
                        lane.record_release(id, Instant::now());
                    }
                    scheduler.stall(id, false);
                    if periodic_maintenance {
                        finish_periodic_visit(id, &outcome, &mut periodic_active, &mut periodic_due, Instant::now());
                    }
                    match outcome {
                        TableOutcome::Blocked { error_code } => {
                            let indexed = store.table_state(&id)?;
                            blocked.record(id, error_code, indexed.pending_operation)?;
                            metrics::counter!("flow_table_retries_total", "table_id" => id.0.to_string()).increment(1);
                            pending.defer(id, &mut scheduler);
                            observation.table_states(store, ledger, &blocked, [id])?;
                            observation.write(config, ledger, capture_goal, true)?;
                            if reserved_build {
                                release_lane(&mut build_active, &mut side_active, &mut preparing,
                                    &mut activation_pending, &mut waiting_for_build);
                            }
                            maintenance_due.remove(&id);
                            periodic_due.remove(&id);
                            idle_work.retain(|queued| *queued != id);
                        }
                        TableOutcome::Recovered => {
                            if reserved_build {
                                release_lane(&mut build_active, &mut side_active, &mut preparing,
                                    &mut activation_pending, &mut waiting_for_build);
                            }
                            pending.defer(id, &mut scheduler);
                            blocked.clear(id)?;
                        }
                        TableOutcome::Build(build) => {
                            ensure!(reserved_build && transactions.is_empty(), "invalid background build handoff");
                            if lane == BuildLane::Main {
                                main_inputs.insert(id, build.running.input_files().clone());
                            }
                            builds.push(Box::pin(async move {
                                let StartedBuild { running, path, started } = *build;
                                BuildCompletion { id, lane, path, started, result: running.wait().await }
                            }));
                            maintenance_due.remove(&id);
                        }
                        TableOutcome::PeriodicComplete { .. } => {
                            ensure!(periodic_maintenance && !reserved_build && transactions.is_empty(),
                                "invalid periodic maintenance completion");
                        }
                        TableOutcome::ProbeComplete => {
                            ensure!(reserved_build && transactions.is_empty(), "invalid background build probe");
                            match lane {
                                BuildLane::Main => build_active.remove(&id),
                                BuildLane::Side => side_active.remove(&id),
                            };
                            maintenance_due.insert(id, Instant::now() + OPTIONAL_MAINTENANCE_DELAY);
                        }
                        TableOutcome::Preparation(preparation) => {
                            ensure!(reserved_build && transactions.is_empty(), "invalid background preparation handoff");
                            ensure!(
                                activation_pending.insert(id) && preparing.insert(id, lane).is_none(),
                                "duplicate compaction preparation handoff"
                            );
                            scheduler.stall(id, true);
                            metrics::counter!(
                                "flow_compaction_preparations_total",
                                "table_id" => id.0.to_string(),
                                "result" => "started"
                            ).increment(1);
                            let hard_pressure = waiting_for_build.contains(&id);
                            preparations.push(Box::pin(async move {
                                let StartedPreparation {
                                    running,
                                    path,
                                    started,
                                    activation_stall_started,
                                } = *preparation;
                                // Hard debt already prevents CDC publication. Finish the
                                // existing candidate instead of discarding it and rebuilding
                                // the same inputs synchronously, within its total age bound.
                                let remaining = if hard_pressure {
                                    BUILD_MAX_AGE.saturating_sub(started.elapsed())
                                } else {
                                    PREPARATION_STALL_LIMIT
                                        .saturating_sub(activation_stall_started.elapsed())
                                };
                                PreparationCompletion {
                                    id,
                                    lane,
                                    path,
                                    started,
                                    activation_stall_started,
                                    publication_resumed: false,
                                    result: running.wait_for(remaining).await,
                                }
                            }));
                            maintenance_due.remove(&id);
                        }
                        TableOutcome::Deferred => {
                            blocked.clear(id)?;
                            ensure!(!reserved_build, "build reservation deferred behind itself");
                            // The ledger retains the epoch; admission reloads it in order.
                            pending.defer(id, &mut scheduler);
                            if build_active.contains(&id) || side_active.contains(&id) {
                                // A side build may relieve L0 pressure before the
                                // running build finishes.
                                if waiting_for_build.insert(id) && main_inputs.contains_key(&id) {
                                    maintenance_due.insert(id, Instant::now());
                                }
                                scheduler.stall(id, true);
                                tracing::info!(event = "compaction_build_pressure", table = ?id,
                                    "hard pressure paused publication until the local build completes");
                            }
                        }
                        TableOutcome::CandidateInvalidated => {
                            ensure!(reserved_build && transactions.is_empty(), "invalid candidate retirement");
                            let hard_pressure = waiting_for_build.contains(&id);
                            release_lane(&mut build_active, &mut side_active, &mut preparing,
                                &mut activation_pending, &mut waiting_for_build);
                            scheduler.stall(id, false);
                            // A main build still running remains the way out.
                            if hard_pressure && !main_inputs.contains_key(&id) {
                                fenced_fallback.insert(id);
                            }
                            maintenance_due.insert(id, Instant::now());
                        }
                        TableOutcome::Complete { snapshot, operation, maintenance_pending } => {
                            let completion_started = Instant::now();
                            if reserved_build {
                                release_lane(&mut build_active, &mut side_active, &mut preparing,
                                    &mut activation_pending, &mut waiting_for_build);
                            }
                            scheduler.record_completion(id, elapsed);
                            for batch in transactions.chunks(ledger.batch_capacity()) {
                                let ends = batch.iter().map(|transaction| transaction.end_lsn).collect::<Vec<_>>();
                                ledger.table_materialized_batch(&ends, id, snapshot.unwrap_or(0))?;
                                for end in ends { pending.complete(id, end)?; }
                            }
                            let completed_epoch = operation;
                            if let Some(operation) = &completed_epoch
                                && store.operation(operation)?.is_some() {
                                store.forget_applied(operation)?;
                            }
                            blocked.clear(id)?;
                            ack.send(feedback(ledger))?;
                            let durable_completed = Instant::now();
                            observation.table_states(store, ledger, &blocked, [id])?;
                            let metrics_exported = observation.write(config, ledger, capture_goal, true)?;
                            let completion_finished = Instant::now();
                            if let Some(epoch) = completed_epoch {
                                let seconds = completion_finished.duration_since(completion_started).as_secs_f64();
                                metrics::histogram!("flow_table_local_phase_seconds", "table_id" => id.0.to_string(), "phase" => "complete").record(seconds);
                                tracing::debug!(target: "flow_events", event = "epoch_completed", operation_id = %epoch.0,
                                    table_id = id.0, transactions = transactions.len(), elapsed_ms = seconds * 1000.0,
                                    durable_completion_ms = durable_completed.duration_since(completion_started).as_secs_f64() * 1000.0,
                                    observation_ms = completion_finished.duration_since(durable_completed).as_secs_f64() * 1000.0,
                                    metrics_exported,
                                    "source ledger and acknowledgement feedback completed");
                            }
                            if maintenance_pending.periodic {
                                periodic_due.entry(id).or_insert_with(|| Instant::now() + OPTIONAL_MAINTENANCE_DELAY);
                            }
                            if maintenance_pending.data {
                                // Publish the source proof before admitting optional work.
                                maintenance_due.entry(id).or_insert_with(|| Instant::now() + OPTIONAL_MAINTENANCE_DELAY);
                                if !transactions.is_empty() && !build_active.contains(&id) && !idle_work.contains(&id) {
                                    idle_work.push_back(id);
                                }
                            } else {
                                maintenance_due.remove(&id);
                            }
                        }
                    }
                }
                Some(completion) = builds.next(), if !builds.is_empty() => {
                    let BuildCompletion { id, lane, path, started, result } = completion;
                    if lane == BuildLane::Main {
                        main_inputs.remove(&id);
                    }
                    match result {
                        Ok(ready) => {
                            tracing::info!(event = "compaction_build_ready", table = ?id, lane = lane.as_str(),
                                elapsed_ms = started.elapsed().as_millis(), "local compaction worker joined");
                            ready_builds.insert((id, lane), CompletedBuild { ready, path, started });
                        }
                        Err(error) => {
                            // wait() joins the actual worker before releasing ownership.
                            remove_scratch(path);
                            match lane {
                                BuildLane::Main => build_active.remove(&id),
                                BuildLane::Side => side_active.remove(&id),
                            };
                            let hard_pressure = waiting_for_build.remove(&id);
                            scheduler.stall(id, busy.contains(&id));
                            if !retry_table_work(&error) { return Err(error); }
                            tracing::warn!(event = "compaction_build_discarded", table = ?id, lane = lane.as_str(),
                                %error, hard_pressure, "local build invalidated; scheduling maintenance");
                            if hard_pressure && !main_inputs.contains_key(&id) {
                                fenced_fallback.insert(id);
                            }
                            maintenance_due.insert(id, Instant::now());
                        }
                    }
                }
                Some(completion) = preparations.next(), if !preparations.is_empty() => {
                    let PreparationCompletion {
                        id,
                        lane,
                        path,
                        started,
                        mut activation_stall_started,
                        publication_resumed,
                        result,
                    } = completion;
                    match result {
                        Ok(PreparationWait::Ready(prepared)) => {
                            if publication_resumed {
                                ensure!(activation_pending.insert(id), "duplicate deferred preparation");
                                scheduler.stall(id, true);
                                activation_stall_started = Instant::now();
                            }
                            metrics::counter!(
                                "flow_compaction_preparations_total",
                                "table_id" => id.0.to_string(),
                                "result" => "ready"
                            ).increment(1);
                            ready_preparations.insert(id, CompletedPreparation {
                                prepared: *prepared,
                                path,
                                started,
                                activation_stall_started,
                            });
                        }
                        Ok(PreparationWait::Deadline(retiring))
                            if !publication_resumed && started.elapsed() < BUILD_MAX_AGE =>
                        {
                            // The immutable candidate can outlive the short CDC
                            // stall budget. Keep its worker and ownership instead
                            // of repeatedly rebuilding the same unchanged inputs.
                            let stall = activation_stall_started.elapsed();
                            metrics::counter!("flow_compaction_preparations_total",
                                "table_id" => id.0.to_string(), "result" => "deferred").increment(1);
                            metrics::histogram!("flow_compaction_publication_stall_seconds",
                                "table_id" => id.0.to_string())
                                .record(stall.as_secs_f64());
                            tracing::info!(event = "compaction_preparation_deferred",
                                operation_id = %retiring.operation_id().0, table = ?id,
                                publication_stall_ms = stall.as_secs_f64() * 1000.0,
                                "resuming publication while the same preparation completes");
                            activation_pending.remove(&id);
                            scheduler.stall(id, busy.contains(&id));
                            preparations.push(Box::pin(async move {
                                let remaining = BUILD_MAX_AGE.saturating_sub(started.elapsed());
                                PreparationCompletion {
                                    id, lane, path, started, activation_stall_started,
                                    publication_resumed: true,
                                    result: retiring.into_running().wait_for(remaining).await,
                                }
                            }));
                        }
                        Ok(PreparationWait::Deadline(retiring)) => {
                            let operation_id = retiring.operation_id().clone();
                            let stall = if publication_resumed { Duration::ZERO }
                                else { activation_stall_started.elapsed() };
                            metrics::counter!(
                                "flow_compaction_preparations_total",
                                "table_id" => id.0.to_string(),
                                "result" => "deadline"
                            ).increment(1);
                            if !publication_resumed {
                                metrics::histogram!(
                                    "flow_compaction_publication_stall_seconds",
                                    "table_id" => id.0.to_string()
                                ).record(stall.as_secs_f64());
                            }
                            tracing::warn!(
                                event = "compaction_preparation_deadline",
                                operation_id = %operation_id.0,
                                table = ?id,
                                publication_resumed,
                                publication_stall_ms = stall.as_secs_f64() * 1000.0,
                                "joining preparation after its build-age limit"
                            );
                            activation_pending.remove(&id);
                            preparing.remove(&id);
                            match lane {
                                BuildLane::Main => build_active.remove(&id),
                                BuildLane::Side => side_active.remove(&id),
                            };
                            retiring_builds.insert((id, lane));
                            waiting_for_build.remove(&id);
                            scheduler.stall(id, busy.contains(&id));
                            retirements.push(Box::pin(async move {
                                RetirementCompletion {
                                    id,
                                    lane,
                                    path,
                                    result: retiring.wait().await,
                                }
                            }));
                        }
                        Err(error) => {
                            // wait() joins the actual worker before releasing BUILD.
                            remove_scratch(path);
                            match lane {
                                BuildLane::Main => build_active.remove(&id),
                                BuildLane::Side => side_active.remove(&id),
                            };
                            activation_pending.remove(&id);
                            preparing.remove(&id);
                            let hard_pressure = waiting_for_build.remove(&id);
                            scheduler.stall(id, busy.contains(&id));
                            if !retry_table_work(&error) { return Err(error); }
                            metrics::counter!(
                                "flow_compaction_preparations_total",
                                "table_id" => id.0.to_string(),
                                "result" => "invalidated"
                            ).increment(1);
                            if !publication_resumed {
                                metrics::histogram!(
                                    "flow_compaction_publication_stall_seconds",
                                    "table_id" => id.0.to_string()
                                ).record(activation_stall_started.elapsed().as_secs_f64());
                            }
                            tracing::warn!(
                                event = "compaction_preparation_discarded",
                                table = ?id,
                                hard_pressure,
                                error = %format!("{error:#}"),
                                "background compaction preparation invalidated; scheduling maintenance"
                            );
                            if hard_pressure && !main_inputs.contains_key(&id) {
                                fenced_fallback.insert(id);
                            }
                            maintenance_due.insert(id, Instant::now());
                        }
                    }
                }
                Some(completion) = retirements.next(), if !retirements.is_empty() => {
                    let RetirementCompletion { id, lane, path, result } = completion;
                    remove_scratch(path);
                    retiring_builds.remove(&(id, lane));
                    let hard_pressure = waiting_for_build.remove(&id);
                    scheduler.stall(id, busy.contains(&id));
                    if let Err(error) = result {
                        if !retry_table_work(&error) {
                            return Err(error);
                        }
                        tracing::info!(
                            event = "compaction_preparation_retirement_error",
                            table = ?id,
                            error = ?error,
                            "retired invalidated background preparation"
                        );
                    }
                    if hard_pressure {
                        fenced_fallback.insert(id);
                    }
                    maintenance_due.insert(id, Instant::now());
                }
                Some(result) = health_checks.next(), if !health_checks.is_empty() => {
                    let result: HealthCheckResult = observe_health(result, observation, config, ledger, capture_goal)?;
                    maintenance_admission.observe(result.source_health);
                    health_client = result.connection;
                }
                Some(result) = checkpoints.next(), if !checkpoints.is_empty() => {
                    result?;
                    checkpoint_at = Instant::now();
                }
                _ = tokio::time::sleep_until(deadline.into()), if available => {
                    while running.len() + builds.len() + preparations.len() + retirements.len()
                        < config.limits.table_workers
                    {
                        let now = Instant::now();
                        let free_workers = config.limits.table_workers.saturating_sub(
                            running.len() + builds.len() + preparations.len() + retirements.len()
                        );
                        let cdc_waiting = pending.has_work()
                            || pending.has_runnable_unloaded(ledger, &excluded)
                            || ledger.watermarks().journal_durable_lsn < capture_goal;
                        let disk_available = !crate::disk::capture_paused_for_space(&config.state_dir);
                        let optional_allowed = maintenance_admission.optional_allowed(
                            config.limits.table_workers, free_workers, cdc_waiting,
                        ) && disk_available;
                        let periodic_allowed = maintenance_admission.periodic_allowed(
                            config.limits.table_workers, free_workers, cdc_waiting, !cdc_running.is_empty(),
                        ) && disk_available;
                        let prepared = ready_preparations
                            .keys()
                            .find(|id| !busy.contains(*id) && !excluded.contains(*id) && blocked.get(**id).is_none())
                            .copied();
                        // A table runs one preparation and activation at a time;
                        // another lane's completed build waits for that pipeline.
                        let built = ready_builds
                            .keys()
                            .find(|(id, _)| !busy.contains(id) && !excluded.contains(id) && blocked.get(*id).is_none()
                                && !preparing.contains_key(id))
                            .copied();
                        let lanes_free = work.compaction && background_build_limit > 0
                            && config.compaction.data_rewrite_scope != flow_compactor::DataRewriteScope::Disabled
                            && build_active.len() + side_active.len() < background_build_limit
                            && retiring_builds.is_empty();
                        let side = main_inputs.keys()
                            .find(|id| !busy.contains(*id) && !excluded.contains(*id) && blocked.get(**id).is_none()
                                && side_build_ready(**id, now, optional_allowed, lanes_free, &main_inputs,
                                    &side_active, &waiting_for_build, &maintenance_due))
                            .copied();
                        let overdue = maintenance_due.iter()
                            .filter(|(id, due)| {
                                **due <= now
                                    && (optional_allowed || fenced_fallback.contains(*id))
                                    && !busy.contains(*id) && !excluded.contains(*id) && blocked.get(**id).is_none()
                                    && !build_active.contains(*id)
                                    && !side_active.contains(*id)
                                    && !retiring(&retiring_builds, **id)
                            })
                            .min_by_key(|(_, due)| **due)
                            .map(|(id, _)| *id);
                        let cdc_ready = scheduler.next_deadline().is_some_and(|due| due <= now);
                        // One periodic visit at a time; ready CDC must receive a
                        // dispatch between visits even across different tables.
                        let periodic = if periodic_allowed && !(periodic_yield_to_cdc && cdc_ready) {
                            next_periodic_visit(&periodic_due, periodic_active, now, |id| {
                                !busy.contains(id) && !excluded.contains(id) && blocked.get(*id).is_none()
                                    && !build_active.contains(id) && !side_active.contains(id)
                                    && !retiring(&retiring_builds, *id)
                            })
                        } else {
                            None
                        };
                        // A continuous CDC backlog must not postpone every soft
                        // build until reader debt requires a synchronous rewrite.
                        // The probe replaces its slot with a build. At least
                        // one other actor slot remains reusable for CDC.
                        let probe = if optional_allowed && lanes_free && cdc_ready {
                            maintenance_due.iter()
                                .filter(|(id, due)| **due <= now && !busy.contains(*id) && !excluded.contains(*id) && blocked.get(**id).is_none()
                                    && !build_active.contains(*id) && !side_active.contains(*id)
                                    && !retiring(&retiring_builds, **id)
                                    && !fenced_fallback.contains(*id))
                                .min_by_key(|(_, due)| **due)
                                .map(|(id, _)| *id)
                        } else {
                            None
                        };
                        let retry = if retry_yield_to_cdc && cdc_ready { None } else {
                            blocked.due(now).into_iter()
                                .find(|id| !busy.contains(id) && !recovering.contains(id))
                        };
                        if let Some(id) = retry
                            && blocked.get(id).is_none_or(|record| !record.requires_resync())
                            && store.table_state(&id)?.pending_operation.is_none()
                            && ledger.pending_table_transactions_after(id, PgLsn(0)).next().transpose()?.is_some()
                        {
                                blocked.release_due(id);
                                retrying.insert(id);
                                excluded.remove(&id);
                                pending.refill(ledger, &mut scheduler, &profiles,
                                    config.limits.pending_transactions, &excluded)?;
                                continue;
                        }
                        // The lane a candidate run finalizes, or a side visit reserves.
                        let mut lane = BuildLane::Main;
                        let (id, idle, candidate) = if let Some(id) = retry {
                            blocked.release_due(id);
                            retrying.insert(id);
                            retry_yield_to_cdc = true;
                            (id, true, None)
                        } else if let Some(id) = prepared {
                            lane = preparing.get(&id).copied().unwrap_or_default();
                            (
                                id,
                                true,
                                Some(CompactionCandidate::Prepared(
                                    ready_preparations.remove(&id).expect("selected preparation"),
                                )),
                            )
                        } else if let Some((id, built_lane)) = built {
                            lane = built_lane;
                            (
                                id,
                                true,
                                Some(CompactionCandidate::Built(
                                    ready_builds.remove(&(id, built_lane)).expect("selected build"),
                                )),
                            )
                        } else if let Some(id) = side {
                            lane = BuildLane::Side;
                            (id, true, None)
                        } else if let Some(id) = periodic {
                            (id, true, None)
                        } else if let Some(id) = probe {
                            (id, true, None)
                        } else if let Some(id) = scheduler.take_ready(now) {
                            idle_work.retain(|queued| *queued != id);
                            (id, false, None)
                        } else if let Some(id) = overdue {
                            (id, true, None)
                        } else if optional_allowed && let Some(id) = idle_work.pop_front() {
                            if excluded.contains(&id) || build_active.contains(&id) || side_active.contains(&id)
                                || retiring(&retiring_builds, id) {
                                continue;
                            }
                            if ledger.watermarks().journal_durable_lsn < capture_goal
                                || pending.has_runnable_unloaded(ledger, &excluded)
                            {
                                idle_work.clear();
                                break;
                            }
                            if pending.tables.get(&id).is_some_and(|queue| !queue.is_empty()) {
                                continue;
                            }
                            (id, true, None)
                        } else {
                            break;
                        };
                        if busy.contains(&id) || (excluded.contains(&id) && retry != Some(id)) {
                            scheduler.stall(id, true);
                            continue;
                        }
                        let side_probing = side == Some(id) && candidate.is_none() && lane == BuildLane::Side;
                        let periodic_maintenance = !side_probing && periodic == Some(id) && candidate.is_none();
                        let probing = !side_probing && !periodic_maintenance && probe == Some(id)
                            && candidate.is_none();
                        if periodic_maintenance {
                            periodic_active = true;
                            periodic_yield_to_cdc = true;
                            tracing::info!(event = "periodic_maintenance_admitted", table_id = id.0,
                                queued_transactions = pending.tables.get(&id).map_or(0, VecDeque::len),
                                "admitting overdue metadata and garbage maintenance");
                            periodic_due.remove(&id);
                        }
                        if probing {
                            let overdue_ms = maintenance_due.get(&id)
                                .map_or(0.0, |due| now.saturating_duration_since(*due).as_secs_f64() * 1000.0);
                            tracing::info!(event = "compaction_build_probe_admitted", table_id = id.0,
                                queued_transactions = pending.tables.get(&id).map_or(0, VecDeque::len),
                                overdue_ms, free_workers,
                                "admitting overdue background build capture beside ready CDC");
                        }
                        if idle {
                            if !periodic_maintenance {
                                maintenance_due.remove(&id);
                            }
                            idle_work.retain(|queued| *queued != id);
                        }
                        let side_scope = side_probing.then(|| BuildScope {
                            exclude: main_inputs[&id].clone(),
                            l0_only: true,
                        });
                        if side_probing {
                            tracing::info!(event = "compaction_side_build_probe_admitted", table_id = id.0,
                                hard_pressure = waiting_for_build.contains(&id),
                                queued_transactions = pending.tables.get(&id).map_or(0, VecDeque::len),
                                excluded_files = main_inputs[&id].len(),
                                "admitting L0 build capture beside a running build");
                        }
                        let build_admission = if retry == Some(id) {
                            BuildAdmission::Fenced
                        } else if side_probing {
                            side_active.insert(id);
                            BuildAdmission::Side
                        } else if periodic_maintenance {
                            BuildAdmission::Wait
                        } else if probing {
                            build_active.insert(id);
                            BuildAdmission::Probe
                        } else if candidate.is_some() {
                            if candidate.as_ref().is_some_and(CompactionCandidate::is_prepared) {
                                waiting_for_build.remove(&id);
                            }
                            BuildAdmission::Fenced
                        } else if background_build_limit == 0 || fenced_fallback.remove(&id) {
                            BuildAdmission::Fenced
                        } else if idle && build_active.len() + side_active.len() < background_build_limit
                            && !build_active.contains(&id) && !side_active.contains(&id)
                            && retiring_builds.is_empty()
                        {
                            build_active.insert(id);
                            BuildAdmission::Start
                        } else {
                            BuildAdmission::Wait
                        };
                        let lane_acquired_at = Instant::now();
                        let options = WorkOptions {
                            periodic_maintenance,
                            build_active: candidate.is_none()
                                && (build_active.contains(&id) || side_active.contains(&id))
                                && !matches!(build_admission,
                                    BuildAdmission::Start | BuildAdmission::Probe | BuildAdmission::Side),
                            build_admission,
                            lane,
                            actor_acquired_at: lane_acquired_at,
                        };
                        let transactions = if idle { Vec::new() } else { pending.take_epoch(id, ledger)? };
                        if transactions.is_empty() && !idle {
                            continue;
                        }
                        let prefold = if transactions.is_empty() || candidate.is_some() {
                            prefolds.discard(id, "maintenance_dispatch");
                            PrefoldLink::default()
                        } else {
                            PrefoldLink {
                                ticket: prefolds.take(id),
                                rows_released: prefolds.dispatched(id).map(|release| Box::new(release) as _),
                            }
                        };
                        if !idle {
                            periodic_yield_to_cdc = false;
                            retry_yield_to_cdc = false;
                        }
                        if !idle && let Some(queue) = pending.tables.get(&id).filter(|queue| !queue.is_empty()) {
                            schedule_transactions(id, queue, &mut scheduler, profiles[&id]);
                            scheduler.stall(id, true);
                        }
                        busy.insert(id);
                        if !transactions.is_empty() {
                            cdc_running.insert(id);
                        }
                        scheduler.stall(id, true);
                        let finalization_lane = candidate.as_ref().and_then(|candidate| {
                            candidate.activation_stall_started().map(|stall_started| FinalizationLane {
                                operation_id: candidate.operation_id().clone(),
                                acquired_at: lane_acquired_at,
                                publication_stall_started: stall_started,
                            })
                        });
                        let schema = schemas[&id].clone();
                        let work = work.clone();
                        running.push(Box::pin(async move {
                            work.run(
                                schema,
                                transactions,
                                options,
                                candidate,
                                finalization_lane,
                                prefold,
                                side_scope,
                            )
                            .await
                        }));
                    }
                }
                _ = health.tick() => {
                    applied.invalidate();
                    for id in blocked.expire_external_grace()? {
                        tracing::warn!(event = "external_mutation_requires_resync", table_id = id.0,
                            "external row changes were not rolled back; table changes settle until resync");
                    }
                    for id in schemas.keys().copied() {
                        let cause = crate::schema::capture_block(store, &SourceId(config.source.id.clone()), id)?;
                        let recorded = blocked.get(id).map(|record| record.error_code.clone());
                        // A publication block supersedes an earlier schema block.
                        if let Some(cause) = cause
                            && (recorded.is_none()
                                || cause == crate::schema::CaptureBlock::PublicationChanged
                                    && recorded.as_deref() != Some(PUBLICATION_CHANGED))
                        {
                            blocked.record(id, cause.code(), None)?;
                            // Queued work stops counting against the admission budget.
                            if !busy.contains(&id) {
                                pending.defer(id, &mut scheduler);
                            }
                        }
                        if blocked.get(id).is_some_and(BlockedTable::requires_resync) {
                            let released = release_blocked_candidates(
                                id, &mut ready_builds, &mut ready_preparations, &mut preparing,
                                &mut build_active, &mut side_active, &mut activation_pending,
                                &mut waiting_for_build, &mut retiring_builds);
                            if !released.is_empty() {
                                scheduler.stall(id, busy.contains(&id));
                            }
                            for (lane, candidate) in released {
                                let (path, discard) = match candidate {
                                    Released::Build(build) => (build.path, build.ready.discard().boxed()),
                                    Released::Preparation(candidate) =>
                                        (candidate.path, candidate.prepared.discard().boxed()),
                                };
                                retirements.push(Box::pin(async move {
                                    RetirementCompletion { id, lane, path, result: discard.await }
                                }));
                            }
                            // Whenever no run owns it, its reservations (including ones a
                            // completed or deferred run left) stop counting against admission.
                            if !busy.contains(&id) && pending.holds(id) {
                                pending.defer(id, &mut scheduler);
                            }
                            settling.insert(id);
                        }
                    }
                    // Keep durability visible while a catalog publication is stalled.
                    observation.table_states(store, ledger, &blocked, schemas.keys().copied())?;
                    observation.memory_budgets(store, &work.publisher, &work.maintenance);
                    observation.write(config, ledger, capture_goal, true)?;
                    if checkpoints.is_empty()
                        && checkpoint_at.elapsed() >= Duration::from_secs(config.limits.checkpoint_interval_secs)
                        && !crate::disk::capture_paused_for_space(&config.state_dir)
                    {
                        // Checkpoints capture pending records consistently. Recovery
                        // may use the full catalog rebuild instead of their index.
                        checkpoints.push(CheckpointTask::start(config, work.control.clone(), store.clone()));
                    }
                    if health_checks.is_empty() {
                        health_checks.push(check_health(config.clone(), health_client.take()));
                    }
                    // Queue at most one idle check per table. Admission rechecks
                    // for CDC and gives due publication work the available slots.
                    if ledger.watermarks().journal_durable_lsn >= capture_goal
                        && !pending.has_runnable_unloaded(ledger, &excluded)
                    {
                        for id in schemas.keys() {
                            if !busy.contains(id) && !excluded.contains(id) && blocked.get(*id).is_none()
                                && !build_active.contains(id)
                                && !side_active.contains(id)
                                && !retiring(&retiring_builds, *id)
                                && pending.tables.get(id).is_none_or(VecDeque::is_empty)
                                && !idle_work.contains(id)
                            {
                                idle_work.push_back(*id);
                            }
                        }
                    }
                }
            }
            let removed: Vec<_> = removing
                .iter()
                .map(|(id, revision)| (*id, *revision))
                .collect();
            for (id, revision) in removed {
                // A copy owns its table's base operation until it publishes.
                if copies.pending.contains(&id) {
                    continue;
                }
                if blocked
                    .get(id)
                    .is_none_or(|record| !record.requires_resync())
                {
                    // Settled like a resync-only block: it never publishes again.
                    blocked.record(id, TABLE_REMOVED, store.table_state(&id)?.pending_operation)?;
                    if !busy.contains(&id) {
                        pending.defer(id, &mut scheduler);
                    }
                    settling.insert(id);
                }
                let idle = revision <= capture_revision
                    && registration.is_none()
                    && !busy.contains(&id)
                    && !build_active.contains(&id)
                    && !side_active.contains(&id)
                    && !preparing.contains_key(&id)
                    && !main_inputs.contains_key(&id)
                    && !ready_preparations.contains_key(&id)
                    && !ready_builds.keys().any(|(table, _)| *table == id)
                    && !retiring(&retiring_builds, id)
                    && !applied
                        .get(store)?
                        .iter()
                        .any(|operation| operation.table_id == id)
                    && store.table_state(&id)?.pending_operation.is_none()
                    && ledger
                        .pending_table_transactions_after(id, PgLsn(0))
                        .next()
                        .transpose()?
                        .is_none();
                if !idle {
                    continue;
                }
                // Capture no longer journals it, and nothing owns it: retire
                // it. The bootstrap records the decision first; a restart
                // repeats the cleanup that follows.
                let index = boot
                    .schemas
                    .iter()
                    .position(|schema| schema.table_id == id)
                    .context("removed table is not recorded")?;
                let removed = boot.remove(index);
                boot.retired.push(id);
                crate::bootstrap::persist_bootstrap(store, &boot)?;
                crate::bootstrap::forget_copy(&work.config, store, id)?;
                blocked.forget(id)?;
                let mut next = (*work.config).clone();
                next.tables.remove(index);
                work.config = Arc::new(next);
                work.configured = Arc::new(
                    boot.schemas
                        .iter()
                        .enumerate()
                        .map(|(index, schema)| (schema.table_id, index))
                        .collect(),
                );
                work.targets = Arc::new(table_targets(&boot)?);
                schemas.remove(&id);
                profiles.remove(&id);
                maintenance_due.remove(&id);
                periodic_due.remove(&id);
                idle_work.retain(|queued| *queued != id);
                settling.remove(&id);
                fenced_fallback.remove(&id);
                retrying.remove(&id);
                pending.defer(id, &mut scheduler);
                prefolds.discard(id, "table_removed");
                removing.remove(&id);
                observation.table_sources(&work.config, &boot.schemas);
                observation.write(config, ledger, capture_goal, true)?;
                tracing::info!(
                    event = "table_removed",
                    table_id = id.0,
                    target = %format!("{}.{}", removed.target.0.join("."), removed.target.1),
                    "table removed; its target keeps the rows it last published"
                );
            }
            excluded = blocked
                .ids()
                .filter(|id| !retrying.contains(id))
                .chain(recovering.iter().copied())
                .chain(copies.pending.iter().copied())
                .collect();
            pending.refill(
                ledger,
                &mut scheduler,
                &profiles,
                config.limits.pending_transactions,
                &excluded,
            )?;
            prefolds.advance(&pending, &busy, &schemas);
            for id in busy
                .iter()
                .chain(&waiting_for_build)
                .chain(&activation_pending)
            {
                scheduler.stall(*id, true);
            }
        }
    }
}

#[cfg(test)]
mod maintenance_admission_tests {
    use super::*;
    use flow_coordinator::WalPressure;

    /// A side build needs a running main build, a free lane and due
    /// maintenance. Hard pressure waiting for the main build admits it without
    /// optional capacity, but never ahead of its due time, so a declined probe
    /// cannot spin while publication is paused.
    #[test]
    fn side_builds_need_a_running_main_build_and_due_maintenance() {
        let (table, other) = (TableId(1), TableId(2));
        let now = Instant::now();
        let main_inputs = HashMap::from([(table, Arc::new(BTreeSet::new()))]);
        let mut side_active = HashSet::new();
        let mut waiting = HashSet::new();
        let mut due = BTreeMap::from([(table, now), (other, now)]);
        let ready = |id,
                     optional,
                     lanes_free,
                     side: &HashSet<_>,
                     waiting: &HashSet<_>,
                     due: &BTreeMap<_, _>| {
            side_build_ready(
                id,
                now,
                optional,
                lanes_free,
                &main_inputs,
                side,
                waiting,
                due,
            )
        };
        assert!(ready(table, true, true, &side_active, &waiting, &due));
        assert!(
            !ready(other, true, true, &side_active, &waiting, &due),
            "no main build"
        );
        assert!(
            !ready(table, true, false, &side_active, &waiting, &due),
            "lanes full"
        );
        assert!(
            !ready(table, false, true, &side_active, &waiting, &due),
            "no optional capacity"
        );
        waiting.insert(table);
        assert!(
            ready(table, false, true, &side_active, &waiting, &due),
            "hard pressure"
        );
        due.insert(table, now + OPTIONAL_MAINTENANCE_DELAY);
        assert!(
            !ready(table, false, true, &side_active, &waiting, &due),
            "declined probe waits"
        );
        due.insert(table, now);
        side_active.insert(table);
        assert!(
            !ready(table, true, true, &side_active, &waiting, &due),
            "one side build"
        );
    }

    #[test]
    fn warning_suppresses_optional_work_until_positive_recovery() {
        let mut admission = MaintenanceAdmission::default();
        let health = WalPressure {
            retained_bytes: 600 << 20,
            journal_bytes: 0,
            safe_wal_bytes: Some(1400 << 20),
            slot_lost: false,
        }
        .health(512 << 20, 2 << 30, 8 << 30);
        admission.observe(health.into());

        // A source warning protects capacity even before the server reaches its
        // hard limit, including when maintenance shares a single table actor.
        assert!(!admission.optional_allowed(4, 4, true));
        assert!(!admission.optional_allowed(1, 1, true));
        for health in [
            SourceHealthStatus::AtRisk,
            SourceHealthStatus::Unavailable,
            SourceHealthStatus::Unknown,
        ] {
            admission.observe(health);
            assert!(!admission.optional_allowed(4, 4, false));
        }
        admission.observe(SourceHealthStatus::Healthy);
        assert!(admission.optional_allowed(4, 4, false));
        assert!(admission.optional_allowed(1, 1, true));
    }

    #[test]
    fn periodic_work_can_use_a_free_lane_beside_running_cdc_without_admitting_builds() {
        let mut admission = MaintenanceAdmission::default();
        // Two hot tables need not finish at the same instant for bounded GC
        // to run. The remaining CDC actor keeps making source progress.
        assert!(admission.periodic_allowed(2, 1, true, true));
        assert!(!admission.optional_allowed(2, 1, true));
        // A build occupying the other lane is not CDC progress: preserve the
        // last free slot for queued source work in that case.
        assert!(!admission.periodic_allowed(2, 1, true, false));
        assert!(!admission.periodic_allowed(2, 0, true, true));
        assert!(admission.periodic_allowed(1, 1, true, false));
        admission.observe(SourceHealthStatus::Warning);
        assert!(!admission.periodic_allowed(2, 1, true, true));
        admission.observe(SourceHealthStatus::Healthy);
        assert!(admission.periodic_allowed(2, 1, true, true));
    }

    #[test]
    fn a_periodic_visit_that_only_recovers_keeps_later_periodic_visits_running() {
        let start = Instant::now();
        let (recovered, quiet) = (TableId(1), TableId(2));
        let mut due =
            BTreeMap::from([(recovered, start), (quiet, start + Duration::from_secs(60))]);
        let mut active = false;
        let admit = |due: &mut BTreeMap<_, _>, active: &mut bool, now| {
            let table = next_periodic_visit(due, *active, now, |_| true)?;
            *active = true;
            due.remove(&table);
            Some(table)
        };

        // The visit finds an unfinished ingest operation and only recovers it.
        assert_eq!(admit(&mut due, &mut active, start), Some(recovered));
        assert_eq!(
            next_periodic_visit(&due, active, start + Duration::from_secs(60), |_| true),
            None
        );
        finish_periodic_visit(
            recovered,
            &TableOutcome::Recovered,
            &mut active,
            &mut due,
            start,
        );
        assert!(!active);

        // Its maintenance still runs, and so do later visits to other tables.
        let retry = start + OPTIONAL_MAINTENANCE_DELAY;
        assert_eq!(admit(&mut due, &mut active, retry), Some(recovered));
        let complete = TableOutcome::PeriodicComplete { next_due: None };
        finish_periodic_visit(recovered, &complete, &mut active, &mut due, retry);
        let later = start + Duration::from_secs(60);
        assert_eq!(admit(&mut due, &mut active, later), Some(quiet));
        let continuation = TableOutcome::PeriodicComplete {
            next_due: Some(later),
        };
        finish_periodic_visit(quiet, &continuation, &mut active, &mut due, later);
        assert_eq!(admit(&mut due, &mut active, later), Some(quiet));
        finish_periodic_visit(
            quiet,
            &TableOutcome::Blocked {
                error_code: "catalog_unavailable",
            },
            &mut active,
            &mut due,
            later,
        );
        assert!(!active && due.is_empty());
    }

    #[test]
    fn speculative_work_cannot_take_the_last_lane_during_a_cdc_permit_gap() {
        let admission = MaintenanceAdmission::default();
        let now = Instant::now();
        let mut scheduler = Scheduler::new(10_000, 32 << 20, 1, now).unwrap();
        scheduler.push(
            TableId(1),
            Some(1),
            128,
            Priority::Realtime,
            Duration::from_secs(10),
            now,
        );
        assert_eq!(scheduler.take_ready(now), Some(TableId(1)));
        scheduler.push(
            TableId(2),
            Some(1),
            128,
            Priority::Realtime,
            Duration::from_secs(10),
            now,
        );
        assert!(scheduler.next_deadline().unwrap() > now);

        // One CDC actor is running. Speculative work may use two more lanes,
        // but the next probe must leave room for the queued epoch.
        let mut free_workers = 3;
        while admission.optional_allowed(4, free_workers, true) {
            free_workers -= 1;
        }
        assert_eq!(free_workers, 1);
        assert_eq!(
            scheduler.take_ready(now + Duration::from_secs(1)),
            Some(TableId(2))
        );
        assert!(admission.optional_allowed(4, 1, false));
    }
}

struct CheckpointTask {
    task: tokio::task::JoinHandle<Result<()>>,
    canceled: Arc<AtomicBool>,
}

impl CheckpointTask {
    fn start(config: &Config, control: ControlStore, store: StateStore) -> Self {
        let directory = config.state_dir.join("checkpoints");
        let retain = config.limits.retained_checkpoints;
        let canceled = Arc::new(AtomicBool::new(false));
        let cancellation = canceled.clone();
        let task = tokio::task::spawn_blocking(move || {
            if cancellation.load(Ordering::Acquire) {
                return Ok(());
            }
            std::fs::create_dir_all(&directory)?;
            // Checkpoints are serialized here, so a pending one is left over
            // from an earlier failure; the sweep below removes its files.
            control.forget_pending_checkpoints()?;
            let checkpoint =
                control.checkpoint(&store, directory.join(uuid::Uuid::new_v4().to_string()))?;
            tracing::info!(event = "index_checkpoint_completed", revision = checkpoint.revision,
                path = %checkpoint.path.display(), "row index checkpoint durable");
            let mut checkpoints = control.checkpoints()?;
            checkpoints.sort_by_key(|checkpoint| std::cmp::Reverse(checkpoint.revision));
            for obsolete in checkpoints.into_iter().skip(retain) {
                if cancellation.load(Ordering::Acquire) {
                    break;
                }
                control.forget_checkpoint(&obsolete)?;
                // A generation restored from replicated authority never had
                // this machine's checkpoint files.
                match std::fs::remove_dir_all(&obsolete.path) {
                    Err(error) if error.kind() != std::io::ErrorKind::NotFound => {
                        return Err(error.into());
                    }
                    _ => {}
                }
            }
            remove_unregistered_checkpoints(&control, &directory, &cancellation)?;
            if !cancellation.load(Ordering::Acquire) {
                crate::durability::replicate_index_checkpoint(&control, &checkpoint);
            }
            Ok(())
        });
        Self { task, canceled }
    }
}

// A crash can leave files before checkpoint registration or after forgetting it.
// RocksDB stages checkpoints at <UUID>.tmp before renaming them into place.
// Only the serialized checkpoint task sweeps its own UUID-named directories;
// registered checkpoints remain authoritative and are never removed here.
fn remove_unregistered_checkpoints(
    control: &ControlStore,
    directory: &std::path::Path,
    canceled: &AtomicBool,
) -> Result<()> {
    let registered: std::collections::HashSet<_> = control
        .checkpoints()?
        .into_iter()
        .map(|checkpoint| checkpoint.path)
        .collect();
    let directory = std::fs::canonicalize(directory)?;
    for entry in std::fs::read_dir(directory)? {
        if canceled.load(Ordering::Acquire) {
            break;
        }
        let entry = entry?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let checkpoint_name = name.strip_suffix(".tmp").unwrap_or(&name);
        if entry.file_type()?.is_dir()
            && uuid::Uuid::parse_str(checkpoint_name).is_ok()
            && !registered.contains(&entry.path())
        {
            std::fs::remove_dir_all(entry.path())?;
        }
    }
    Ok(())
}

impl Future for CheckpointTask {
    type Output = Result<()>;

    fn poll(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.get_mut().task).poll(cx).map(|result| {
            result
                .context("checkpoint task failed")
                .and_then(|result| result)
        })
    }
}

impl Drop for CheckpointTask {
    fn drop(&mut self) {
        // Abort work still queued in the blocking pool. A checkpoint already
        // writing its durable boundary must finish; skip subsequent cleanup.
        self.canceled.store(true, Ordering::Release);
        self.task.abort();
    }
}

// Once due, build capture or one periodic maintenance visit may precede another
// CDC epoch. Running table actors are never preempted.
const OPTIONAL_MAINTENANCE_DELAY: Duration = Duration::from_secs(1);
const BUILD_MAX_AGE: Duration = Duration::from_secs(30);
// Leave enough of the realtime budget for atomic activation and ledger ACK.
const PREPARATION_STALL_LIMIT: Duration = Duration::from_millis(750);

struct BuildCompletion {
    id: TableId,
    lane: BuildLane,
    path: PathBuf,
    started: Instant,
    result: Result<ReadyCompaction>,
}

struct PreparationCompletion {
    id: TableId,
    lane: BuildLane,
    path: PathBuf,
    started: Instant,
    activation_stall_started: Instant,
    publication_resumed: bool,
    result: Result<PreparationWait>,
}

struct RetirementCompletion {
    id: TableId,
    lane: BuildLane,
    path: PathBuf,
    result: Result<()>,
}

#[cfg(test)]
mod startup_recovery_tests {
    use super::*;
    use flow_coordinator::{AckMode, JournalDurability};
    use flow_model::{
        FileId, JournalChunks, OperationId, PgLsn, PrimaryKey, RowLocation, SourceTransaction,
        TableMutationCount,
    };
    use flow_state_store::{IndexDelta, OperationPhase, PreparedOperation, StateStoreOptions};

    #[test]
    fn checkpoint_rotation_reclaims_crash_orphans_and_preserves_registered_state() {
        let root = tempfile::tempdir().unwrap();
        let directory = root.path().join("checkpoints");
        std::fs::create_dir(&directory).unwrap();
        let control = ControlStore::open(root.path().join("control")).unwrap();
        let store = control
            .initialize_index(root.path().join("index"), StateStoreOptions::default())
            .unwrap();
        let retained = control
            .checkpoint(&store, directory.join(uuid::Uuid::new_v4().to_string()))
            .unwrap();
        let forgotten = control
            .checkpoint(&store, directory.join(uuid::Uuid::new_v4().to_string()))
            .unwrap();
        control.forget_checkpoint(&forgotten).unwrap();
        let unfinished = directory.join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir(&unfinished).unwrap();
        std::fs::write(unfinished.join("CURRENT"), "unfinished").unwrap();
        let staging = directory.join(format!("{}.tmp", uuid::Uuid::new_v4()));
        std::fs::create_dir(&staging).unwrap();
        std::fs::write(staging.join("CURRENT"), "unfinished RocksDB checkpoint").unwrap();
        let operator_files = directory.join("operator-notes.tmp");
        std::fs::create_dir(&operator_files).unwrap();
        remove_unregistered_checkpoints(&control, &directory, &AtomicBool::new(true)).unwrap();
        assert!(forgotten.path.exists() && unfinished.exists() && staging.exists());
        remove_unregistered_checkpoints(&control, &directory, &AtomicBool::new(false)).unwrap();
        assert!(!forgotten.path.exists() && !unfinished.exists() && !staging.exists());
        assert!(retained.path.exists() && operator_files.exists());
        assert_eq!(control.checkpoints().unwrap().len(), 1);
        control
            .restore_checkpoint(
                &retained,
                root.path().join("restored"),
                StateStoreOptions::default(),
            )
            .unwrap();
    }

    #[test]
    fn startup_reconciles_source_progress_before_retiring_applied_state() {
        let directory = tempfile::tempdir().unwrap();
        let control_path = directory.path().join("control");
        let index_path = directory.path().join("index");
        let options = StateStoreOptions {
            apply_batch_rows: 2,
            ..Default::default()
        };
        let source = SourceId("startup-reconciliation".into());
        let published = TableId(7);
        let blocked = TableId(8);
        let end = PgLsn(11);
        let id = OperationId("durable-applied-epoch".into());
        let pending_tables = |ledger: &SourceLedger| {
            [published, blocked]
                .into_iter()
                .filter(|table| {
                    ledger
                        .pending_table_transactions_after(*table, PgLsn(0))
                        .map(|transaction| transaction.unwrap().end_lsn)
                        .eq([end])
                })
                .collect::<Vec<_>>()
        };

        let control = ControlStore::open(&control_path).unwrap();
        let store = control
            .initialize_index(&index_path, options.clone())
            .unwrap();
        let mut ledger = SourceLedger::open(
            store.clone(),
            source.clone(),
            AckMode::Materialized,
            JournalDurability::LocalDisk,
        )
        .unwrap();
        ledger
            .journaled(SourceTransaction {
                source_id: source.clone(),
                xid: 1,
                begin_lsn: PgLsn(9),
                commit_lsn: PgLsn(10),
                end_lsn: end,
                commit_timestamp_micros: 0,
                schema_versions: vec![],
                affected_tables: vec![published, blocked],
                mutation_chunks: JournalChunks::default(),
                table_mutation_counts: Some(vec![
                    TableMutationCount {
                        table_id: published,
                        mutations: 1,
                    },
                    TableMutationCount {
                        table_id: blocked,
                        mutations: 0,
                    },
                ]),
            })
            .unwrap();
        store
            .prepare(
                PreparedOperation {
                    id: id.clone(),
                    table_id: published,
                    kind: OperationKind::Ingest,
                    base_snapshot_id: None,
                    last_lsn: end,
                    schema_version: 1,
                    artifacts: vec!["data.parquet".into()],
                    payload: vec![1],
                },
                [IndexDelta {
                    key: PrimaryKey(vec![1]),
                    expected: None,
                    replacement: Some(RowLocation {
                        data_file_id: FileId("data.parquet".into()),
                        row_position: 0,
                        data_sequence_number: -1,
                        spec_id: 0,
                        partition: vec![],
                        source_commit_lsn: end,
                        row_version: 1,
                        row_fingerprint: [1; 16],
                    }),
                }],
            )
            .unwrap();
        store.mark_committed(&id, 100, 1).unwrap();
        assert!(store.apply_committed(&id).unwrap().complete);
        assert_eq!(store.applied_operations(2).unwrap().len(), 1);
        assert_eq!(
            control.operation(&id).unwrap().unwrap().phase,
            OperationPhase::Applied
        );
        drop(ledger);
        drop(store);
        drop(control);

        let control = ControlStore::open(&control_path).unwrap();
        let active = control.active_generation().unwrap().unwrap();
        let store =
            StateStore::open_with_control(&active.path, options.clone(), control.clone()).unwrap();
        let mut ledger = SourceLedger::open(
            store.clone(),
            source.clone(),
            AckMode::Materialized,
            JournalDurability::LocalDisk,
        )
        .unwrap();
        assert_eq!(ledger.acknowledgement(), PgLsn(0));
        assert_eq!(reconcile_source_progress(&store, &mut ledger).unwrap(), 1);
        assert_eq!(ledger.acknowledgement(), PgLsn(0));
        assert_eq!(pending_tables(&ledger), [blocked]);
        assert!(store.operation(&id).unwrap().is_none());
        assert!(control.operation(&id).unwrap().is_none());
        assert_eq!(
            control.table_state(&published).unwrap(),
            Some(store.table_state(&published).unwrap())
        );
        drop(ledger);
        drop(store);
        drop(control);

        // A second process sees the ledger's per-table completion even though
        // its global acknowledgement was held back by another affected table.
        let control = ControlStore::open(&control_path).unwrap();
        let active = control.active_generation().unwrap().unwrap();
        let store = StateStore::open_with_control(&active.path, options, control.clone()).unwrap();
        let mut ledger = SourceLedger::open(
            store.clone(),
            source,
            AckMode::Materialized,
            JournalDurability::LocalDisk,
        )
        .unwrap();
        assert_eq!(pending_tables(&ledger), [blocked]);
        assert!(store.applied_operations(2).unwrap().is_empty());
        assert_eq!(
            control.table_state(&published).unwrap(),
            Some(store.table_state(&published).unwrap())
        );

        store.complete_noop(&blocked, end, 1).unwrap();
        ledger.reconcile_table_progress().unwrap();
        assert_eq!(ledger.acknowledgement(), end);
        assert_eq!(ledger.pending_count(), 0);
    }

    #[tokio::test]
    async fn scratch_cleanup_runs_off_the_scheduler_and_tolerates_failures() {
        let root = tempfile::tempdir().unwrap();
        let scratch = root.path().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir(&scratch).unwrap();
        std::fs::write(scratch.join("CURRENT"), "scratch").unwrap();
        remove_scratch(scratch.clone()).await.unwrap();
        assert!(!scratch.exists());
        // Missing or unremovable scratch is logged, never fatal.
        remove_scratch(scratch).await.unwrap();
        let file = root.path().join("not-a-directory");
        std::fs::write(&file, "").unwrap();
        remove_scratch(file.clone()).await.unwrap();
        assert!(file.exists());
    }

    #[test]
    fn applied_operations_rescan_only_after_invalidation() {
        let root = tempfile::tempdir().unwrap();
        let control = ControlStore::open(root.path().join("control")).unwrap();
        let store = control
            .initialize_index(root.path().join("index"), StateStoreOptions::default())
            .unwrap();
        let mut applied = AppliedOperations::new(4);
        assert!(applied.get(&store).unwrap().is_empty());
        let id = OperationId("applied-epoch".into());
        store
            .prepare(
                PreparedOperation {
                    id: id.clone(),
                    table_id: TableId(3),
                    kind: OperationKind::Ingest,
                    base_snapshot_id: None,
                    last_lsn: PgLsn(30),
                    schema_version: 1,
                    artifacts: vec![],
                    payload: vec![],
                },
                [],
            )
            .unwrap();
        store.mark_committed(&id, 100, 1).unwrap();
        assert!(store.apply_committed(&id).unwrap().complete);
        // A table actor applied it; its completion invalidates the cache.
        assert!(applied.get(&store).unwrap().is_empty());
        applied.invalidate();
        let operations = applied.get(&store).unwrap();
        assert_eq!(operations.len(), 1);
        assert_eq!(
            (
                &operations[0].id,
                operations[0].table_id,
                operations[0].last_lsn
            ),
            (&id, TableId(3), PgLsn(30))
        );
        store.forget_applied(&id).unwrap();
        applied.invalidate();
        assert!(applied.get(&store).unwrap().is_empty());
    }

    fn dropped_table_fixture() -> (
        tempfile::TempDir,
        StateStore,
        SourceLedger,
        BlockedTables,
        impl Fn(u64, &[TableId]) -> SourceTransaction,
    ) {
        let root = tempfile::tempdir().unwrap();
        let control = ControlStore::open(root.path().join("control")).unwrap();
        let store = control
            .initialize_index(
                root.path().join("index"),
                StateStoreOptions {
                    apply_batch_rows: 2,
                    ..Default::default()
                },
            )
            .unwrap();
        let source = SourceId("dropped-table".into());
        let ledger = SourceLedger::open(
            store.clone(),
            source.clone(),
            AckMode::Materialized,
            JournalDurability::LocalDisk,
        )
        .unwrap();
        let mut blocked = BlockedTables::load(&store, &source).unwrap();
        blocked
            .record(TableId(8), PUBLICATION_CHANGED, None)
            .unwrap();
        let transaction = move |end: u64, tables: &[TableId]| SourceTransaction {
            source_id: source.clone(),
            xid: end as u32,
            begin_lsn: PgLsn(end - 2),
            commit_lsn: PgLsn(end - 1),
            end_lsn: PgLsn(end),
            commit_timestamp_micros: 0,
            schema_versions: vec![],
            affected_tables: tables.to_vec(),
            mutation_chunks: JournalChunks::default(),
            table_mutation_counts: Some(
                tables
                    .iter()
                    .map(|table_id| TableMutationCount {
                        table_id: *table_id,
                        mutations: 0,
                    })
                    .collect(),
            ),
        };
        (root, store, ledger, blocked, transaction)
    }

    /// A table the publication stopped covering never holds acknowledgement:
    /// its already-journaled share completes at its unchanged snapshot, one
    /// bounded page per tick.
    #[test]
    fn dropped_table_transactions_stop_holding_the_acknowledgement_frontier() {
        let (_root, store, mut ledger, mut blocked, transaction) = dropped_table_fixture();
        let (healthy, dropped) = (TableId(7), TableId(8));
        ledger
            .journaled_batch(&[
                transaction(10, &[healthy, dropped]),
                transaction(20, &[dropped]),
            ])
            .unwrap();
        ledger
            .journaled_batch(&[transaction(30, &[dropped]), transaction(40, &[healthy])])
            .unwrap();
        ledger
            .table_materialized_batch(&[PgLsn(10), PgLsn(40)], healthy, 5)
            .unwrap();
        ledger.drain_completed_prefix().unwrap();
        assert_eq!(ledger.watermarks().materialized_lsn, PgLsn(0));

        // The batch capacity is two: one tick settles one page.
        settle_resync_table(&mut ledger, &store, &mut blocked, dropped).unwrap();
        ledger.drain_completed_prefix().unwrap();
        assert_eq!(ledger.watermarks().materialized_lsn, PgLsn(20));
        settle_resync_table(&mut ledger, &store, &mut blocked, dropped).unwrap();
        ledger.drain_completed_prefix().unwrap();
        assert_eq!(ledger.watermarks().materialized_lsn, PgLsn(40));
        assert_eq!(ledger.pending_count(), 0);
        settle_resync_table(&mut ledger, &store, &mut blocked, dropped).unwrap();
    }

    /// A run admitted before the latch may still commit its transactions at a
    /// new snapshot. Settling first would make that completion a replay
    /// conflict that stops the daemon, so only a table no run owns settles.
    #[test]
    fn settling_a_dropped_table_waits_for_its_in_flight_run() {
        let (_root, store, mut ledger, mut blocked, transaction) = dropped_table_fixture();
        let dropped = TableId(8);
        ledger
            .journaled_batch(&[transaction(10, &[dropped])])
            .unwrap();
        // While the run owns the table it is never settled; the run commits
        // snapshot 9 and completes normally.
        ledger
            .table_materialized_batch(&[PgLsn(10)], dropped, 9)
            .unwrap();
        // A completed publication does not clear the resync-only block.
        blocked.clear(dropped).unwrap();
        assert_eq!(
            blocked.get(dropped).unwrap().error_code,
            PUBLICATION_CHANGED
        );
        settle_resync_table(&mut ledger, &store, &mut blocked, dropped).unwrap();
        ledger.drain_completed_prefix().unwrap();
        assert_eq!(ledger.watermarks().materialized_lsn, PgLsn(10));

        // The race this avoids: behind an incomplete earlier transaction,
        // completing at the old snapshot first makes the run's completion fail.
        let (_root, _store, mut ledger, _blocked, transaction) = dropped_table_fixture();
        ledger
            .journaled_batch(&[transaction(5, &[TableId(7)]), transaction(10, &[dropped])])
            .unwrap();
        ledger
            .table_materialized_batch(&[PgLsn(10)], dropped, 0)
            .unwrap();
        let error = ledger
            .table_materialized_batch(&[PgLsn(10)], dropped, 9)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("table publication changed on replay")
        );
    }

    /// An unfinished operation is settled by a recovery-only attempt; its
    /// transactions do not complete at the old snapshot meanwhile.
    #[test]
    fn a_prepared_operation_on_a_dropped_table_schedules_recovery() {
        let (_root, store, mut ledger, mut blocked, transaction) = dropped_table_fixture();
        let dropped = TableId(8);
        ledger
            .journaled_batch(&[transaction(10, &[dropped])])
            .unwrap();
        let id = OperationId("prepared-before-latch".into());
        store
            .begin_prepare(PreparedOperation {
                id: id.clone(),
                table_id: dropped,
                kind: OperationKind::Ingest,
                base_snapshot_id: None,
                last_lsn: PgLsn(10),
                schema_version: 1,
                artifacts: vec![],
                payload: vec![],
            })
            .unwrap();
        assert_eq!(blocked.deadline_for(dropped), None);
        settle_resync_table(&mut ledger, &store, &mut blocked, dropped).unwrap();
        assert!(
            blocked.deadline_for(dropped).is_some(),
            "recovery-only attempt admitted"
        );
        assert_eq!(ledger.pending_count(), 1);
        // A transient recovery failure keeps the code and retries later.
        blocked
            .record(dropped, "catalog_unavailable", Some(id.clone()))
            .unwrap();
        assert_eq!(
            blocked.get(dropped).unwrap().error_code,
            PUBLICATION_CHANGED
        );
        assert!(blocked.deadline_for(dropped).is_some());
        // Once the attempt discards the building operation, the rest settles.
        store.discard_uncommitted(&id).unwrap();
        blocked.record(dropped, PUBLICATION_CHANGED, None).unwrap();
        assert_eq!(blocked.deadline_for(dropped), None);
        settle_resync_table(&mut ledger, &store, &mut blocked, dropped).unwrap();
        ledger.drain_completed_prefix().unwrap();
        assert_eq!(ledger.watermarks().materialized_lsn, PgLsn(10));
    }

    /// Finished compaction candidates for a table that will never publish
    /// again are retired; a still-running build is left to complete first.
    /// Neither holds the acknowledgement frontier.
    #[test]
    fn a_ready_build_on_a_dropped_table_is_retired_and_the_watermark_advances() {
        let (_root, store, mut ledger, mut blocked, transaction) = dropped_table_fixture();
        let (healthy, dropped, running) = (TableId(7), TableId(8), TableId(9));
        ledger
            .journaled_batch(&[transaction(10, &[dropped]), transaction(20, &[healthy])])
            .unwrap();
        ledger
            .table_materialized_batch(&[PgLsn(20)], healthy, 5)
            .unwrap();
        // The dropped table has a finished main build and a prepared side
        // build; the running table's main preparation is still in flight.
        let mut ready_builds = BTreeMap::from([((dropped, BuildLane::Main), "built")]);
        let mut ready_preparations = BTreeMap::from([(dropped, "prepared")]);
        let mut preparing = HashMap::from([(dropped, BuildLane::Side), (running, BuildLane::Main)]);
        let mut build_active = HashSet::from([dropped, running]);
        let mut side_active = HashSet::from([dropped]);
        let mut activation_pending = HashSet::from([running, dropped]);
        let mut waiting_for_build = HashSet::from([dropped]);
        let mut retiring_builds = HashSet::new();
        let mut release = |table| {
            release_blocked_candidates(
                table,
                &mut ready_builds,
                &mut ready_preparations,
                &mut preparing,
                &mut build_active,
                &mut side_active,
                &mut activation_pending,
                &mut waiting_for_build,
                &mut retiring_builds,
            )
            .into_iter()
            .map(|(lane, released)| match released {
                Released::Build(build) => (lane, build),
                Released::Preparation(prepared) => (lane, prepared),
            })
            .collect::<Vec<_>>()
        };
        assert_eq!(
            release(dropped),
            [(BuildLane::Main, "built"), (BuildLane::Side, "prepared")]
        );
        // Still running: nothing to retire yet, and its state stays owned.
        assert!(release(running).is_empty());
        assert!(build_active.contains(&running) && activation_pending.contains(&running));
        assert_eq!(preparing, HashMap::from([(running, BuildLane::Main)]));
        assert!(!build_active.contains(&dropped) && !side_active.contains(&dropped));
        assert!(!waiting_for_build.contains(&dropped) && !activation_pending.contains(&dropped));
        assert_eq!(
            retiring_builds,
            HashSet::from([(dropped, BuildLane::Main), (dropped, BuildLane::Side)])
        );
        assert!(ready_builds.is_empty() && ready_preparations.is_empty());

        // Only a run owns the table's ledger share, so settling proceeds.
        while settle_resync_table(&mut ledger, &store, &mut blocked, dropped).unwrap() {}
        ledger.drain_completed_prefix().unwrap();
        assert_eq!(ledger.watermarks().materialized_lsn, PgLsn(20));
    }
}

#[cfg(test)]
#[path = "publication_live_tests.rs"]
mod publication_live_tests;

#[cfg(test)]
#[path = "storage_guard_live_tests.rs"]
mod storage_guard_live_tests;
