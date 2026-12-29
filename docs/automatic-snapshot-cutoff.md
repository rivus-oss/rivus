# Automatic snapshot cutoffs

MySQL tables that are archived regularly can contain a large recent block and
small groups of old rows. `snapshot_cutoff` detects a candidate monthly boundary
from row counts. Configure it once on the source; Rivus generates matching
source snapshot and Iceberg replacement filters for each selected table.

```yaml
source:
  type: mysql
  config:
    # Connection and table selection omitted here.
    table_configs:
      asmat_*.tbl_reservasi:
        snapshot_cutoff:
          column: TglBerangkat
          min_month_rows: 10000
          min_growth_ratio: 10
          lookback_months: 24
          query_timeout_seconds: 30
      asmat_*.tbl_transaksi_addon:
        snapshot_cutoff:
          column: WaktuTransaksi
sink:
  type: iceberg_native
  config:
    # Catalog and object-storage settings omitted here.
    snapshot_write_mode: auto-cutoff-v1
    snapshot_replace_delete_executor: trino
    trino_delete:
      uri: "${TRINO_URI}"
      catalog: asmat
      user: rivus
```

The four numeric settings above show the defaults. Lower `min_month_rows` for
smaller tables. `min_growth_ratio` must be greater than 1. `lookback_months`
accepts 1–120; the per-table query timeout accepts 1–600 seconds.

Remove the manual source `filter` and matching sink `snapshot_replace_filters`
entries for automatic tables. Keep manual filters for other tables if needed.
Automatic tables must use a real `DATE`, `DATETIME` or `TIMESTAMP` column. The count-based rule requires range replacement and an Iceberg sink.
The implementation uses the existing Trino range-replacement path. The versioned
`auto-cutoff-v1` mode requires this worker version: older workers reject it instead
of silently ignoring the new source settings. The sink factory translates it to
`auto` only after the source has durably resolved the predicates. Upgrade workers
before submitting the updated configuration.

## Detection rule

1. Read the current month from MySQL. Count rows by month through the current
   month, including older and zero-date/NULL groups. Far-future dates cannot
   anchor detection. A date index helps these queries; a timeout fails startup.
2. Require the last **completed** month to have at least `min_month_rows` rows.
   A partial current month cannot determine the boundary.
3. Walk backward over at most `lookback_months` completed months. Choose the
   first month with at least `min_month_rows` rows whose preceding month has
   fewer than that threshold and whose count is at least `min_growth_ratio`
   times the preceding count. An empty preceding month also qualifies.
4. If there is no qualifying boundary, stop before creating the sink or resetting
   any target. Use an explicit pair of filters or adjust the rule after checking
   the counts. There is no fallback to the current month or the oldest date.

For example, 5,268 September rows and 119,928 October rows select October 1 with
the defaults. A source with populated October, November and December months
keeps the earlier qualifying boundary. In January, December is the last
completed month; the search crosses the year boundary normally.

For each table, a result such as `2026-10-01` produces:

```yaml
# Runtime source predicate:
filter: "`TglBerangkat` >= '2026-10-01'"
# Runtime sink replacement predicate:
column: tglberangkat
op: ">="
value: "2026-10-01"
```

Rows on or after the boundary, including future dates, remain in scope. Dates
before it and NULL dates are excluded from the source snapshot. CDC/binlog
streaming keeps its existing behavior; these predicates apply to snapshots.

Counts are a heuristic, not evidence that every older row is invalid or already
archived. A qualifying count jump does not prove that a month contains every
historical row. Use this feature only where that rule matches the archive
process. The count-based rule does not verify backup-table contents. Coordinate snapshots with
the external archive process, which can still move rows during a snapshot.

## Cutoffs from archive tables

Use `auto-cutoff-archive-v1` with an explicit list of backup tables in the
same MySQL schema. List every backup that holds history for the live table.
Use the date column that the archive process uses.

```yaml
source:
  type: mysql
  config:
    # Connection settings omitted here.
    tables: [asmat_demo.tbl_reservasi, asmat_demo.tbl_paket]
    table_configs:
      asmat_demo.tbl_reservasi:
        snapshot_cutoff:
          column: WaktuPesan
          archive_tables: [tbl_reservasi_backup]
          query_timeout_seconds: 90
      asmat_demo.tbl_paket:
        snapshot_cutoff:
          column: TglBerangkat
          archive_tables: [tbl_paket_backup]
sink:
  type: iceberg_native
  config:
    snapshot_write_mode: auto-cutoff-archive-v1
    snapshot_replace_delete_executor: trino
    snapshot_truncate_tables: [asmat_demo.tbl_reservasi, asmat_demo.tbl_paket]
    trino_delete:
      uri: "${TRINO_URI}"
      catalog: asmat
      user: rivus
```

- If every listed backup is empty, Rivus takes a full snapshot of the live
  table. The table must be eligible for truncation and outside
  `snapshot_truncate_exclude_tables`.
- If any listed backup has rows, Rivus checks the live primary key and cutoff
  column. An archived row already present in the live table with the same key
  and date does not extend the boundary. The cutoff is the day after the latest
  dated archive row before the current MySQL date that this check cannot find
  in the live table.
- In a scoped rebuild, archive-only dates on or after the current MySQL date
  are excluded from the bulk Iceberg delete. The snapshot still copies live
  rows on those dates and updates existing Iceberg rows by primary key. An
  append-only snapshot stops if it needs this protection.
- Monthly count thresholds do not apply to archive-based tables. A cutoff can
  fall in the current month. Rivus stops before writing if a listed table is
  missing or unreadable or a populated archive has no usable historical boundary.

For a table with no backup, use the regular full snapshot configuration and
omit `snapshot_cutoff` for that table. Existing count-based tables can share an
archive-mode job by omitting `archive_tables` from their cutoff rules. Upgrade
the master and both worker roles before using the new mode. Run snapshots
outside archive migration windows so the frozen plan and source data describe
the same archive state.

## Saved scope and restarts

Before constructing the sink, Rivus saves **all** selected tables' results in
`job_snapshot_scopes`, keyed by the internal state key and submission ID. It
then reloads the saved plan before applying either filter. Duplicate writers
cannot overwrite the first plan. Split workers save it under their ownership
fence. Ordinary checkpoint resets retain these plans.

Retries, restarts and snapshot-to-CDC handoffs reuse the saved dates without
querying new counts. A new snapshot submission can detect new dates. This does
not continuously move the cutoff while an existing job is streaming.

In split-worker mode, resubmitting a job with automatic cutoffs after a confirmed
binlog purge archives the old checkpoint and starts a new snapshot submission.
An unresolved Iceberg commit still blocks a reset of the target.

Saved plans include a configuration fingerprint. Changed settings or corrupt
plans stop startup instead of silently changing a partially copied snapshot.
Enabling this feature on a job with existing checkpoints or retained commit
intents and no saved scope requires a controlled new snapshot submission; do
not delete checkpoints just to bypass that check. Purged-binlog recovery still
uses the existing [checkpoint recovery](iceberg-checkpoint-recovery.md) process.

Logs and preflight progress show the scoped decision for each table. The plan
records the two monthly counts for count-based cutoffs. For archive-based
tables it records either the last archive date or the full snapshot decision.
Stored job YAML remains unchanged at runtime.
