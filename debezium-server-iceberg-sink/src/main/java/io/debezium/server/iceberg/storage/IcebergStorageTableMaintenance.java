/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.storage;

import static org.apache.iceberg.TableProperties.GC_ENABLED;
import static org.apache.iceberg.TableProperties.GC_ENABLED_DEFAULT;
import static org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS;
import static org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED;
import static org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX;
import static org.apache.iceberg.TableProperties.MIN_SNAPSHOTS_TO_KEEP;

import io.debezium.server.iceberg.IcebergCommitPool;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.ExpireSnapshots;
import org.apache.iceberg.Table;
import org.apache.iceberg.UpdateProperties;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Keeps the metadata of a Debezium-owned Iceberg storage table (offset store, schema history)
 * bounded.
 *
 * <p>Both tables commit on every write — the offset store once per offset flush, which with {@code
 * offset.flush.interval.ms=0} is once per batch. Three things then accumulate: snapshot entries in
 * the current {@code metadata.json}, superseded {@code metadata.json} files, and data/manifest
 * files which are no longer referenced. Iceberg does not clean any of this up on its own: the
 * {@code history.expire.*} table properties are only read by an expire operation when something
 * explicitly runs one.
 *
 * <p>Expiry runs on a dedicated daemon thread rather than the caller's, because the first run after
 * enabling this is typically against a table which has already grown large, and must not block
 * offset flushes or connector startup. Requests are coalesced: one is dropped while a run is in
 * flight. Concurrent commits from the store itself are handled by Iceberg's own commit retry.
 *
 * <p>Failures are logged and swallowed. Maintenance must never be able to break the pipeline.
 */
public class IcebergStorageTableMaintenance implements AutoCloseable {

  /**
   * Snapshot age written to the table for the benefit of external maintenance tools. Our own expiry
   * caps by count instead, see {@link #expireNow()}.
   */
  private static final long MAX_SNAPSHOT_AGE_MS_VALUE = TimeUnit.HOURS.toMillis(1);

  private static final int METADATA_PREVIOUS_VERSIONS_MAX_VALUE = 10;
  private static final Logger LOG = LoggerFactory.getLogger(IcebergStorageTableMaintenance.class);

  private final Table table;
  private final String tableName;
  private final boolean enabled;
  private final int retainLast;
  private final int intervalCommits;
  private final ExecutorService worker;
  private final boolean ownsWorker;
  private final AtomicInteger commitsSinceExpiry = new AtomicInteger();
  private final AtomicBoolean running = new AtomicBoolean();
  private final AtomicBoolean closed = new AtomicBoolean();

  public IcebergStorageTableMaintenance(
      Table table, String tableName, BaseIcebergStorageConfig config) {
    this(
        table,
        tableName,
        config.expireSnapshotsEnabled(),
        config.expireSnapshotsRetainLast(),
        config.expireSnapshotsIntervalCommits(),
        null);
  }

  /**
   * @param worker executor to run expiry on, or {@code null} to create a dedicated daemon thread.
   *     Tests pass a direct executor to make expiry synchronous.
   */
  public IcebergStorageTableMaintenance(
      Table table,
      String tableName,
      boolean enabled,
      int retainLast,
      int intervalCommits,
      ExecutorService worker) {
    this.table = table;
    this.tableName = tableName;
    this.enabled = enabled;
    this.retainLast = retainLast;
    this.intervalCommits = intervalCommits;
    this.ownsWorker = enabled && worker == null;
    // Nothing to run when disabled, so do not hold a thread for it.
    this.worker = !enabled ? null : worker != null ? worker : newWorker(tableName);
  }

  private static ExecutorService newWorker(String tableName) {
    return Executors.newSingleThreadExecutor(
        r -> {
          Thread t = new Thread(r, "debezium-iceberg-maintenance-" + tableName);
          t.setDaemon(true);
          return t;
        });
  }

  /**
   * Applies the table properties and requests a first expiry. Safe to call on a table which already
   * has the properties: nothing is committed when no value changes.
   */
  public void start() {
    if (!enabled) {
      LOG.debug(
          "Snapshot expiry is disabled for {}, its metadata will grow without bound", tableName);
      return;
    }
    LOG.info(
        "Snapshot expiry enabled for {}, retaining {} snapshots every {} commits",
        tableName,
        retainLast,
        intervalCommits);
    applyTableProperties();
    requestExpiry();
  }

  /** Records a commit against the table and triggers expiry once {@code intervalCommits} is hit. */
  public void commitHappened() {
    if (!enabled) {
      return;
    }
    if (commitsSinceExpiry.incrementAndGet() >= intervalCommits) {
      commitsSinceExpiry.set(0);
      requestExpiry();
    }
  }

  private void requestExpiry() {
    if (worker == null || closed.get() || !running.compareAndSet(false, true)) {
      // Already expiring; this request is redundant with the run in flight.
      return;
    }
    try {
      worker.execute(
          () -> {
            try {
              expireNow();
            } finally {
              running.set(false);
            }
          });
    } catch (RejectedExecutionException e) {
      running.set(false);
      LOG.debug("Snapshot expiry for {} was not scheduled, worker is shut down", tableName, e);
    }
  }

  /**
   * Expires all but the {@code retainLast} most recent snapshots, deleting the data, manifest and
   * manifest list files they held.
   *
   * <p>{@code expireOlderThan(now)} combined with {@code retainLast(n)} caps the snapshot count
   * rather than their age: the two are OR'ed by Iceberg, so the newest {@code n} survive and the
   * rest go. Age is the wrong bound here, since a fast pipeline accumulates thousands of snapshots
   * well inside any sensible age window, and an old offset has no value anyway.
   */
  void expireNow() {
    try {
      table.refresh();
      if (!PropertyUtil.propertyAsBoolean(table.properties(), GC_ENABLED, GC_ENABLED_DEFAULT)) {
        // Iceberg would throw ValidationException on every attempt; say so once, clearly.
        LOG.warn(
            "Cannot expire snapshots of {}: {} is false on the table. Its metadata will grow"
                + " without bound until garbage collection is enabled.",
            tableName,
            GC_ENABLED);
        return;
      }

      int before = countSnapshots();
      table
          .expireSnapshots()
          .expireOlderThan(System.currentTimeMillis())
          .retainLast(retainLast)
          .cleanupLevel(ExpireSnapshots.CleanupLevel.ALL)
          // Not IcebergCommitPool.apply: ExpireSnapshots is a PendingUpdate, not a SnapshotUpdate.
          // Its defaults are the shutdown-hook worker pool and a caller-thread delete executor.
          .planWith(IcebergCommitPool.pool())
          .executeDeleteWith(IcebergCommitPool.pool())
          .commit();
      int after = countSnapshots();

      if (before != after) {
        LOG.info("Expired {} snapshots of {}, {} remaining", before - after, tableName, after);
      } else {
        LOG.debug("Nothing to expire on {}, {} snapshots", tableName, after);
      }
    } catch (Exception e) {
      // Never propagate: losing maintenance is survivable, losing the pipeline is not.
      LOG.warn("Failed to expire snapshots of {}, will retry on a later commit", tableName, e);
    }
  }

  private int countSnapshots() {
    int count = 0;
    for (org.apache.iceberg.Snapshot ignored : table.snapshots()) {
      count++;
    }
    return count;
  }

  /**
   * Sets the metadata retention properties, committing only the ones which differ. Done at startup
   * rather than at table creation so that tables which already exist pick them up when this is
   * switched on.
   *
   * <p>The {@code write.metadata.*} pair is applied client side by {@code
   * BaseMetastoreTableOperations}/{@code HadoopTableOperations} only. A REST catalog commits
   * through {@code RESTTableOperations}, which never prunes metadata files, so there they are a
   * no-op and old metadata is the server's business. Snapshot expiry works on every catalog.
   */
  private void applyTableProperties() {
    Map<String, String> wanted = new LinkedHashMap<>();
    wanted.put(METADATA_DELETE_AFTER_COMMIT_ENABLED, "true");
    wanted.put(
        METADATA_PREVIOUS_VERSIONS_MAX, String.valueOf(METADATA_PREVIOUS_VERSIONS_MAX_VALUE));
    wanted.put(MIN_SNAPSHOTS_TO_KEEP, String.valueOf(retainLast));
    wanted.put(MAX_SNAPSHOT_AGE_MS, String.valueOf(MAX_SNAPSHOT_AGE_MS_VALUE));

    try {
      table.refresh();
      Map<String, String> current = table.properties();
      Map<String, String> missing = new LinkedHashMap<>();
      wanted.forEach(
          (key, value) -> {
            if (!value.equals(current.get(key))) {
              missing.put(key, value);
            }
          });
      if (missing.isEmpty()) {
        return;
      }

      UpdateProperties update = table.updateProperties();
      missing.forEach(update::set);
      update.commit();
      LOG.info("Set metadata retention properties {} on {}", missing, tableName);
    } catch (Exception e) {
      LOG.warn(
          "Failed to set metadata retention properties on {}, continuing with snapshot expiry only",
          tableName,
          e);
    }
  }

  @Override
  public void close() {
    if (closed.compareAndSet(false, true) && ownsWorker && worker != null) {
      worker.shutdown();
    }
  }
}
