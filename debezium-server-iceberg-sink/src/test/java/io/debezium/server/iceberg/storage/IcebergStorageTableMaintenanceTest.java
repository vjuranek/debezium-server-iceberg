/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.storage;

import static org.apache.iceberg.TableProperties.GC_ENABLED;
import static org.apache.iceberg.TableProperties.MAX_SNAPSHOT_AGE_MS;
import static org.apache.iceberg.TableProperties.METADATA_DELETE_AFTER_COMMIT_ENABLED;
import static org.apache.iceberg.TableProperties.METADATA_PREVIOUS_VERSIONS_MAX;
import static org.apache.iceberg.TableProperties.MIN_SNAPSHOTS_TO_KEEP;
import static org.apache.iceberg.types.Types.NestedField.required;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.debezium.server.iceberg.IcebergUtil;
import io.debezium.server.iceberg.tableoperator.UnpartitionedAppendWriter;
import java.io.IOException;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.OverwriteFiles;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.exceptions.NotFoundException;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.WriteResult;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors;
import org.apache.iceberg.types.Types;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestInfo;

/**
 * Unit tests for the expiry of Debezium-owned storage tables.
 *
 * <p>Uses {@link InMemoryCatalog}, which keeps files in a process-wide static map rather than on
 * disk, so every test gets a uniquely named table to avoid aliasing another one.
 */
class IcebergStorageTableMaintenanceTest {

  private static final Schema SCHEMA =
      new Schema(
          required(1, "id", Types.StringType.get()),
          required(2, "payload", Types.StringType.get()));

  private InMemoryCatalog catalog;
  private Table table;
  private String tableName;

  @BeforeEach
  void setUp(TestInfo testInfo) {
    String unique = testInfo.getTestMethod().orElseThrow().getName() + "_" + UUID.randomUUID();
    catalog = new InMemoryCatalog();
    catalog.initialize("test", Map.of("warehouse", "memory://" + unique));
    catalog.createNamespace(Namespace.of("db"));
    tableName = "db.t_" + unique.replace('-', '_');
    table = catalog.createTable(TableIdentifier.of("db", "t_" + unique.replace('-', '_')), SCHEMA);
  }

  @AfterEach
  void tearDown() throws IOException {
    catalog.close();
  }

  private IcebergStorageTableMaintenance maintenance(
      boolean enabled, int retainLast, int intervalCommits) {
    ExecutorService direct = MoreExecutors.newDirectExecutorService();
    return new IcebergStorageTableMaintenance(
        table, tableName, enabled, retainLast, intervalCommits, direct);
  }

  private WriteResult writeOneRow() throws IOException {
    Record row =
        GenericRecord.create(SCHEMA).copy("id", UUID.randomUUID().toString(), "payload", "x");
    FileFormat format = IcebergUtil.getTableFileFormat(table);
    try (BaseTaskWriter<Record> writer =
        new UnpartitionedAppendWriter(
            table.spec(),
            format,
            IcebergUtil.getTableWriterFactory(table),
            IcebergUtil.getTableOutputFileFactory(table, format),
            table.io(),
            Long.MAX_VALUE)) {
      writer.write(row);
      writer.close();
      return writer.complete();
    }
  }

  /** Appends one row, producing one snapshot. Models the schema history table. */
  private void commitOnce() throws IOException {
    WriteResult files = writeOneRow();
    AppendFiles append = table.newAppend();
    for (DataFile f : files.dataFiles()) {
      append.appendFile(f);
    }
    append.commit();
    table.refresh();
  }

  /**
   * Replaces the whole table contents, producing one snapshot which supersedes the previous data
   * file. Models {@code IcebergOffsetBackingStore.save}.
   */
  private void overwriteOnce() throws IOException {
    WriteResult files = writeOneRow();
    OverwriteFiles overwrite = table.newOverwrite();
    overwrite.overwriteByRowFilter(Expressions.alwaysTrue());
    for (DataFile f : files.dataFiles()) {
      overwrite.addFile(f);
    }
    overwrite.commit();
    table.refresh();
  }

  private int snapshotCount() {
    table.refresh();
    int n = 0;
    for (Snapshot ignored : table.snapshots()) {
      n++;
    }
    return n;
  }

  /**
   * Whether the file is still on storage. {@code InMemoryFileIO} throws instead of handing back an
   * {@code InputFile} whose {@code exists()} is false, so both outcomes have to be handled.
   */
  private boolean fileExists(String path) {
    try {
      return table.io().newInputFile(path).exists();
    } catch (NotFoundException e) {
      return false;
    }
  }

  /** Data files reachable from the current snapshot. */
  private Set<String> liveDataFilePaths() throws IOException {
    table.refresh();
    Set<String> paths = new HashSet<>();
    try (CloseableIterable<FileScanTask> tasks = table.newScan().planFiles()) {
      tasks.forEach(t -> paths.add(t.file().location()));
    }
    return paths;
  }

  /** Every data file ever added, whether still reachable or not. */
  private Set<String> allEverWrittenDataFilePaths() {
    table.refresh();
    Set<String> paths = new HashSet<>();
    for (Snapshot s : table.snapshots()) {
      s.addedDataFiles(table.io()).forEach(f -> paths.add(f.location()));
    }
    return paths;
  }

  @Test
  void disabledMaintenanceLeavesEverySnapshotInPlace() throws Exception {
    try (IcebergStorageTableMaintenance m = maintenance(false, 5, 10)) {
      m.start();
      for (int i = 0; i < 20; i++) {
        commitOnce();
        m.commitHappened();
      }
    }
    assertEquals(20, snapshotCount(), "disabled maintenance must not expire anything");
    assertFalse(
        table.properties().containsKey(METADATA_DELETE_AFTER_COMMIT_ENABLED),
        "disabled maintenance must not touch table properties");
  }

  @Test
  void expiryBoundsSnapshotCount() throws Exception {
    int retainLast = 5;
    try (IcebergStorageTableMaintenance m = maintenance(true, retainLast, 10)) {
      m.start();
      for (int i = 0; i < 100; i++) {
        commitOnce();
        m.commitHappened();
      }
      // the last interval may not have elapsed, so settle deterministically
      m.expireNow();
    }
    assertEquals(retainLast, snapshotCount(), "expiry must cap the snapshot count");
  }

  /**
   * The offset store overwrites the whole table on every flush, so all but the newest data file is
   * dead weight held alive only by old snapshots. Expiring those snapshots must reclaim the
   * storage, not merely trim the snapshot list.
   */
  @Test
  void expiryDeletesSupersededDataFilesOfAnOverwritingTable() throws Exception {
    for (int i = 0; i < 10; i++) {
      overwriteOnce();
    }
    Set<String> everWritten = allEverWrittenDataFilePaths();
    assertEquals(10, everWritten.size(), "each overwrite should write one data file");
    assertEquals(1, liveDataFilePaths().size(), "an overwriting table keeps one live data file");

    try (IcebergStorageTableMaintenance m = maintenance(true, 2, 1000)) {
      m.start();
      m.expireNow();
    }

    // A file is reclaimable only once no retained snapshot can still read it, so the retained
    // snapshots (not just the current one) define what must survive.
    Set<String> reachable = reachableFromAnySnapshot();
    assertEquals(2, snapshotCount(), "two snapshots were retained");
    assertEquals(2, reachable.size(), "one live data file per retained snapshot");

    for (String path : reachable) {
      assertTrue(fileExists(path), "data file of a retained snapshot must survive: " + path);
    }

    // Iceberg's incremental cleanup defers a file whose removal was recorded by a snapshot which
    // is itself retained, so it is reclaimed one expiry run later. That costs one extra file at
    // steady state; what matters is that the total stays bounded instead of growing per flush.
    long surviving = everWritten.stream().filter(this::fileExists).count();
    assertTrue(
        surviving <= 2 + 1,
        "expiry must reclaim all but the retained data files, " + surviving + " survived of 10");
  }

  /** Data files readable from any snapshot still present on the table. */
  private Set<String> reachableFromAnySnapshot() throws IOException {
    table.refresh();
    Set<String> paths = new HashSet<>();
    for (Snapshot s : table.snapshots()) {
      try (CloseableIterable<FileScanTask> tasks =
          table.newScan().useSnapshot(s.snapshotId()).planFiles()) {
        tasks.forEach(t -> paths.add(t.file().location()));
      }
    }
    return paths;
  }

  /**
   * The schema history table only appends, so every data file stays reachable. Expiry must reclaim
   * manifests and snapshots there without ever dropping a history record.
   */
  @Test
  void expiryKeepsEveryDataFileOfAnAppendingTable() throws Exception {
    for (int i = 0; i < 10; i++) {
      commitOnce();
    }
    Set<String> everWritten = allEverWrittenDataFilePaths();
    assertEquals(10, everWritten.size());

    try (IcebergStorageTableMaintenance m = maintenance(true, 2, 1000)) {
      m.start();
      m.expireNow();
    }

    assertEquals(2, snapshotCount(), "snapshots are still capped");
    assertEquals(
        10,
        liveDataFilePaths().size(),
        "appended data files must all remain reachable after expiry");
    for (String path : everWritten) {
      assertTrue(fileExists(path), "expiry must not delete an appended data file: " + path);
    }
  }

  @Test
  void tablePropertiesAreAppliedOnceAndCommitNothingOnRestart() throws Exception {
    try (IcebergStorageTableMaintenance m = maintenance(true, 7, 1000)) {
      m.start();
    }
    Map<String, String> props = table.properties();
    assertEquals("true", props.get(METADATA_DELETE_AFTER_COMMIT_ENABLED));
    assertEquals("10", props.get(METADATA_PREVIOUS_VERSIONS_MAX));
    assertEquals("7", props.get(MIN_SNAPSHOTS_TO_KEEP));
    assertEquals(String.valueOf(60 * 60 * 1000), props.get(MAX_SNAPSHOT_AGE_MS));

    commitOnce();
    int snapshotsBefore = snapshotCount();
    try (IcebergStorageTableMaintenance m = maintenance(true, 7, 1000)) {
      m.start();
    }
    assertEquals(
        snapshotsBefore,
        snapshotCount(),
        "re-applying unchanged properties must not create a snapshot");
  }

  /**
   * Iceberg refuses to expire when gc.enabled is false. That must degrade to a log line, not an
   * exception reaching the caller, or a stray table setting would stop the connector.
   */
  @Test
  void expiryFailureIsSwallowed() throws Exception {
    table.updateProperties().set(GC_ENABLED, "false").commit();
    for (int i = 0; i < 5; i++) {
      commitOnce();
    }
    int before = snapshotCount();

    try (IcebergStorageTableMaintenance m = maintenance(true, 1, 1)) {
      m.start();
      for (int i = 0; i < 5; i++) {
        commitOnce();
        m.commitHappened();
      }
      m.expireNow();
    }

    assertEquals(before + 5, snapshotCount(), "nothing expires when gc is disabled");
  }
}
