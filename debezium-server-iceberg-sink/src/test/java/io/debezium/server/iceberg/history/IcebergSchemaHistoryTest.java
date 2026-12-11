/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.history;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.debezium.config.Configuration;
import io.debezium.relational.history.HistoryRecordComparator;
import io.debezium.relational.history.SchemaHistoryListener;
import io.debezium.server.iceberg.storage.IcebergStorageTableMaintenance;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IcebergSchemaHistoryTest {

  @TempDir Path warehouse;

  private IcebergSchemaHistory start(boolean synchronousExpiry, int retainLast) {
    IcebergSchemaHistory history = new IcebergSchemaHistory();
    history.configure(
        Configuration.from(
            Map.of(
                "schema.history.internal.iceberg.catalog-impl", InMemoryCatalog.class.getName(),
                "schema.history.internal.iceberg.warehouse", warehouse.toString())),
        HistoryRecordComparator.INSTANCE,
        SchemaHistoryListener.NOOP,
        false);
    history.start();
    if (synchronousExpiry) {
      history.maintenance.close();
      history.maintenance =
          new IcebergStorageTableMaintenance(
              history.historyTable(),
              history.getTableFullName(),
              true,
              retainLast,
              1,
              MoreExecutors.newDirectExecutorService());
      history.maintenance.start();
    }
    return history;
  }

  private static void recordDdl(IcebergSchemaHistory history, int i) {
    history.record(
        Map.of("server", "test"), Map.of("pos", i), "testdb", "CREATE TABLE t" + i + " (id int);");
  }

  private static int snapshotCount(Table table) {
    table.refresh();
    int n = 0;
    for (Snapshot ignored : table.snapshots()) {
      n++;
    }
    return n;
  }

  private static List<String> recover(IcebergSchemaHistory history) {
    List<String> ddls = new ArrayList<>();
    history.recoverRecords(r -> ddls.add(r.document().getString("ddl")));
    return ddls;
  }

  /** Expiry is opt-in here too. */
  @Test
  void keepsEverySnapshotWhenExpiryIsNotEnabled() {
    IcebergSchemaHistory history = start(false, 0);
    try {
      for (int i = 0; i < 10; i++) {
        recordDdl(history, i);
      }
      assertEquals(10, snapshotCount(history.historyTable()));
      assertEquals(10, recover(history).size());
    } finally {
      history.stop();
    }
  }

  /**
   * The history table only ever appends, so expiring its snapshots must bound the metadata without
   * costing a single DDL record — losing one would corrupt the connector's view of the schema.
   */
  @Test
  void expiryBoundsSnapshotsWithoutLosingHistory() {
    int retainLast = 3;
    IcebergSchemaHistory history = start(true, retainLast);
    try {
      for (int i = 0; i < 30; i++) {
        recordDdl(history, i);
      }
      Table table = history.historyTable();
      assertTrue(
          snapshotCount(table) <= retainLast + 1,
          "expiry must bound the snapshot count, found " + snapshotCount(table));

      List<String> ddls = recover(history);
      assertEquals(30, ddls.size(), "every DDL record must survive snapshot expiry");
      for (int i = 0; i < 30; i++) {
        assertTrue(ddls.contains("CREATE TABLE t" + i + " (id int);"), "missing DDL record " + i);
      }
    } finally {
      history.stop();
    }
  }
}
