/*
 *
 *  * Copyright memiiso Authors.
 *  *
 *  * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 *
 */

package io.debezium.server.iceberg.offset;

import static io.debezium.server.iceberg.offset.IcebergOffsetBackingStore.fromByteBuffer;
import static io.debezium.server.iceberg.offset.IcebergOffsetBackingStore.toByteBuffer;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.debezium.server.iceberg.IcebergUtil;
import io.debezium.server.iceberg.storage.IcebergStorageTableMaintenance;
import io.debezium.server.iceberg.tableoperator.UnpartitionedAppendWriter;
import java.nio.ByteBuffer;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import org.apache.iceberg.AppendFiles;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.FileFormat;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.inmemory.InMemoryCatalog;
import org.apache.iceberg.io.BaseTaskWriter;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.MoreExecutors;
import org.apache.kafka.common.config.ConfigDef;
import org.apache.kafka.connect.runtime.WorkerConfig;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class IcebergOffsetBackingStoreTest {

  @TempDir Path warehouse;

  /**
   * On stop, Debezium acknowledges the offsets it reads from the store to the source, e.g. it
   * flushes the Postgres replication slot. Offsets which failed to save must not be served, or the
   * slot gets ahead of the stored offset and the connector can refuse to restart.
   */
  @Test
  void testFailedSaveKeepsServingSavedOffsets() throws Exception {
    AtomicBoolean failSave = new AtomicBoolean();
    IcebergOffsetBackingStore store =
        new IcebergOffsetBackingStore() {
          @Override
          protected void save(Map<String, String> offsets) {
            if (failSave.get()) {
              throw new IllegalStateException("save failed");
            }
            super.save(offsets);
          }
        };
    store.configure(
        new WorkerConfig(
            new ConfigDef(),
            Map.of(
                "offset.storage.iceberg.catalog-impl", InMemoryCatalog.class.getName(),
                "offset.storage.iceberg.warehouse", warehouse.toString())) {});
    store.start();
    try {
      store.set(Map.of(toByteBuffer("key"), toByteBuffer("saved")), null).get();

      failSave.set(true);
      AtomicReference<Throwable> callbackError = new AtomicReference<>();
      Map<ByteBuffer, ByteBuffer> unsaved =
          Map.of(
              toByteBuffer("key"),
              toByteBuffer("unsaved"),
              toByteBuffer("new"),
              toByteBuffer("unsaved"));
      assertThrows(
          ExecutionException.class,
          () -> store.set(unsaved, (error, result) -> callbackError.set(error)).get());
      assertInstanceOf(IllegalStateException.class, callbackError.get());
      assertEquals("saved", get(store, "key"));
      assertNull(get(store, "new"));

      failSave.set(false);
      store.set(Map.of(toByteBuffer("new"), toByteBuffer("saved")), null).get();
      assertEquals("saved", get(store, "key"));
      assertEquals("saved", get(store, "new"));
    } finally {
      store.stop();
    }
  }

  /** The sink must not start expiring anything unless the user asked for it. */
  @Test
  void testSnapshotsAreKeptWhenExpiryIsNotEnabled() throws Exception {
    IcebergOffsetBackingStore store = new IcebergOffsetBackingStore();
    store.configure(workerConfig(Map.of()));
    store.start();
    try {
      for (int i = 0; i < 20; i++) {
        store.set(Map.of(toByteBuffer("key"), toByteBuffer("value" + i)), null).get();
      }
      assertEquals(20, snapshotCount(store), "expiry is opt-in, every snapshot must be kept");
    } finally {
      store.stop();
    }
  }

  /** With expiry enabled the table stops growing, and the offset still survives a restart. */
  @Test
  void testSnapshotsAreExpiredWhenEnabled() throws Exception {
    int retainLast = 3;
    IcebergOffsetBackingStore store =
        synchronousMaintenanceStore(
            Map.of(
                "offset.storage.iceberg.expire-snapshots-enabled", "true",
                "offset.storage.iceberg.expire-snapshots-retain-last", String.valueOf(retainLast),
                "offset.storage.iceberg.expire-snapshots-interval-commits", "5"));
    store.start();
    try {
      for (int i = 0; i < 50; i++) {
        store.set(Map.of(toByteBuffer("key"), toByteBuffer("value" + i)), null).get();
      }
      assertTrue(
          snapshotCount(store) <= retainLast + 1,
          "expiry must bound the snapshot count, found " + snapshotCount(store));
      assertEquals("value49", get(store, "key"));
    } finally {
      store.stop();
    }

    IcebergOffsetBackingStore restarted = restartedStore(store);
    restarted.start();
    try {
      assertEquals("value49", get(restarted, "key"), "expiry must not lose the stored offset");
    } finally {
      restarted.stop();
    }
  }

  /**
   * An overwrite which only half lands leaves more than one row behind. Resuming from the newest is
   * better than refusing to start, which previously left no way out.
   */
  @Test
  void testRecoversWhenTableHoldsMultipleOffsetRows() throws Exception {
    IcebergOffsetBackingStore store = new IcebergOffsetBackingStore();
    store.configure(workerConfig(Map.of()));
    store.start();
    Table table = store.offsetTable();
    try {
      store.set(Map.of(toByteBuffer("key"), toByteBuffer("older")), null).get();
    } finally {
      store.stop();
    }

    // a second row alongside the existing one, as a half-landed overwrite would leave
    appendOffsetRow(
        table, "{\"key\":\"newer\"}", OffsetDateTime.now(ZoneOffset.UTC).plusMinutes(1));

    IcebergOffsetBackingStore restarted = restartedStore(store);
    restarted.start();
    try {
      assertEquals("newer", get(restarted, "key"), "the most recent offset row must win");
    } finally {
      restarted.stop();
    }
  }

  private WorkerConfig workerConfig(Map<String, String> extra) {
    Map<String, String> props = new HashMap<>();
    props.put("offset.storage.iceberg.catalog-impl", InMemoryCatalog.class.getName());
    props.put("offset.storage.iceberg.warehouse", warehouse.toString());
    props.putAll(extra);
    return new WorkerConfig(new ConfigDef(), props) {};
  }

  /**
   * A fresh store reading the table of {@code previous}. An {@link InMemoryCatalog} keeps its table
   * registry per instance, so the catalog has to be carried over for the new store to see anything;
   * HadoopCatalog would do this on disk but its Hadoop UGI does not run on JDK 25.
   */
  private IcebergOffsetBackingStore restartedStore(IcebergOffsetBackingStore previous) {
    IcebergOffsetBackingStore store = new IcebergOffsetBackingStore();
    store.configure(workerConfig(Map.of()));
    store.icebergCatalog = previous.icebergCatalog;
    return store;
  }

  /** A store whose maintenance runs inline, so expiry is deterministic in tests. */
  private IcebergOffsetBackingStore synchronousMaintenanceStore(Map<String, String> extra) {
    IcebergOffsetBackingStore store =
        new IcebergOffsetBackingStore() {
          @Override
          protected IcebergStorageTableMaintenance createMaintenance() {
            return new IcebergStorageTableMaintenance(
                offsetTable(),
                "offset",
                storageConfig.expireSnapshotsEnabled(),
                storageConfig.expireSnapshotsRetainLast(),
                storageConfig.expireSnapshotsIntervalCommits(),
                MoreExecutors.newDirectExecutorService());
          }
        };
    store.configure(workerConfig(extra));
    return store;
  }

  private static int snapshotCount(IcebergOffsetBackingStore store) {
    Table table = store.offsetTable();
    table.refresh();
    int n = 0;
    for (Snapshot ignored : table.snapshots()) {
      n++;
    }
    return n;
  }

  private static void appendOffsetRow(Table table, String offsetJson, OffsetDateTime ts)
      throws Exception {
    Record row =
        GenericRecord.create(IcebergOffsetBackingStore.OFFSET_STORAGE_TABLE_SCHEMA)
            .copy(
                "id", UUID.randomUUID().toString(),
                "offset_data", offsetJson,
                "record_insert_ts", ts);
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
      AppendFiles append = table.newAppend();
      for (DataFile f : writer.complete().dataFiles()) {
        append.appendFile(f);
      }
      append.commit();
    }
  }

  private static String get(IcebergOffsetBackingStore store, String key) throws Exception {
    return fromByteBuffer(store.get(List.of(toByteBuffer(key))).get().get(toByteBuffer(key)));
  }
}
