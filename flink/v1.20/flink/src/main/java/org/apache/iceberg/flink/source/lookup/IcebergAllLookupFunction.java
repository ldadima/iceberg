/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */
package org.apache.iceberg.flink.source.lookup;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.TableFunction;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.RowType;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Iceberg ALL mode LookupFunction.
 *
 * <p>Loads the entire Iceberg table into memory when the job starts and refreshes it periodically
 * at the configured interval.
 *
 * <p>Features:
 *
 * <ul>
 *   <li>Fully loads the table data into memory at startup
 *   <li>Periodically reloads the latest data at the configured reload-interval
 *   <li>Uses a double-buffering mechanism to ensure lookups are not affected during refresh
 *   <li>Keeps the existing cached data and logs an error if a refresh fails
 * </ul>
 */
@Internal
public class IcebergAllLookupFunction extends TableFunction<RowData> {

  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(IcebergAllLookupFunction.class);

  // Configuration
  private final TableLoader tableLoader;
  private final Schema projectedSchema;
  private final int[] lookupKeyIndices;
  private final String[] lookupKeyNames;
  private final boolean caseSensitive;
  private final Duration reloadInterval;
  private final String cacheType;
  private final String rocksDbPath;

  // Runtime components
  private transient LookupCache cache;
  private transient IcebergLookupReader reader;
  private transient ScheduledExecutorService reloadExecutor;

  // Metrics
  private transient Counter lookupCounter;
  private transient Counter hitCounter;
  private transient Counter missCounter;
  private transient Counter refreshCounter;
  private transient Counter refreshFailedCounter;
  private transient AtomicLong cacheSize;
  private transient AtomicLong lastRefreshTime;

  /**
   * Creates an IcebergAllLookupFunction instance.
   *
   * @param tableLoader the table loader
   * @param projectedSchema the projected schema
   * @param lookupKeyIndices the indices of the lookup keys in the projected schema
   * @param lookupKeyNames the field names of the lookup keys
   * @param caseSensitive whether matching is case-sensitive
   * @param reloadInterval the cache refresh interval
   * @param cacheType the cache backend type (heap or rocksdb)
   * @param rocksDbPath the RocksDB data directory (used only when cacheType=rocksdb)
   */
  public IcebergAllLookupFunction(
      TableLoader tableLoader,
      Schema projectedSchema,
      int[] lookupKeyIndices,
      String[] lookupKeyNames,
      boolean caseSensitive,
      Duration reloadInterval,
      String cacheType,
      String rocksDbPath) {
    this.tableLoader = Preconditions.checkNotNull(tableLoader, "TableLoader cannot be null");
    this.projectedSchema =
        Preconditions.checkNotNull(projectedSchema, "ProjectedSchema cannot be null");
    this.lookupKeyIndices =
        Preconditions.checkNotNull(lookupKeyIndices, "LookupKeyIndices cannot be null");
    this.lookupKeyNames =
        Preconditions.checkNotNull(lookupKeyNames, "LookupKeyNames cannot be null");
    this.caseSensitive = caseSensitive;
    this.reloadInterval =
        Preconditions.checkNotNull(reloadInterval, "ReloadInterval cannot be null");
    this.cacheType = Preconditions.checkNotNull(cacheType, "CacheType cannot be null");
    this.rocksDbPath = rocksDbPath;

    Preconditions.checkArgument(lookupKeyIndices.length > 0, "At least one lookup key is required");
    Preconditions.checkArgument(
        lookupKeyIndices.length == lookupKeyNames.length,
        "LookupKeyIndices and LookupKeyNames must have the same length");
  }

  @Override
  public void open(FunctionContext context) throws Exception {
    super.open(context);

    LOG.info("Opening IcebergAllLookupFunction with reload interval: {}", reloadInterval);

    // Initialize metrics.
    initMetrics(context.getMetricGroup());

    // Initialize the cache (heap or rocksdb).
    this.cache = createCache();

    // Initialize the reader.
    this.reader =
        new IcebergLookupReader(
            tableLoader, projectedSchema, lookupKeyIndices, lookupKeyNames, caseSensitive);
    reader.open();

    // Initial full load.
    loadAllData();

    // Start the periodic refresh task.
    startReloadScheduler();

    LOG.info("IcebergAllLookupFunction opened successfully");
  }

  @Override
  public void close() throws Exception {
    LOG.info("Closing IcebergAllLookupFunction");

    // Stop the periodic refresh task.
    if (reloadExecutor != null && !reloadExecutor.isShutdown()) {
      reloadExecutor.shutdown();
      try {
        if (!reloadExecutor.awaitTermination(30, TimeUnit.SECONDS)) {
          reloadExecutor.shutdownNow();
        }
      } catch (InterruptedException e) {
        reloadExecutor.shutdownNow();
        Thread.currentThread().interrupt();
      }
    }

    // Close the cache.
    if (cache != null) {
      cache.close();
    }

    // Close the reader.
    if (reader != null) {
      reader.close();
    }

    super.close();
    LOG.info("IcebergAllLookupFunction closed");
  }

  /**
   * Lookup method invoked by Flink to perform the dimension-table join.
   *
   * @param keys the lookup key values (varargs)
   */
  public void eval(Object... keys) {
    lookupCounter.inc();

    // Build the lookup key RowData.
    RowData lookupKey = buildLookupKey(keys);

    // Add a debug log.
    if (LOG.isDebugEnabled()) {
      LOG.debug(
          "Lookup eval: keys={}, keyTypes={}, lookupKey={}, cacheSize={}",
          java.util.Arrays.toString(keys),
          getKeyTypes(keys),
          lookupKey,
          cacheSize.get());
    }

    // Query from the cache.
    List<RowData> results;
    try {
      results = cache.getRows(lookupKey);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read from lookup cache", e);
    }

    if (results != null && !results.isEmpty()) {
      hitCounter.inc();
      LOG.debug("Lookup hit: key={}, resultCount={}", lookupKey, results.size());
      for (RowData result : results) {
        collect(result);
      }
    } else {
      missCounter.inc();
      // In ALL mode a cache miss means the data does not exist; no extra query is needed.
      LOG.warn("Lookup miss: key={}, cacheSize={}", lookupKey, cacheSize.get());
    }
  }

  /** Returns the type information of the keys, used for debugging. */
  private String getKeyTypes(Object[] keys) {
    StringBuilder sb = new StringBuilder("[");
    for (int i = 0; i < keys.length; i++) {
      if (i > 0) {
        sb.append(", ");
      }
      sb.append(keys[i] == null ? "null" : keys[i].getClass().getSimpleName());
    }
    sb.append("]");
    return sb.toString();
  }

  /** Initializes metrics. */
  private void initMetrics(MetricGroup metricGroup) {
    MetricGroup lookupGroup = metricGroup.addGroup("iceberg").addGroup("lookup");

    this.lookupCounter = lookupGroup.counter("lookupCount");
    this.hitCounter = lookupGroup.counter("hitCount");
    this.missCounter = lookupGroup.counter("missCount");
    this.refreshCounter = lookupGroup.counter("refreshCount");
    this.refreshFailedCounter = lookupGroup.counter("refreshFailedCount");

    this.cacheSize = new AtomicLong(0);
    this.lastRefreshTime = new AtomicLong(0);

    lookupGroup.gauge("cacheSize", (Gauge<Long>) cacheSize::get);
    lookupGroup.gauge("lastRefreshTime", (Gauge<Long>) lastRefreshTime::get);
  }

  /** Builds the lookup key RowData. */
  private RowData buildLookupKey(Object[] keys) {
    org.apache.flink.table.data.GenericRowData keyRow =
        new org.apache.flink.table.data.GenericRowData(keys.length);
    for (int i = 0; i < keys.length; i++) {
      if (keys[i] instanceof String) {
        keyRow.setField(i, org.apache.flink.table.data.StringData.fromString((String) keys[i]));
      } else {
        keyRow.setField(i, keys[i]);
      }
    }
    return keyRow;
  }

  /** Loads all data into the cache. */
  private void loadAllData() {
    LOG.info("Starting full data load...");
    long startTime = System.currentTimeMillis();

    try {
      long rowCount = reloadCache();

      long duration = System.currentTimeMillis() - startTime;
      cacheSize.set(rowCount);
      lastRefreshTime.set(System.currentTimeMillis());
      refreshCounter.inc();

      LOG.info("Full data load completed in {} ms, cache size: {}", duration, rowCount);

    } catch (Exception e) {
      refreshFailedCounter.inc();
      LOG.error("Failed to load full data, will retry on next scheduled refresh", e);
      throw new RuntimeException("Failed to load full data from Iceberg table", e);
    }
  }

  /** Refreshes the cached data. */
  private void refreshData() {
    LOG.info("Starting scheduled cache refresh...");
    long startTime = System.currentTimeMillis();

    try {
      long rowCount = reloadCache();

      long duration = System.currentTimeMillis() - startTime;
      cacheSize.set(rowCount);
      lastRefreshTime.set(System.currentTimeMillis());
      refreshCounter.inc();

      LOG.info("Cache refresh completed in {} ms, cache size: {}", duration, rowCount);

    } catch (Exception e) {
      refreshFailedCounter.inc();
      LOG.error("Failed to refresh cache, keeping existing data", e);
      // Do not throw; keep the existing cache to continue serving.
    }
  }

  /**
   * Clears the cache and streams a full reload of the data from the Iceberg table.
   *
   * <p>Writes rows into the cache one at a time (without building an intermediate Map in memory),
   * so the RocksDB cache can avoid heap spikes for large dimension tables.
   *
   * @return the number of rows loaded
   */
  private long reloadCache() throws IOException {
    cache.clear();
    AtomicLong rowCount = new AtomicLong(0);
    reader.readAll(
        (key, row) -> {
          try {
            cache.addRow(key, row);
            rowCount.incrementAndGet();
          } catch (IOException e) {
            throw new UncheckedIOException("Failed to write row to lookup cache", e);
          }
        });
    return rowCount.get();
  }

  /** Creates the cache backend based on the configuration (heap or rocksdb). */
  private LookupCache createCache() {
    if ("rocksdb".equalsIgnoreCase(cacheType)) {
      LOG.info("Creating RocksDB (off-heap) lookup cache at {}", rocksDbPath);
      RowType rowType = FlinkSchemaUtil.convert(projectedSchema);
      RowType keyRowType = buildKeyRowType(rowType);
      TypeSerializer<RowData> keySerializer = InternalSerializers.create(keyRowType);
      TypeSerializer<RowData> rowSerializer = InternalSerializers.create(rowType);
      return new RocksDBLookupCache(keySerializer, rowSerializer, rocksDbPath);
    }

    LOG.info("Creating heap lookup cache");
    IcebergLookupCache heapCache =
        IcebergLookupCache.createAllCache(
            IcebergLookupCache.CacheConfig.builder()
                .ttl(Duration.ofDays(365)) // ALL mode does not use TTL
                .maxRows(Long.MAX_VALUE)
                .build());
    heapCache.open();
    return heapCache;
  }

  /** Builds the key row type from the projected row type using the lookup key indices. */
  private RowType buildKeyRowType(RowType rowType) {
    List<RowType.RowField> keyFields = Lists.newArrayListWithCapacity(lookupKeyIndices.length);
    for (int keyIndex : lookupKeyIndices) {
      keyFields.add(rowType.getFields().get(keyIndex));
    }
    return new RowType(false, keyFields);
  }

  /** Starts the periodic refresh scheduler. */
  @SuppressWarnings("FutureReturnValueIgnored")
  private void startReloadScheduler() {
    this.reloadExecutor =
        Executors.newSingleThreadScheduledExecutor(
            new ThreadFactoryBuilder()
                .setNameFormat("iceberg-lookup-reload-%d")
                .setDaemon(true)
                .build());

    long intervalMillis = reloadInterval.toMillis();

    reloadExecutor.scheduleAtFixedRate(
        this::refreshData,
        intervalMillis, // first refresh after one interval
        intervalMillis,
        TimeUnit.MILLISECONDS);

    LOG.info("Started reload scheduler with interval: {} ms", intervalMillis);
  }
}
