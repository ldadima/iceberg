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

import java.time.Duration;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.flink.annotation.Internal;
import org.apache.flink.metrics.Counter;
import org.apache.flink.metrics.Gauge;
import org.apache.flink.metrics.MetricGroup;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.functions.FunctionContext;
import org.apache.flink.table.functions.TableFunction;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Iceberg PARTIAL mode synchronous LookupFunction.
 *
 * <p>Queries data from the Iceberg table on demand, using an LRU cache to optimize query
 * performance.
 *
 * <p>Features:
 *
 * <ul>
 *   <li>On-demand query: reads matching records from the Iceberg table only when queried
 *   <li>LRU cache: caches query results in memory with TTL expiry and a maximum row limit
 *   <li>Predicate push-down: pushes the lookup key condition down to the Iceberg file scan layer
 *   <li>Retry mechanism: supports a configurable maximum number of retries
 * </ul>
 */
@Internal
public class IcebergPartialLookupFunction extends TableFunction<RowData> {

  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(IcebergPartialLookupFunction.class);

  // Configuration
  private final TableLoader tableLoader;
  private final Schema projectedSchema;
  private final int[] lookupKeyIndices;
  private final String[] lookupKeyNames;
  private final boolean caseSensitive;
  private final Duration cacheTtl;
  private final long cacheMaxRows;
  private final int maxRetries;

  // Runtime components
  private transient IcebergLookupCache cache;
  private transient IcebergLookupReader reader;

  // Metrics
  private transient Counter lookupCounter;
  private transient Counter hitCounter;
  private transient Counter missCounter;
  private transient Counter retryCounter;
  private transient AtomicLong cacheSize;

  /**
   * Creates an IcebergPartialLookupFunction instance.
   *
   * @param tableLoader the table loader
   * @param projectedSchema the projected schema
   * @param lookupKeyIndices the indices of the lookup keys in the projected schema
   * @param lookupKeyNames the field names of the lookup keys
   * @param caseSensitive whether matching is case-sensitive
   * @param cacheTtl the cache TTL
   * @param cacheMaxRows the maximum number of cached rows
   * @param maxRetries the maximum number of retries
   */
  public IcebergPartialLookupFunction(
      TableLoader tableLoader,
      Schema projectedSchema,
      int[] lookupKeyIndices,
      String[] lookupKeyNames,
      boolean caseSensitive,
      Duration cacheTtl,
      long cacheMaxRows,
      int maxRetries) {
    this.tableLoader = Preconditions.checkNotNull(tableLoader, "TableLoader cannot be null");
    this.projectedSchema =
        Preconditions.checkNotNull(projectedSchema, "ProjectedSchema cannot be null");
    this.lookupKeyIndices =
        Preconditions.checkNotNull(lookupKeyIndices, "LookupKeyIndices cannot be null");
    this.lookupKeyNames =
        Preconditions.checkNotNull(lookupKeyNames, "LookupKeyNames cannot be null");
    this.caseSensitive = caseSensitive;
    this.cacheTtl = Preconditions.checkNotNull(cacheTtl, "CacheTtl cannot be null");
    this.cacheMaxRows = cacheMaxRows;
    this.maxRetries = maxRetries;

    Preconditions.checkArgument(lookupKeyIndices.length > 0, "At least one lookup key is required");
    Preconditions.checkArgument(
        lookupKeyIndices.length == lookupKeyNames.length,
        "LookupKeyIndices and LookupKeyNames must have the same length");
    Preconditions.checkArgument(cacheMaxRows > 0, "CacheMaxRows must be positive");
    Preconditions.checkArgument(maxRetries >= 0, "MaxRetries must be non-negative");
  }

  @Override
  public void open(FunctionContext context) throws Exception {
    super.open(context);

    LOG.info(
        "Opening IcebergPartialLookupFunction with cacheTtl: {}, cacheMaxRows: {}, maxRetries: {}",
        cacheTtl,
        cacheMaxRows,
        maxRetries);

    // Initialize metrics.
    initMetrics(context.getMetricGroup());

    // Initialize the cache.
    this.cache =
        IcebergLookupCache.createPartialCache(
            IcebergLookupCache.CacheConfig.builder().ttl(cacheTtl).maxRows(cacheMaxRows).build());
    cache.open();

    // Initialize the reader.
    this.reader =
        new IcebergLookupReader(
            tableLoader, projectedSchema, lookupKeyIndices, lookupKeyNames, caseSensitive);
    reader.open();

    LOG.info("IcebergPartialLookupFunction opened successfully");
  }

  @Override
  public void close() throws Exception {
    LOG.info("Closing IcebergPartialLookupFunction");

    // Close the cache.
    if (cache != null) {
      cache.close();
    }

    // Close the reader.
    if (reader != null) {
      reader.close();
    }

    super.close();
    LOG.info("IcebergPartialLookupFunction closed");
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

    // Check the cache first.
    List<RowData> cachedResults = cache.get(lookupKey);
    if (cachedResults != null) {
      hitCounter.inc();
      for (RowData result : cachedResults) {
        collect(result);
      }
      return;
    }

    missCounter.inc();

    // Cache miss; read from Iceberg.
    List<RowData> results = lookupWithRetry(lookupKey);

    // Update the cache (cache even empty results to avoid repeatedly querying missing keys).
    cache.put(lookupKey, results != null ? results : Collections.emptyList());
    cacheSize.set(cache.size());

    // Emit the results.
    if (results != null) {
      for (RowData result : results) {
        collect(result);
      }
    }
  }

  /** Initializes metrics. */
  private void initMetrics(MetricGroup metricGroup) {
    MetricGroup lookupGroup = metricGroup.addGroup("iceberg").addGroup("lookup");

    this.lookupCounter = lookupGroup.counter("lookupCount");
    this.hitCounter = lookupGroup.counter("hitCount");
    this.missCounter = lookupGroup.counter("missCount");
    this.retryCounter = lookupGroup.counter("retryCount");

    this.cacheSize = new AtomicLong(0);
    lookupGroup.gauge("cacheSize", (Gauge<Long>) cacheSize::get);
  }

  /** Builds the lookup key RowData. */
  private RowData buildLookupKey(Object[] keys) {
    GenericRowData keyRow = new GenericRowData(keys.length);
    for (int i = 0; i < keys.length; i++) {
      if (keys[i] instanceof String) {
        keyRow.setField(i, StringData.fromString((String) keys[i]));
      } else {
        keyRow.setField(i, keys[i]);
      }
    }
    return keyRow;
  }

  /**
   * Lookup query with a retry mechanism.
   *
   * @param lookupKey the lookup key
   * @return the list of query results
   */
  private List<RowData> lookupWithRetry(RowData lookupKey) {
    Exception lastException = null;

    for (int attempt = 0; attempt <= maxRetries; attempt++) {
      try {
        if (attempt > 0) {
          retryCounter.inc();
          LOG.debug("Retry attempt {} for lookup key: {}", attempt, lookupKey);
          // Simple backoff strategy.
          Thread.sleep(Math.min(100 * attempt, 1000));
        }

        return reader.lookup(lookupKey);

      } catch (Exception e) {
        lastException = e;
        LOG.warn(
            "Lookup failed for key: {}, attempt: {}/{}", lookupKey, attempt + 1, maxRetries + 1, e);
      }
    }

    // All retries failed.
    LOG.error(
        "All {} lookup attempts failed for key: {}", maxRetries + 1, lookupKey, lastException);

    // Return an empty list instead of throwing, to keep the job running.
    return Collections.emptyList();
  }
}
