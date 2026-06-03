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
package org.apache.iceberg.flink.source;

import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Collectors;
import org.apache.flink.annotation.Internal;
import org.apache.flink.configuration.ReadableConfig;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.TableSchema;
import org.apache.flink.table.catalog.Column;
import org.apache.flink.table.catalog.ResolvedSchema;
import org.apache.flink.table.connector.ChangelogMode;
import org.apache.flink.table.connector.ProviderContext;
import org.apache.flink.table.connector.source.DataStreamScanProvider;
import org.apache.flink.table.connector.source.DynamicTableSource;
import org.apache.flink.table.connector.source.LookupTableSource;
import org.apache.flink.table.connector.source.ScanTableSource;
import org.apache.flink.table.connector.source.TableFunctionProvider;
import org.apache.flink.table.connector.source.abilities.SupportsFilterPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsLimitPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsProjectionPushDown;
import org.apache.flink.table.connector.source.abilities.SupportsSourceWatermark;
import org.apache.flink.table.connector.source.lookup.AsyncLookupFunctionProvider;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.expressions.ResolvedExpression;
import org.apache.flink.table.factories.FactoryUtil;
import org.apache.iceberg.Schema;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.flink.FlinkConfigOptions;
import org.apache.iceberg.flink.FlinkFilters;
import org.apache.iceberg.flink.FlinkReadOptions;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.assigner.SplitAssignerType;
import org.apache.iceberg.flink.source.lookup.IcebergAllLookupFunction;
import org.apache.iceberg.flink.source.lookup.IcebergAsyncLookupFunction;
import org.apache.iceberg.flink.source.lookup.IcebergPartialLookupFunction;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.ImmutableList;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.util.PropertyUtil;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Flink Iceberg table source. */
@Internal
public class IcebergTableSource
    implements ScanTableSource,
        LookupTableSource,
        SupportsProjectionPushDown,
        SupportsFilterPushDown,
        SupportsLimitPushDown,
        SupportsSourceWatermark {

  private static final Logger LOG = LoggerFactory.getLogger(IcebergTableSource.class);

  private int[] projectedFields;
  private Long limit;
  private List<Expression> filters;

  private final TableLoader loader;
  private final ResolvedSchema schema;
  private final Map<String, String> properties;
  private final boolean isLimitPushDown;
  private final ReadableConfig readableConfig;

  private IcebergTableSource(IcebergTableSource toCopy) {
    this.loader = toCopy.loader;
    this.schema = toCopy.schema;
    this.properties = toCopy.properties;
    this.projectedFields = toCopy.projectedFields;
    this.isLimitPushDown = toCopy.isLimitPushDown;
    this.limit = toCopy.limit;
    this.filters = toCopy.filters;
    this.readableConfig = toCopy.readableConfig;
  }

  public IcebergTableSource(
      TableLoader loader,
      ResolvedSchema schema,
      Map<String, String> properties,
      ReadableConfig readableConfig) {
    this(loader, schema, properties, null, false, null, ImmutableList.of(), readableConfig);
  }

  private IcebergTableSource(
      TableLoader loader,
      ResolvedSchema schema,
      Map<String, String> properties,
      int[] projectedFields,
      boolean isLimitPushDown,
      Long limit,
      List<Expression> filters,
      ReadableConfig readableConfig) {
    this.loader = loader;
    this.schema = schema;
    this.properties = properties;
    this.projectedFields = projectedFields;
    this.isLimitPushDown = isLimitPushDown;
    this.limit = limit;
    this.filters = filters;
    this.readableConfig = readableConfig;
  }

  @Override
  public void applyProjection(int[][] projectFields) {
    this.projectedFields = new int[projectFields.length];
    for (int i = 0; i < projectFields.length; i++) {
      Preconditions.checkArgument(
          projectFields[i].length == 1, "Don't support nested projection in iceberg source now.");
      this.projectedFields[i] = projectFields[i][0];
    }
  }

  @SuppressWarnings("deprecation")
  private DataStream<RowData> createDataStream(StreamExecutionEnvironment execEnv) {
    return FlinkSource.forRowData()
        .env(execEnv)
        .tableLoader(loader)
        .setAll(properties)
        .project(TableSchema.fromResolvedSchema(getProjectedSchema()))
        .limit(limit)
        .filters(filters)
        .flinkConf(readableConfig)
        .build();
  }

  private DataStream<RowData> createFLIP27Stream(StreamExecutionEnvironment env) {
    SplitAssignerType assignerType =
        readableConfig.get(FlinkConfigOptions.TABLE_EXEC_SPLIT_ASSIGNER_TYPE);
    return IcebergSource.forRowData()
        .tableLoader(loader)
        .assignerFactory(assignerType.factory())
        .setAll(properties)
        .project(getProjectedSchema())
        .limit(limit)
        .filters(filters)
        .flinkConfig(readableConfig)
        .buildStream(env);
  }

  private ResolvedSchema getProjectedSchema() {
    if (projectedFields == null) {
      return schema;
    } else {
      List<Column> fullColumns = schema.getColumns();
      return ResolvedSchema.of(
          Arrays.stream(projectedFields).mapToObj(fullColumns::get).collect(Collectors.toList()));
    }
  }

  @Override
  public void applyLimit(long newLimit) {
    this.limit = newLimit;
  }

  @Override
  public Result applyFilters(List<ResolvedExpression> flinkFilters) {
    List<ResolvedExpression> acceptedFilters = Lists.newArrayList();
    List<Expression> expressions = Lists.newArrayList();

    for (ResolvedExpression resolvedExpression : flinkFilters) {
      Optional<Expression> icebergExpression = FlinkFilters.convert(resolvedExpression);
      if (icebergExpression.isPresent()) {
        expressions.add(icebergExpression.get());
        acceptedFilters.add(resolvedExpression);
      }
    }

    this.filters = expressions;
    return Result.of(acceptedFilters, flinkFilters);
  }

  @Override
  public void applySourceWatermark() {
    Preconditions.checkArgument(
        readableConfig.get(FlinkConfigOptions.TABLE_EXEC_ICEBERG_USE_FLIP27_SOURCE),
        "Source watermarks are supported only in flip-27 iceberg source implementation");

    Preconditions.checkNotNull(
        properties.get(FlinkReadOptions.WATERMARK_COLUMN),
        "watermark-column needs to be configured to use source watermark.");
  }

  @Override
  public boolean supportsNestedProjection() {
    // TODO: support nested projection
    return false;
  }

  @Override
  public ChangelogMode getChangelogMode() {
    return ChangelogMode.insertOnly();
  }

  @Override
  public ScanRuntimeProvider getScanRuntimeProvider(ScanContext runtimeProviderContext) {
    return new DataStreamScanProvider() {
      @Override
      public DataStream<RowData> produceDataStream(
          ProviderContext providerContext, StreamExecutionEnvironment execEnv) {
        if (readableConfig.get(FlinkConfigOptions.TABLE_EXEC_ICEBERG_USE_FLIP27_SOURCE)) {
          return createFLIP27Stream(execEnv);
        } else {
          return createDataStream(execEnv);
        }
      }

      @Override
      public boolean isBounded() {
        return FlinkSource.isBounded(properties);
      }

      @Override
      public Optional<Integer> getParallelism() {
        return Optional.ofNullable(
            PropertyUtil.propertyAsNullableInt(properties, FactoryUtil.SOURCE_PARALLELISM.key()));
      }
    };
  }

  @Override
  @SuppressWarnings("deprecation")
  public LookupRuntimeProvider getLookupRuntimeProvider(LookupContext context) {
    // Get the lookup key information.
    int[][] lookupKeys = context.getKeys();
    Preconditions.checkArgument(
        lookupKeys.length > 0, "At least one lookup key is required for Lookup Join");

    // Extract the lookup key indices (indices in the original table schema) and names.
    int[] originalKeyIndices = new int[lookupKeys.length];
    String[] lookupKeyNames = new String[lookupKeys.length];
    String[] fieldNames = schema.getColumnNames().toArray(new String[0]);

    for (int i = 0; i < lookupKeys.length; i++) {
      Preconditions.checkArgument(
          lookupKeys[i].length == 1,
          "Nested lookup keys are not supported, lookup key: %s",
          Arrays.toString(lookupKeys[i]));
      int keyIndex = lookupKeys[i][0];
      originalKeyIndices[i] = keyIndex;
      lookupKeyNames[i] = fieldNames[keyIndex];
    }

    LOG.info("Creating Lookup runtime provider with keys: {}", Arrays.toString(lookupKeyNames));

    // Get the projected schema.
    Schema icebergProjectedSchema = getIcebergProjectedSchema();

    // Compute the lookup key indices in the projected schema.
    // If there is a projection (projectedFields != null), map them to the new indices.
    // If there is no projection, the indices stay the same.
    int[] lookupKeyIndices = computeProjectedKeyIndices(originalKeyIndices);

    LOG.info(
        "Lookup key indices - original: {}, projected: {}",
        Arrays.toString(originalKeyIndices),
        Arrays.toString(lookupKeyIndices));

    // Get the lookup configuration.
    FlinkConfigOptions.LookupMode lookupMode = getLookupMode();
    Duration cacheTtl = getCacheTtl();
    long cacheMaxRows = getCacheMaxRows();
    Duration reloadInterval = getReloadInterval();
    boolean asyncEnabled = isAsyncLookupEnabled();
    int asyncCapacity = getAsyncCapacity();
    int maxRetries = getMaxRetries();
    String cacheType = getCacheType();
    String rocksDbPath = getRocksDbPath();

    LOG.info(
        "Lookup configuration - mode: {}, cacheTtl: {}, cacheMaxRows: {}, reloadInterval: {}, async: {}, asyncCapacity: {}, maxRetries: {}, cacheType: {}",
        lookupMode,
        cacheTtl,
        cacheMaxRows,
        reloadInterval,
        asyncEnabled,
        asyncCapacity,
        maxRetries,
        cacheType);

    // Create the corresponding LookupFunction based on the configuration.
    if (lookupMode == FlinkConfigOptions.LookupMode.ALL) {
      // ALL mode: full load.
      IcebergAllLookupFunction lookupFunction =
          new IcebergAllLookupFunction(
              loader.clone(),
              icebergProjectedSchema,
              lookupKeyIndices,
              lookupKeyNames,
              true, // caseSensitive
              reloadInterval,
              cacheType,
              rocksDbPath);
      return TableFunctionProvider.of(lookupFunction);

    } else {
      // PARTIAL mode: on-demand query.
      if (asyncEnabled) {
        // Asynchronous mode.
        IcebergAsyncLookupFunction asyncLookupFunction =
            new IcebergAsyncLookupFunction(
                loader.clone(),
                icebergProjectedSchema,
                lookupKeyIndices,
                lookupKeyNames,
                true, // caseSensitive
                cacheTtl,
                cacheMaxRows,
                maxRetries,
                asyncCapacity);
        return AsyncLookupFunctionProvider.of(asyncLookupFunction);

      } else {
        // Synchronous mode.
        IcebergPartialLookupFunction lookupFunction =
            new IcebergPartialLookupFunction(
                loader.clone(),
                icebergProjectedSchema,
                lookupKeyIndices,
                lookupKeyNames,
                true, // caseSensitive
                cacheTtl,
                cacheMaxRows,
                maxRetries);
        return TableFunctionProvider.of(lookupFunction);
      }
    }
  }

  /**
   * Computes the lookup key indices in the projected schema.
   *
   * @param originalKeyIndices the lookup key indices in the original table schema
   * @return the lookup key indices in the projected schema
   */
  private int[] computeProjectedKeyIndices(int[] originalKeyIndices) {
    if (projectedFields == null) {
      // No projection; the indices stay the same.
      return originalKeyIndices;
    }

    int[] projectedKeyIndices = new int[originalKeyIndices.length];
    for (int i = 0; i < originalKeyIndices.length; i++) {
      int originalIndex = originalKeyIndices[i];
      int projectedIndex = -1;

      // Find the position of the original index within projectedFields.
      for (int j = 0; j < projectedFields.length; j++) {
        if (projectedFields[j] == originalIndex) {
          projectedIndex = j;
          break;
        }
      }

      Preconditions.checkArgument(
          projectedIndex >= 0,
          "Lookup key at original index %s is not in projected fields: %s",
          originalIndex,
          Arrays.toString(projectedFields));

      projectedKeyIndices[i] = projectedIndex;
    }

    return projectedKeyIndices;
  }

  /**
   * Gets the projected Iceberg schema (preserving the original field IDs).
   *
   * <p>Important: the original Iceberg table field IDs must be used, otherwise
   * RowDataFileScanTaskReader cannot project the data correctly.
   */
  private Schema getIcebergProjectedSchema() {
    // Load the original Iceberg table to obtain its schema.
    if (!loader.isOpen()) {
      loader.open();
    }
    Schema icebergTableSchema = loader.loadTable().schema();

    if (projectedFields == null) {
      // No projection; return the full schema.
      return icebergTableSchema;
    }

    // Select the columns from the original Iceberg schema based on the projected fields.
    String[] fullNames = schema.getColumnNames().toArray(new String[0]);
    List<String> projectedNames = Lists.newArrayList();
    for (int fieldIndex : projectedFields) {
      projectedNames.add(fullNames[fieldIndex]);
    }

    // Use Iceberg's Schema.select() method to preserve the original field IDs.
    return icebergTableSchema.select(projectedNames);
  }

  /** Gets the lookup mode configuration. */
  private FlinkConfigOptions.LookupMode getLookupMode() {
    // Read from the table properties first, then from readableConfig.
    String modeStr = properties.get("lookup.mode");
    if (modeStr != null) {
      try {
        return FlinkConfigOptions.LookupMode.valueOf(modeStr.toUpperCase(Locale.ROOT));
      } catch (IllegalArgumentException e) {
        LOG.debug("Invalid lookup.mode value: {}, using default", modeStr, e);
      }
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_MODE);
  }

  /** Gets the cache TTL configuration. */
  private Duration getCacheTtl() {
    String ttlStr = properties.get("lookup.cache.ttl");
    if (ttlStr != null) {
      try {
        return parseDuration(ttlStr);
      } catch (Exception e) {
        LOG.debug("Invalid lookup.cache.ttl value: {}, using default", ttlStr, e);
      }
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_CACHE_TTL);
  }

  /** Gets the maximum cache rows configuration. */
  private long getCacheMaxRows() {
    String maxRowsStr = properties.get("lookup.cache.max-rows");
    if (maxRowsStr != null) {
      try {
        return Long.parseLong(maxRowsStr);
      } catch (NumberFormatException e) {
        LOG.debug("Invalid lookup.cache.max-rows value: {}, using default", maxRowsStr, e);
      }
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_CACHE_MAX_ROWS);
  }

  /** Gets the cache reload interval configuration. */
  private Duration getReloadInterval() {
    String intervalStr = properties.get("lookup.cache.reload-interval");
    if (intervalStr != null) {
      try {
        return parseDuration(intervalStr);
      } catch (Exception e) {
        LOG.debug("Invalid lookup.cache.reload-interval value: {}, using default", intervalStr, e);
      }
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_CACHE_RELOAD_INTERVAL);
  }

  /** Whether asynchronous lookup is enabled. */
  private boolean isAsyncLookupEnabled() {
    String asyncStr = properties.get("lookup.async");
    if (asyncStr != null) {
      return Boolean.parseBoolean(asyncStr);
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_ASYNC);
  }

  /** Gets the async lookup concurrency capacity. */
  private int getAsyncCapacity() {
    String capacityStr = properties.get("lookup.async.capacity");
    if (capacityStr != null) {
      try {
        return Integer.parseInt(capacityStr);
      } catch (NumberFormatException e) {
        LOG.debug("Invalid lookup.async.capacity value: {}, using default", capacityStr, e);
      }
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_ASYNC_CAPACITY);
  }

  /** Gets the maximum number of retries. */
  private int getMaxRetries() {
    String retriesStr = properties.get("lookup.max-retries");
    if (retriesStr != null) {
      try {
        return Integer.parseInt(retriesStr);
      } catch (NumberFormatException e) {
        LOG.debug("Invalid lookup.max-retries value: {}, using default", retriesStr, e);
      }
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_MAX_RETRIES);
  }

  /** Gets the cache backend type (heap or rocksdb; only effective in ALL mode). */
  private String getCacheType() {
    String cacheTypeStr = properties.get("lookup.cache.type");
    if (cacheTypeStr != null) {
      return cacheTypeStr;
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_CACHE_TYPE);
  }

  /** Gets the RocksDB data directory (only effective when cacheType=rocksdb). */
  private String getRocksDbPath() {
    String pathStr = properties.get("lookup.rocksdb.path");
    if (pathStr != null) {
      return pathStr;
    }
    return readableConfig.get(FlinkConfigOptions.LOOKUP_ROCKSDB_PATH);
  }

  /** Parses a Duration string. Supported formats: 10m, 1h, 30s, PT10M, etc. */
  private Duration parseDuration(String durationStr) {
    String normalized = durationStr.trim().toLowerCase(Locale.ROOT);

    // Try the ISO-8601 format.
    if (normalized.startsWith("pt")) {
      return Duration.parse(normalized.toUpperCase(Locale.ROOT));
    }

    // Parse the simple format.
    char unit = normalized.charAt(normalized.length() - 1);
    long value = Long.parseLong(normalized.substring(0, normalized.length() - 1));

    switch (unit) {
      case 's':
        return Duration.ofSeconds(value);
      case 'm':
        return Duration.ofMinutes(value);
      case 'h':
        return Duration.ofHours(value);
      case 'd':
        return Duration.ofDays(value);
      default:
        // Default to milliseconds.
        return Duration.ofMillis(Long.parseLong(durationStr));
    }
  }

  @Override
  public DynamicTableSource copy() {
    return new IcebergTableSource(this);
  }

  @Override
  public String asSummaryString() {
    return "Iceberg table source";
  }
}
