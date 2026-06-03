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

import java.io.Closeable;
import java.io.IOException;
import java.io.Serializable;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.CombinedScanTask;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Table;
import org.apache.iceberg.TableScan;
import org.apache.iceberg.encryption.EncryptionManager;
import org.apache.iceberg.encryption.InputFilesDecryptor;
import org.apache.iceberg.expressions.Expression;
import org.apache.iceberg.expressions.Expressions;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.source.RowDataFileScanTaskReader;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.io.CloseableIterator;
import org.apache.iceberg.io.FileIO;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.apache.iceberg.relocated.com.google.common.collect.Maps;
import org.apache.iceberg.types.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Iceberg lookup data reader, encapsulating the logic of reading data from an Iceberg table.
 *
 * <p>Supports two read modes:
 *
 * <ul>
 *   <li>Full read: used in ALL mode, reads the entire table data
 *   <li>Key lookup: used in PARTIAL mode, filters data by the lookup key
 * </ul>
 *
 * <p>Features:
 *
 * <ul>
 *   <li>Projection push-down: reads only the columns selected in the SQL
 *   <li>Predicate push-down: pushes the lookup key condition down to the file scan layer
 *   <li>Partition pruning: uses partition information to reduce the number of files scanned
 * </ul>
 */
@Internal
public class IcebergLookupReader implements Closeable, Serializable {

  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(IcebergLookupReader.class);

  private final TableLoader tableLoader;
  private final Schema projectedSchema;
  private final int[] lookupKeyIndices;
  private final String[] lookupKeyNames;
  private final boolean caseSensitive;

  private transient Table table;
  private transient FileIO io;
  private transient EncryptionManager encryption;
  private transient boolean initialized;

  /**
   * Creates an IcebergLookupReader instance.
   *
   * @param tableLoader the table loader
   * @param projectedSchema the projected schema (containing only the required columns)
   * @param lookupKeyIndices the indices of the lookup keys in the projected schema
   * @param lookupKeyNames the field names of the lookup keys
   * @param caseSensitive whether matching is case-sensitive
   */
  public IcebergLookupReader(
      TableLoader tableLoader,
      Schema projectedSchema,
      int[] lookupKeyIndices,
      String[] lookupKeyNames,
      boolean caseSensitive) {
    this.tableLoader = Preconditions.checkNotNull(tableLoader, "TableLoader cannot be null");
    this.projectedSchema =
        Preconditions.checkNotNull(projectedSchema, "ProjectedSchema cannot be null");
    this.lookupKeyIndices =
        Preconditions.checkNotNull(lookupKeyIndices, "LookupKeyIndices cannot be null");
    this.lookupKeyNames =
        Preconditions.checkNotNull(lookupKeyNames, "LookupKeyNames cannot be null");
    this.caseSensitive = caseSensitive;
    this.initialized = false;
  }

  /** Initializes the reader; must be called before use. */
  public void open() {
    if (!initialized) {
      if (!tableLoader.isOpen()) {
        tableLoader.open();
      }
      this.table = tableLoader.loadTable();
      this.io = table.io();
      this.encryption = table.encryption();
      this.initialized = true;
      LOG.info(
          "Initialized IcebergLookupReader for table: {}, projected columns: {}",
          table.name(),
          projectedSchema.columns().size());
    }
  }

  /** Closes the reader and releases resources. */
  @Override
  public void close() throws IOException {
    if (tableLoader != null) {
      tableLoader.close();
    }
    initialized = false;
    LOG.info("Closed IcebergLookupReader");
  }

  /** Refreshes the table metadata to obtain the latest snapshot. */
  public void refresh() {
    if (table != null) {
      // Refresh the existing table object first.
      table.refresh();
      LOG.info(
          "Refreshed table metadata, current snapshot: {}",
          table.currentSnapshot() != null ? table.currentSnapshot().snapshotId() : "none");
    }
  }

  /** Reloads the table to ensure the latest metadata is obtained (for scheduled refresh). */
  public void reloadTable() {
    LOG.info("Reloading table to get latest metadata...");

    // Reload the table from the TableLoader to ensure the latest metadata.
    this.table = tableLoader.loadTable();
    this.io = table.io();
    this.encryption = table.encryption();

    LOG.info(
        "Table reloaded, current snapshot: {}",
        table.currentSnapshot() != null ? table.currentSnapshot().snapshotId() : "none");
  }

  /**
   * Reads the entire table data, used in ALL mode.
   *
   * @return the collection of cache entries for all data
   * @throws IOException if reading fails
   */
  public Collection<IcebergLookupCache.CacheEntry> readAll() throws IOException {
    Preconditions.checkState(initialized, "Reader not initialized, call open() first");

    LOG.info("Starting full table scan for ALL mode");

    // Reload the table to obtain the latest snapshot (not just refresh).
    // This is important for the Hadoop catalog and other scenarios.
    reloadTable();

    LOG.info(
        "Table schema: {}, projected schema columns: {}",
        table.schema().columns().size(),
        projectedSchema.columns().size());

    // Build the table scan.
    TableScan scan = table.newScan().caseSensitive(caseSensitive).project(projectedSchema);

    // Group by lookup key.
    Map<RowData, List<RowData>> resultMap = Maps.newHashMap();
    long rowCount = 0;

    try (CloseableIterable<CombinedScanTask> tasksIterable = scan.planTasks()) {
      for (CombinedScanTask combinedTask : tasksIterable) {
        InputFilesDecryptor decryptor = new InputFilesDecryptor(combinedTask, io, encryption);
        for (FileScanTask task : combinedTask.files()) {
          rowCount += readFileScanTask(task, resultMap, null, decryptor);
        }
      }
    }

    LOG.info(
        "Full table scan completed, read {} rows, grouped into {} keys",
        rowCount,
        resultMap.size());

    // Convert to a collection of CacheEntry.
    List<IcebergLookupCache.CacheEntry> entries = Lists.newArrayList();
    for (Map.Entry<RowData, List<RowData>> entry : resultMap.entrySet()) {
      entries.add(new IcebergLookupCache.CacheEntry(entry.getKey(), entry.getValue()));
    }

    return entries;
  }

  /**
   * Queries data by key, used in PARTIAL mode.
   *
   * @param lookupKey the lookup key value
   * @return the list of matching rows
   * @throws IOException if reading fails
   */
  public List<RowData> lookup(RowData lookupKey) throws IOException {
    Preconditions.checkState(initialized, "Reader not initialized, call open() first");
    Preconditions.checkNotNull(lookupKey, "Lookup key cannot be null");

    LOG.debug("Lookup for key: {}", lookupKey);

    // Build the filter expression.
    Expression filter = buildLookupFilter(lookupKey);

    // Build the table scan.
    TableScan scan =
        table.newScan().caseSensitive(caseSensitive).project(projectedSchema).filter(filter);

    List<RowData> results = Lists.newArrayList();

    try (CloseableIterable<CombinedScanTask> tasksIterable = scan.planTasks()) {
      for (CombinedScanTask combinedTask : tasksIterable) {
        InputFilesDecryptor decryptor = new InputFilesDecryptor(combinedTask, io, encryption);
        for (FileScanTask task : combinedTask.files()) {
          readFileScanTaskToList(task, results, lookupKey, decryptor);
        }
      }
    }

    LOG.debug("Lookup completed for key: {}, found {} rows", lookupKey, results.size());
    return results;
  }

  /**
   * Builds the lookup filter expression.
   *
   * @param lookupKey the lookup key value
   * @return the Iceberg filter expression
   */
  private Expression buildLookupFilter(RowData lookupKey) {
    Expression filter = Expressions.alwaysTrue();

    for (int i = 0; i < lookupKeyNames.length; i++) {
      String fieldName = lookupKeyNames[i];
      Object value = getFieldValue(lookupKey, i);

      if (value == null) {
        filter = Expressions.and(filter, Expressions.isNull(fieldName));
      } else {
        filter = Expressions.and(filter, Expressions.equal(fieldName, value));
      }
    }

    return filter;
  }

  /**
   * Gets the field value at the given position from the RowData.
   *
   * @param rowData the RowData object
   * @param index the field index
   * @return the field value
   */
  private Object getFieldValue(RowData rowData, int index) {
    if (rowData.isNullAt(index)) {
      return null;
    }

    // Get the type of the corresponding field.
    Types.NestedField field = projectedSchema.columns().get(lookupKeyIndices[index]);

    switch (field.type().typeId()) {
      case BOOLEAN:
        return rowData.getBoolean(index);
      case INTEGER:
        return rowData.getInt(index);
      case LONG:
        return rowData.getLong(index);
      case FLOAT:
        return rowData.getFloat(index);
      case DOUBLE:
        return rowData.getDouble(index);
      case STRING:
        return rowData.getString(index).toString();
      case DATE:
        return rowData.getInt(index);
      case TIMESTAMP:
        return rowData.getTimestamp(index, 6).getMillisecond();
      default:
        // For other types, try to obtain a generic value.
        LOG.warn("Unsupported type for lookup key: {}", field.type());
        return null;
    }
  }

  /**
   * Reads a FileScanTask and groups the results by key into a Map.
   *
   * @param task the FileScanTask
   * @param resultMap the result map
   * @param lookupKey an optional lookup key used for filtering
   * @return the number of rows read
   */
  private long readFileScanTask(
      FileScanTask task,
      Map<RowData, List<RowData>> resultMap,
      RowData lookupKey,
      InputFilesDecryptor decryptor)
      throws IOException {
    long rowCount = 0;

    RowDataFileScanTaskReader reader =
        new RowDataFileScanTaskReader(
            table.schema(),
            projectedSchema,
            table.properties().get("name-mapping"),
            caseSensitive,
            null);

    try (CloseableIterator<RowData> iterator = reader.open(task, decryptor)) {
      while (iterator.hasNext()) {
        RowData row = iterator.next();

        // If a lookupKey is specified, verify whether it matches.
        if (lookupKey != null && !matchesLookupKey(row, lookupKey)) {
          continue;
        }

        // Copy the RowData to avoid reuse issues.
        RowData copiedRow = copyRowData(row);

        // Extract the lookup key.
        RowData key = extractLookupKey(copiedRow);

        // Store grouped by key.
        resultMap.computeIfAbsent(key, k -> Lists.newArrayList()).add(copiedRow);
        rowCount++;

        // Add a debug log.
        if (LOG.isDebugEnabled() && rowCount <= 5) {
          LOG.debug("Read row {}: key={}, keyFields={}", rowCount, key, describeRowData(key));
        }
      }
    }

    return rowCount;
  }

  /**
   * Reads a FileScanTask and adds the results to a list.
   *
   * @param task the FileScanTask
   * @param results the result list
   * @param lookupKey the lookup key used for filtering
   */
  private void readFileScanTaskToList(
      FileScanTask task, List<RowData> results, RowData lookupKey, InputFilesDecryptor decryptor)
      throws IOException {
    RowDataFileScanTaskReader reader =
        new RowDataFileScanTaskReader(
            table.schema(),
            projectedSchema,
            table.properties().get("name-mapping"),
            caseSensitive,
            null);

    try (CloseableIterator<RowData> iterator = reader.open(task, decryptor)) {
      while (iterator.hasNext()) {
        RowData row = iterator.next();

        // Verify whether it matches the lookupKey.
        if (matchesLookupKey(row, lookupKey)) {
          // Copy the RowData to avoid reuse issues.
          results.add(copyRowData(row));
        }
      }
    }
  }

  /**
   * Checks whether a RowData matches the lookup key.
   *
   * @param row the RowData
   * @param lookupKey the lookup key
   * @return whether it matches
   */
  private boolean matchesLookupKey(RowData row, RowData lookupKey) {
    for (int i = 0; i < lookupKeyIndices.length; i++) {
      int fieldIndex = lookupKeyIndices[i];

      boolean rowIsNull = row.isNullAt(fieldIndex);
      boolean keyIsNull = lookupKey.isNullAt(i);

      if (rowIsNull && keyIsNull) {
        continue;
      }
      if (rowIsNull || keyIsNull) {
        return false;
      }

      // Get the field type and compare the values.
      Types.NestedField field = projectedSchema.columns().get(fieldIndex);
      if (!fieldsEqual(row, fieldIndex, lookupKey, i, field.type())) {
        return false;
      }
    }
    return true;
  }

  /** Compares whether two fields are equal. */
  private boolean fieldsEqual(
      RowData row1, int index1, RowData row2, int index2, org.apache.iceberg.types.Type type) {
    switch (type.typeId()) {
      case BOOLEAN:
        return row1.getBoolean(index1) == row2.getBoolean(index2);
      case INTEGER:
      case DATE:
        return row1.getInt(index1) == row2.getInt(index2);
      case LONG:
        return row1.getLong(index1) == row2.getLong(index2);
      case FLOAT:
        return Float.compare(row1.getFloat(index1), row2.getFloat(index2)) == 0;
      case DOUBLE:
        return Double.compare(row1.getDouble(index1), row2.getDouble(index2)) == 0;
      case STRING:
        return row1.getString(index1).equals(row2.getString(index2));
      case TIMESTAMP:
        return row1.getTimestamp(index1, 6).equals(row2.getTimestamp(index2, 6));
      default:
        LOG.warn("Unsupported type for comparison: {}", type);
        return false;
    }
  }

  /**
   * Extracts the lookup key from a RowData.
   *
   * @param row the RowData
   * @return the lookup key RowData
   */
  private RowData extractLookupKey(RowData row) {
    GenericRowData key = new GenericRowData(lookupKeyIndices.length);
    for (int i = 0; i < lookupKeyIndices.length; i++) {
      int fieldIndex = lookupKeyIndices[i];
      Types.NestedField field = projectedSchema.columns().get(fieldIndex);
      key.setField(i, getFieldValueByType(row, fieldIndex, field.type()));
    }
    return key;
  }

  /** Gets a field value according to its type. */
  private Object getFieldValueByType(RowData row, int index, org.apache.iceberg.types.Type type) {
    if (row.isNullAt(index)) {
      return null;
    }

    switch (type.typeId()) {
      case BOOLEAN:
        return row.getBoolean(index);
      case INTEGER:
      case DATE:
        return row.getInt(index);
      case LONG:
        return row.getLong(index);
      case FLOAT:
        return row.getFloat(index);
      case DOUBLE:
        return row.getDouble(index);
      case STRING:
        return row.getString(index);
      case TIMESTAMP:
        return row.getTimestamp(index, 6);
      case BINARY:
        return row.getBinary(index);
      case DECIMAL:
        Types.DecimalType decimalType = (Types.DecimalType) type;
        return row.getDecimal(index, decimalType.precision(), decimalType.scale());
      default:
        LOG.warn("Unsupported type for extraction: {}", type);
        return null;
    }
  }

  /**
   * Copies a RowData to avoid reuse issues.
   *
   * @param source the source RowData
   * @return the copied RowData
   */
  private RowData copyRowData(RowData source) {
    int arity = projectedSchema.columns().size();
    GenericRowData copy = new GenericRowData(arity);
    copy.setRowKind(source.getRowKind());

    for (int i = 0; i < arity; i++) {
      Types.NestedField field = projectedSchema.columns().get(i);
      copy.setField(i, getFieldValueByType(source, i, field.type()));
    }

    return copy;
  }

  /**
   * Returns the table object.
   *
   * @return the Iceberg table
   */
  public Table getTable() {
    return table;
  }

  /**
   * Returns the projected schema.
   *
   * @return the projected schema
   */
  public Schema getProjectedSchema() {
    return projectedSchema;
  }

  /**
   * Returns the lookup key field names.
   *
   * @return the array of lookup key names
   */
  public String[] getLookupKeyNames() {
    return lookupKeyNames;
  }

  /**
   * Describes the contents of a RowData, used for debugging.
   *
   * @param row the RowData
   * @return the description string
   */
  private String describeRowData(RowData row) {
    if (row == null) {
      return "null";
    }
    StringBuilder sb = new StringBuilder("[");
    int arity = row.getArity();
    for (int i = 0; i < arity; i++) {
      if (i > 0) {
        sb.append(", ");
      }
      if (row instanceof GenericRowData) {
        Object value = ((GenericRowData) row).getField(i);
        if (value == null) {
          sb.append("null");
        } else {
          sb.append(value.getClass().getSimpleName()).append(":").append(value);
        }
      } else {
        sb.append("?");
      }
    }
    sb.append("]");
    return sb.toString();
  }
}
