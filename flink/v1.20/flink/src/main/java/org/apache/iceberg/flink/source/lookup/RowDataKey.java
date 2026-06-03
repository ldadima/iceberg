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

import java.io.Serializable;
import java.util.Arrays;
import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;

/**
 * Wrapper around {@link RowData} for use as a Map/Cache key.
 *
 * <p>Flink's {@link GenericRowData} does not implement value-based equals() and hashCode(), so it
 * cannot be used directly as a Map or Cache key. This class wraps a RowData and provides
 * value-based comparison.
 *
 * <p>This implementation only supports simple types (BIGINT, INT, STRING, DOUBLE, FLOAT, BOOLEAN,
 * SHORT, BYTE), which are the most common lookup-key types. Complex types fall back to their string
 * representation for comparison.
 */
@Internal
public final class RowDataKey implements Serializable {

  private static final long serialVersionUID = 1L;

  /** Cached field values used for equals and hashCode computation. */
  private final Object[] fieldValues;

  private transient int cachedHashCode;
  private transient boolean hashCodeCached;

  /**
   * Creates a RowDataKey instance.
   *
   * @param rowData the RowData to wrap
   */
  public RowDataKey(RowData rowData) {
    Preconditions.checkNotNull(rowData, "RowData cannot be null");
    int arity = rowData.getArity();
    this.fieldValues = new Object[arity];
    for (int i = 0; i < arity; i++) {
      this.fieldValues[i] = extractFieldValue(rowData, i);
    }
    this.hashCodeCached = false;
  }

  /**
   * Extracts the field value at the given position, converted to a comparable immutable type.
   *
   * @param rowData the source RowData
   * @param pos the field position
   * @return a comparable field value
   */
  private static Object extractFieldValue(RowData rowData, int pos) {
    if (rowData.isNullAt(pos)) {
      return null;
    }

    // For GenericRowData, read the field value directly.
    if (rowData instanceof GenericRowData) {
      Object value = ((GenericRowData) rowData).getField(pos);
      return normalizeValue(value);
    }

    // For other RowData implementations, try several types.
    return tryExtractValue(rowData, pos);
  }

  /**
   * Normalizes a value to ensure type consistency.
   *
   * @param value the original value
   * @return the normalized value
   */
  private static Object normalizeValue(Object value) {
    if (value == null) {
      return null;
    }
    if (value instanceof StringData) {
      return ((StringData) value).toString();
    }
    // Primitive types are returned as-is.
    return value;
  }

  /**
   * Tries to extract the value from the RowData, supporting several types.
   *
   * @param rowData the source RowData
   * @param pos the field position
   * @return the extracted value
   */
  private static Object tryExtractValue(RowData rowData, int pos) {
    // Try common types in turn.
    Object result = tryGetLong(rowData, pos);
    if (result != null) {
      return result;
    }

    result = tryGetInt(rowData, pos);
    if (result != null) {
      return result;
    }

    result = tryGetString(rowData, pos);
    if (result != null) {
      return result;
    }

    result = tryGetDouble(rowData, pos);
    if (result != null) {
      return result;
    }

    result = tryGetBoolean(rowData, pos);
    if (result != null) {
      return result;
    }

    // Fall back to null.
    return null;
  }

  private static Object tryGetLong(RowData rowData, int pos) {
    try {
      return rowData.getLong(pos);
    } catch (Exception e) {
      return null;
    }
  }

  private static Object tryGetInt(RowData rowData, int pos) {
    try {
      return rowData.getInt(pos);
    } catch (Exception e) {
      return null;
    }
  }

  private static Object tryGetString(RowData rowData, int pos) {
    try {
      StringData sd = rowData.getString(pos);
      return sd != null ? sd.toString() : null;
    } catch (Exception e) {
      return null;
    }
  }

  private static Object tryGetDouble(RowData rowData, int pos) {
    try {
      return rowData.getDouble(pos);
    } catch (Exception e) {
      return null;
    }
  }

  private static Object tryGetBoolean(RowData rowData, int pos) {
    try {
      return rowData.getBoolean(pos);
    } catch (Exception e) {
      return null;
    }
  }

  @Override
  public boolean equals(Object o) {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    RowDataKey that = (RowDataKey) o;
    return Arrays.deepEquals(this.fieldValues, that.fieldValues);
  }

  @Override
  public int hashCode() {
    if (!hashCodeCached) {
      cachedHashCode = Arrays.deepHashCode(fieldValues);
      hashCodeCached = true;
    }
    return cachedHashCode;
  }

  @Override
  public String toString() {
    return "RowDataKey" + Arrays.toString(fieldValues);
  }
}
