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
import java.util.List;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.RowData;

/**
 * Cache abstraction for ALL mode lookup join dimension table data.
 *
 * <p>Implementations may store data on-heap (see {@link IcebergLookupCache}) or off-heap (see
 * {@link RocksDBLookupCache}) to avoid JVM {@code OutOfMemoryError} on large tables. During a
 * reload the cache is {@link #clear() cleared} and then rows are streamed in one at a time via
 * {@link #addRow(RowData, RowData)}, so an off-heap implementation never has to materialize the
 * whole table in heap.
 */
@Internal
public interface LookupCache extends Closeable {

  /**
   * Adds a single row to the cache under the given lookup key. Multiple rows may be associated with
   * the same key.
   *
   * @param key the lookup key row (contains only the join key fields)
   * @param row the full dimension table row
   * @throws IOException if the write fails
   */
  void addRow(RowData key, RowData row) throws IOException;

  /**
   * Returns all rows matching the given lookup key, or {@code null} if none exist.
   *
   * @param key the lookup key row
   * @return matching rows, or {@code null} if not found
   * @throws IOException if the read fails
   */
  @Nullable
  List<RowData> getRows(RowData key) throws IOException;

  /**
   * Clears all entries from the cache so it can be reloaded.
   *
   * @throws IOException if the clear fails
   */
  void clear() throws IOException;
}
