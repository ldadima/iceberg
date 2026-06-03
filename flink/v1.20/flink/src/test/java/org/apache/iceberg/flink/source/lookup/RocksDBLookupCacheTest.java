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

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import java.nio.file.Path;
import java.util.List;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.runtime.typeutils.InternalSerializers;
import org.apache.flink.table.types.logical.IntType;
import org.apache.flink.table.types.logical.RowType;
import org.apache.flink.table.types.logical.VarCharType;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/** Tests for {@link RocksDBLookupCache}. */
public class RocksDBLookupCacheTest {

  @TempDir private Path tempDir;

  private RocksDBLookupCache cache;

  @BeforeEach
  void before() {
    // key: ROW(INT), full row: ROW(INT, STRING)
    RowType keyRowType = RowType.of(new IntType());
    RowType rowType = RowType.of(new IntType(), new VarCharType(VarCharType.MAX_LENGTH));
    TypeSerializer<RowData> keySerializer = InternalSerializers.create(keyRowType);
    TypeSerializer<RowData> rowSerializer = InternalSerializers.create(rowType);
    cache = new RocksDBLookupCache(keySerializer, rowSerializer, tempDir.toString());
  }

  @AfterEach
  void after() {
    if (cache != null) {
      cache.close();
    }
  }

  @Test
  void testAddAndGetSingleRow() throws IOException {
    cache.addRow(key(1), row(1, "Alice"));

    List<RowData> rows = cache.getRows(key(1));
    assertThat(rows).hasSize(1);
    assertThat(rows.get(0).getInt(0)).isEqualTo(1);
    assertThat(rows.get(0).getString(1).toString()).isEqualTo("Alice");
  }

  @Test
  void testMultipleRowsPerKey() throws IOException {
    cache.addRow(key(1), row(1, "Alice"));
    cache.addRow(key(1), row(1, "Alice2"));

    List<RowData> rows = cache.getRows(key(1));
    assertThat(rows).hasSize(2);
    assertThat(rows)
        .extracting(r -> r.getString(1).toString())
        .containsExactlyInAnyOrder("Alice", "Alice2");
  }

  @Test
  void testDistinctKeysDoNotCollide() throws IOException {
    cache.addRow(key(1), row(1, "Alice"));
    cache.addRow(key(2), row(2, "Bob"));

    assertThat(cache.getRows(key(1))).hasSize(1);
    assertThat(cache.getRows(key(1)).get(0).getString(1).toString()).isEqualTo("Alice");
    assertThat(cache.getRows(key(2))).hasSize(1);
    assertThat(cache.getRows(key(2)).get(0).getString(1).toString()).isEqualTo("Bob");
  }

  @Test
  void testMissReturnsNull() throws IOException {
    cache.addRow(key(1), row(1, "Alice"));
    assertThat(cache.getRows(key(99))).isNull();
  }

  @Test
  void testClearRemovesAllEntries() throws IOException {
    cache.addRow(key(1), row(1, "Alice"));
    cache.addRow(key(2), row(2, "Bob"));

    cache.clear();

    assertThat(cache.getRows(key(1))).isNull();
    assertThat(cache.getRows(key(2))).isNull();

    // cache is still usable after clear
    cache.addRow(key(3), row(3, "Charlie"));
    assertThat(cache.getRows(key(3))).hasSize(1);
  }

  private static RowData key(int id) {
    GenericRowData key = new GenericRowData(1);
    key.setField(0, id);
    return key;
  }

  private static RowData row(int id, String name) {
    GenericRowData row = new GenericRowData(2);
    row.setField(0, id);
    row.setField(1, StringData.fromString(name));
    return row;
  }
}
