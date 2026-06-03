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

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.locks.ReentrantReadWriteLock;
import javax.annotation.Nullable;
import org.apache.flink.annotation.Internal;
import org.apache.flink.api.common.typeutils.TypeSerializer;
import org.apache.flink.core.memory.DataInputDeserializer;
import org.apache.flink.core.memory.DataOutputSerializer;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.RocksDBException;
import org.rocksdb.RocksIterator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Off-heap {@link LookupCache} backed by an embedded RocksDB instance.
 *
 * <p>Data is stored on local disk / in the OS page cache, keeping JVM heap usage minimal so that a
 * large dimension table can be loaded without triggering {@code OutOfMemoryError}. Each lookup key
 * maps to one or more full dimension-table rows. The compound RocksDB key encodes the hex-encoded
 * lookup key bytes plus a monotonic counter (separated by {@value #KEY_SEPARATOR}) so that multiple
 * rows sharing the same lookup key coexist without overwriting each other; retrieval is a prefix
 * scan on the hex-encoded lookup key. Because hex characters never collide with the separator, the
 * separator unambiguously bounds the prefix.
 *
 * <p>Keys are serialized with the Flink {@link TypeSerializer} for the key {@code RowType} and
 * values (full rows) with the row-level {@link TypeSerializer}; the raw bytes are stored directly
 * in RocksDB.
 *
 * <p>This class is thread-safe: {@link #getRows(RowData)} may run on the lookup task thread while
 * {@link #addRow(RowData, RowData)} / {@link #clear()} run on the background reload thread.
 */
@Internal
public class RocksDBLookupCache implements LookupCache {

  private static final Logger LOG = LoggerFactory.getLogger(RocksDBLookupCache.class);

  /** Separator between the hex-encoded key and the row counter in the compound RocksDB key. */
  private static final String KEY_SEPARATOR = "_";

  static {
    RocksDB.loadLibrary();
  }

  private final TypeSerializer<RowData> keySerializer;
  private final TypeSerializer<RowData> rowSerializer;
  private final Path dbDir;
  private final ReentrantReadWriteLock lock = new ReentrantReadWriteLock();

  // Serialization buffers for the write (reload) path, guarded by the write lock.
  private final DataOutputSerializer writeKeyBuffer = new DataOutputSerializer(64);
  private final DataOutputSerializer writeRowBuffer = new DataOutputSerializer(256);
  // Serialization buffers for the read (lookup) path, guarded by the read lock.
  private final DataOutputSerializer readKeyBuffer = new DataOutputSerializer(64);
  private final DataInputDeserializer readRowBuffer = new DataInputDeserializer();

  private RocksDB db;
  private long rowCounter;

  public RocksDBLookupCache(
      TypeSerializer<RowData> keySerializer,
      TypeSerializer<RowData> rowSerializer,
      String rocksDbBasePath) {
    this.keySerializer = keySerializer;
    this.rowSerializer = rowSerializer;
    // Each lookup function instance gets its own subdirectory so parallel subtasks never collide.
    this.dbDir = Paths.get(rocksDbBasePath, "lookup-" + UUID.randomUUID());
    this.db = openDb(dbDir);
    this.rowCounter = 0L;
    LOG.info("Opened RocksDB lookup cache at {}", dbDir);
  }

  @Override
  public void addRow(RowData key, RowData row) throws IOException {
    String compoundKey = serializeKeyToHex(key, writeKeyBuffer) + KEY_SEPARATOR + rowCounter;
    writeRowBuffer.clear();
    rowSerializer.serialize(row, writeRowBuffer);
    byte[] valueBytes = writeRowBuffer.getCopyOfBuffer();
    lock.writeLock().lock();
    try {
      db.put(compoundKey.getBytes(StandardCharsets.UTF_8), valueBytes);
      rowCounter++;
    } catch (RocksDBException e) {
      throw new IOException("Failed to write row to RocksDB lookup cache", e);
    } finally {
      lock.writeLock().unlock();
    }
  }

  @Override
  @Nullable
  public List<RowData> getRows(RowData key) throws IOException {
    byte[] prefix =
        (serializeKeyToHex(key, readKeyBuffer) + KEY_SEPARATOR).getBytes(StandardCharsets.UTF_8);
    List<RowData> result = Lists.newArrayList();
    lock.readLock().lock();
    try (RocksIterator iter = db.newIterator()) {
      for (iter.seek(prefix); iter.isValid() && startsWith(iter.key(), prefix); iter.next()) {
        readRowBuffer.setBuffer(iter.value());
        result.add(rowSerializer.deserialize(readRowBuffer));
      }
    } finally {
      lock.readLock().unlock();
    }
    return result.isEmpty() ? null : result;
  }

  @Override
  public void clear() {
    lock.writeLock().lock();
    try {
      closeDb();
      deleteDir(dbDir);
      this.db = openDb(dbDir);
      this.rowCounter = 0L;
      LOG.debug("RocksDB lookup cache cleared and reinitialized at {}", dbDir);
    } finally {
      lock.writeLock().unlock();
    }
  }

  @Override
  public void close() {
    lock.writeLock().lock();
    try {
      closeDb();
      deleteDir(dbDir);
      LOG.info("Closed RocksDB lookup cache at {}", dbDir);
    } finally {
      lock.writeLock().unlock();
    }
  }

  private String serializeKeyToHex(RowData key, DataOutputSerializer buffer) throws IOException {
    buffer.clear();
    keySerializer.serialize(key, buffer);
    return bytesToHex(buffer.getCopyOfBuffer());
  }

  private RocksDB openDb(Path dir) {
    try {
      Files.createDirectories(dir);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to create RocksDB lookup cache directory " + dir, e);
    }

    Options options = new Options().setCreateIfMissing(true);
    try {
      return RocksDB.open(options, dir.toString());
    } catch (RocksDBException e) {
      options.close();
      throw new IllegalStateException("Failed to open RocksDB lookup cache at " + dir, e);
    }
  }

  private void closeDb() {
    if (db != null) {
      db.close();
      db = null;
    }
  }

  private static void deleteDir(Path dir) {
    if (!Files.exists(dir)) {
      return;
    }

    try (java.util.stream.Stream<Path> paths = Files.walk(dir)) {
      paths.sorted(Comparator.reverseOrder()).map(Path::toFile).forEach(File::delete);
    } catch (IOException e) {
      LOG.warn("Failed to delete RocksDB lookup cache directory {}", dir, e);
    }
  }

  private static boolean startsWith(byte[] value, byte[] prefix) {
    if (value.length < prefix.length) {
      return false;
    }

    for (int i = 0; i < prefix.length; i++) {
      if (value[i] != prefix[i]) {
        return false;
      }
    }

    return true;
  }

  private static String bytesToHex(byte[] bytes) {
    StringBuilder sb = new StringBuilder(bytes.length * 2);
    for (byte b : bytes) {
      sb.append(Character.forDigit((b >> 4) & 0xF, 16));
      sb.append(Character.forDigit(b & 0xF, 16));
    }

    return sb.toString();
  }
}
