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

import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import java.io.Serializable;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import org.apache.flink.annotation.Internal;
import org.apache.flink.table.data.RowData;
import org.apache.iceberg.relocated.com.google.common.base.Preconditions;
import org.apache.iceberg.relocated.com.google.common.collect.Lists;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Iceberg lookup cache component, wrapping a Caffeine-based LRU cache implementation.
 *
 * <p>Supports two cache modes:
 *
 * <ul>
 *   <li>PARTIAL mode (point-lookup cache): a partial LRU cache backed by Caffeine Cache
 *   <li>ALL mode (full cache): double-buffering mechanism supporting lock-free refresh
 * </ul>
 *
 * <p>Note: the cache uses {@link RowDataKey} as the key to ensure correct equals and hashCode
 * implementations.
 */
@Internal
public class IcebergLookupCache implements LookupCache, Serializable {

  private static final long serialVersionUID = 1L;
  private static final Logger LOG = LoggerFactory.getLogger(IcebergLookupCache.class);

  /** LRU cache used in PARTIAL mode, keyed by RowDataKey. */
  private transient Cache<RowDataKey, List<RowData>> partialCache;

  /** Double-buffered cache used in ALL mode (primary buffer), keyed by RowDataKey. */
  private final AtomicReference<Cache<RowDataKey, List<RowData>>> allCachePrimary;

  /** Double-buffered cache used in ALL mode (secondary buffer), keyed by RowDataKey. */
  private final AtomicReference<Cache<RowDataKey, List<RowData>>> allCacheSecondary;

  /** Cache configuration. */
  private final CacheConfig config;

  /** Cache mode. */
  private final CacheMode cacheMode;

  /** Cache mode enum. */
  public enum CacheMode {
    /** Point-lookup cache mode, using an LRU policy. */
    PARTIAL,
    /** Full cache mode, using a double-buffering mechanism. */
    ALL
  }

  /** Cache configuration. */
  public static class CacheConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private final Duration ttl;
    private final long maxRows;

    private CacheConfig(Duration ttl, long maxRows) {
      this.ttl = ttl;
      this.maxRows = maxRows;
    }

    public Duration getTtl() {
      return ttl;
    }

    public long getMaxRows() {
      return maxRows;
    }

    public static Builder builder() {
      return new Builder();
    }

    /** Builder for CacheConfig */
    public static class Builder {
      private Duration ttl = Duration.ofMinutes(10);
      private long maxRows = 10000L;

      private Builder() {}

      public Builder ttl(Duration cacheTtl) {
        this.ttl = Preconditions.checkNotNull(cacheTtl, "TTL cannot be null");
        return this;
      }

      public Builder maxRows(long cacheMaxRows) {
        Preconditions.checkArgument(cacheMaxRows > 0, "maxRows must be positive");
        this.maxRows = cacheMaxRows;
        return this;
      }

      public CacheConfig build() {
        return new CacheConfig(ttl, maxRows);
      }
    }
  }

  /**
   * Creates a PARTIAL mode cache instance.
   *
   * @param config the cache configuration
   * @return the cache instance
   */
  public static IcebergLookupCache createPartialCache(CacheConfig config) {
    return new IcebergLookupCache(CacheMode.PARTIAL, config);
  }

  /**
   * Creates an ALL mode cache instance.
   *
   * @param config the cache configuration
   * @return the cache instance
   */
  public static IcebergLookupCache createAllCache(CacheConfig config) {
    return new IcebergLookupCache(CacheMode.ALL, config);
  }

  private IcebergLookupCache(CacheMode cacheMode, CacheConfig config) {
    this.cacheMode = Preconditions.checkNotNull(cacheMode, "Cache mode cannot be null");
    this.config = Preconditions.checkNotNull(config, "Cache config cannot be null");
    this.allCachePrimary = new AtomicReference<>();
    this.allCacheSecondary = new AtomicReference<>();
  }

  /** Initializes the cache; must be called before use. */
  public void open() {
    if (cacheMode == CacheMode.PARTIAL) {
      this.partialCache = buildPartialCache();
      LOG.info(
          "Initialized PARTIAL lookup cache with ttl={}, maxRows={}",
          config.getTtl(),
          config.getMaxRows());
    } else {
      // In ALL mode, initialize double buffering.
      this.allCachePrimary.set(buildAllCache());
      this.allCacheSecondary.set(buildAllCache());
      LOG.info("Initialized ALL lookup cache with double buffering");
    }
  }

  /** Closes the cache and releases resources. */
  @Override
  public void close() {
    if (partialCache != null) {
      partialCache.invalidateAll();
      partialCache = null;
    }
    Cache<RowDataKey, List<RowData>> primary = allCachePrimary.get();
    if (primary != null) {
      primary.invalidateAll();
      allCachePrimary.set(null);
    }
    Cache<RowDataKey, List<RowData>> secondary = allCacheSecondary.get();
    if (secondary != null) {
      secondary.invalidateAll();
      allCacheSecondary.set(null);
    }
    LOG.info("Closed lookup cache");
  }

  private Cache<RowDataKey, List<RowData>> buildPartialCache() {
    return Caffeine.newBuilder()
        .maximumSize(config.getMaxRows())
        .expireAfterWrite(config.getTtl())
        .build();
  }

  private Cache<RowDataKey, List<RowData>> buildAllCache() {
    // ALL mode does not limit the size because the full data set is loaded.
    return Caffeine.newBuilder().build();
  }

  /**
   * Gets data from the cache (PARTIAL mode).
   *
   * @param key the lookup key (RowData)
   * @return the cached data, or null if absent
   */
  public List<RowData> get(RowData key) {
    Preconditions.checkState(cacheMode == CacheMode.PARTIAL, "get() is only for PARTIAL mode");
    Preconditions.checkNotNull(partialCache, "Cache not initialized, call open() first");
    return partialCache.getIfPresent(new RowDataKey(key));
  }

  /**
   * Puts data into the cache (PARTIAL mode).
   *
   * @param key the lookup key (RowData)
   * @param value the data list
   */
  public void put(RowData key, List<RowData> value) {
    Preconditions.checkState(cacheMode == CacheMode.PARTIAL, "put() is only for PARTIAL mode");
    Preconditions.checkNotNull(partialCache, "Cache not initialized, call open() first");
    partialCache.put(new RowDataKey(key), value);
  }

  /**
   * Invalidates the cache entry for the given key (PARTIAL mode).
   *
   * @param key the lookup key (RowData)
   */
  public void invalidate(RowData key) {
    Preconditions.checkState(
        cacheMode == CacheMode.PARTIAL, "invalidate() is only for PARTIAL mode");
    Preconditions.checkNotNull(partialCache, "Cache not initialized, call open() first");
    partialCache.invalidate(new RowDataKey(key));
  }

  /** Invalidates all cache entries. */
  public void invalidateAll() {
    if (cacheMode == CacheMode.PARTIAL && partialCache != null) {
      partialCache.invalidateAll();
    } else if (cacheMode == CacheMode.ALL) {
      Cache<RowDataKey, List<RowData>> primary = allCachePrimary.get();
      if (primary != null) {
        primary.invalidateAll();
      }
    }
  }

  /**
   * Gets data from the cache (ALL mode).
   *
   * @param key the lookup key (RowData)
   * @return the cached data, or null if absent
   */
  public List<RowData> getFromAll(RowData key) {
    Preconditions.checkState(cacheMode == CacheMode.ALL, "getFromAll() is only for ALL mode");
    Cache<RowDataKey, List<RowData>> primary = allCachePrimary.get();
    Preconditions.checkNotNull(primary, "Cache not initialized, call open() first");
    RowDataKey wrappedKey = new RowDataKey(key);
    List<RowData> result = primary.getIfPresent(wrappedKey);
    LOG.debug("getFromAll: key={}, found={}", wrappedKey, result != null);
    return result;
  }

  // -------------------------------------------------------------------------
  //  LookupCache implementation (ALL mode, used by IcebergAllLookupFunction)
  // -------------------------------------------------------------------------

  /**
   * Appends rows one at a time to the ALL mode cache (the {@link LookupCache} interface).
   *
   * <p>Multiple rows under the same key are appended to the same list.
   */
  @Override
  public void addRow(RowData key, RowData row) {
    Preconditions.checkState(cacheMode == CacheMode.ALL, "addRow() is only for ALL mode");
    Cache<RowDataKey, List<RowData>> primary = allCachePrimary.get();
    Preconditions.checkNotNull(primary, "Cache not initialized, call open() first");
    primary.asMap().computeIfAbsent(new RowDataKey(key), k -> Lists.newArrayList()).add(row);
  }

  /**
   * Gets all rows for a key from the ALL mode cache (the {@link LookupCache} interface).
   *
   * @param key the lookup key
   * @return the list of matching rows, or null if absent
   */
  @Override
  public List<RowData> getRows(RowData key) {
    return getFromAll(key);
  }

  /** Clears the ALL mode cache so it can be reloaded (the {@link LookupCache} interface). */
  @Override
  public void clear() {
    Preconditions.checkState(cacheMode == CacheMode.ALL, "clear() is only for ALL mode");
    Cache<RowDataKey, List<RowData>> primary = allCachePrimary.get();
    Preconditions.checkNotNull(primary, "Cache not initialized, call open() first");
    primary.invalidateAll();
  }

  /**
   * Refreshes the full cache (ALL mode).
   *
   * <p>Uses a double-buffering mechanism to ensure lookups are not affected during refresh:
   *
   * <ol>
   *   <li>Load the new data into the secondary buffer
   *   <li>Atomically swap the primary and secondary buffers
   *   <li>Clear the old primary buffer (now the secondary buffer)
   * </ol>
   *
   * @param dataLoader the data loader, returning all data
   * @throws Exception if loading the data fails
   */
  public void refreshAll(Supplier<Collection<CacheEntry>> dataLoader) throws Exception {
    Preconditions.checkState(cacheMode == CacheMode.ALL, "refreshAll() is only for ALL mode");
    Preconditions.checkNotNull(allCachePrimary.get(), "Cache not initialized, call open() first");

    LOG.info("Starting full cache refresh with double buffering");

    try {
      // Get the secondary buffer.
      Cache<RowDataKey, List<RowData>> secondary = allCacheSecondary.get();
      if (secondary == null) {
        secondary = buildAllCache();
        allCacheSecondary.set(secondary);
      }

      // Clear the secondary buffer.
      secondary.invalidateAll();

      // Load the new data into the secondary buffer.
      Collection<CacheEntry> entries = dataLoader.get();
      for (CacheEntry entry : entries) {
        // Use RowDataKey as the cache key.
        RowDataKey wrappedKey = new RowDataKey(entry.getKey());
        secondary.put(wrappedKey, entry.getValue());
        LOG.debug("Put to cache: key={}, valueCount={}", wrappedKey, entry.getValue().size());
      }

      LOG.info("Loaded {} entries to secondary cache", entries.size());

      // Atomically swap the primary and secondary buffers.
      Cache<RowDataKey, List<RowData>> primary = allCachePrimary.get();
      allCachePrimary.set(secondary);
      allCacheSecondary.set(primary);

      // Clear the old primary buffer (now the secondary buffer).
      primary.invalidateAll();

      LOG.info("Successfully refreshed full cache, swapped buffers");

    } catch (Exception e) {
      LOG.error("Failed to refresh full cache, keeping existing cache data", e);
      throw e;
    }
  }

  /**
   * Returns the current cache size.
   *
   * @return the number of entries in the cache
   */
  public long size() {
    if (cacheMode == CacheMode.PARTIAL && partialCache != null) {
      return partialCache.estimatedSize();
    } else if (cacheMode == CacheMode.ALL) {
      Cache<RowDataKey, List<RowData>> primary = allCachePrimary.get();
      return primary != null ? primary.estimatedSize() : 0;
    }
    return 0;
  }

  /**
   * Returns the cache mode.
   *
   * @return the cache mode
   */
  public CacheMode getCacheMode() {
    return cacheMode;
  }

  /** Cache entry, used for bulk loading in ALL mode. */
  public static class CacheEntry implements Serializable {
    private static final long serialVersionUID = 1L;

    private final RowData key;
    private final List<RowData> value;

    public CacheEntry(RowData key, List<RowData> value) {
      this.key = key;
      this.value = value;
    }

    public RowData getKey() {
      return key;
    }

    public List<RowData> getValue() {
      return value;
    }
  }
}
