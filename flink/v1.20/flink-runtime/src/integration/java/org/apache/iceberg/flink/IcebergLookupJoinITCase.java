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
package org.apache.iceberg.flink;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.apache.flink.configuration.CoreOptions;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.table.api.EnvironmentSettings;
import org.apache.flink.table.api.TableEnvironment;
import org.apache.flink.table.api.bridge.java.StreamTableEnvironment;
import org.apache.flink.types.Row;
import org.apache.iceberg.Parameter;
import org.apache.iceberg.ParameterizedTestExtension;
import org.apache.iceberg.Parameters;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.TestTemplate;
import org.junit.jupiter.api.extension.ExtendWith;

/**
 * Iceberg lookup join integration test.
 *
 * <p>Tests using an Iceberg table as a dimension table for a temporal join.
 */
@ExtendWith(ParameterizedTestExtension.class)
public class IcebergLookupJoinITCase extends TestBase {

  private static final String DIM_TABLE_NAME = "dim_user";
  private static final String FACT_TABLE_NAME = "fact_orders";
  private static final String RESULT_TABLE_NAME = "result_sink";

  @Parameter(index = 0)
  private String catalogName;

  @Parameter(index = 1)
  private String lookupMode;

  @Parameter(index = 2)
  private String cacheType;

  private volatile TableEnvironment tEnv;

  @Parameters(name = "catalogName = {0}, lookupMode = {1}, cacheType = {2}")
  public static List<Object[]> parameters() {
    return Arrays.asList(
        // Hadoop catalog with PARTIAL mode (cache type does not apply, kept on heap)
        new Object[] {"testhadoop", "partial", "heap"},
        // Hadoop catalog with ALL mode, on-heap cache
        new Object[] {"testhadoop", "all", "heap"},
        // Hadoop catalog with ALL mode, off-heap RocksDB cache
        new Object[] {"testhadoop", "all", "rocksdb"});
  }

  @Override
  protected TableEnvironment getTableEnv() {
    if (tEnv == null) {
      synchronized (this) {
        if (tEnv == null) {
          EnvironmentSettings.Builder settingsBuilder = EnvironmentSettings.newInstance();
          settingsBuilder.inStreamingMode();
          StreamExecutionEnvironment env =
              StreamExecutionEnvironment.getExecutionEnvironment(
                  MiniFlinkClusterExtension.DISABLE_CLASSLOADER_CHECK_CONFIG);
          env.enableCheckpointing(400);
          env.setMaxParallelism(2);
          env.setParallelism(2);
          tEnv = StreamTableEnvironment.create(env, settingsBuilder.build());

          // Configuration.
          tEnv.getConfig().getConfiguration().set(CoreOptions.DEFAULT_PARALLELISM, 1);
        }
      }
    }
    return tEnv;
  }

  @BeforeEach
  public void before() {
    // Create the dimension table.
    createDimTable();
    // Insert the dimension table data.
    insertDimData();
  }

  @AfterEach
  public void after() {
    sql("DROP TABLE IF EXISTS %s", DIM_TABLE_NAME);
    sql("DROP TABLE IF EXISTS %s", FACT_TABLE_NAME);
    sql("DROP TABLE IF EXISTS %s", RESULT_TABLE_NAME);
  }

  private void createDimTable() {
    Map<String, String> tableProps = createTableProps();
    tableProps.put("lookup.mode", lookupMode);
    tableProps.put("lookup.cache.type", cacheType);
    tableProps.put("lookup.cache.ttl", "1m");
    tableProps.put("lookup.cache.max-rows", "1000");
    tableProps.put("lookup.cache.reload-interval", "30s");

    sql(
        "CREATE TABLE %s ("
            + "  user_id BIGINT,"
            + "  user_name STRING,"
            + "  user_level INT,"
            + "  PRIMARY KEY (user_id) NOT ENFORCED"
            + ") WITH %s",
        DIM_TABLE_NAME, toWithClause(tableProps));
  }

  private void insertDimData() {
    sql(
        "INSERT INTO %s VALUES " + "(1, 'Alice', 1), " + "(2, 'Bob', 2), " + "(3, 'Charlie', 3)",
        DIM_TABLE_NAME);
  }

  /** Tests basic lookup join functionality. */
  @TestTemplate
  public void testBasicLookupJoin() throws Exception {
    // Create the fact table (using datagen to simulate streaming data).
    sql(
        "CREATE TABLE %s ("
            + "  order_id BIGINT,"
            + "  user_id BIGINT,"
            + "  amount DOUBLE,"
            + "  proc_time AS PROCTIME()"
            + ") WITH ("
            + "  'connector' = 'datagen',"
            + "  'rows-per-second' = '1',"
            + "  'fields.order_id.kind' = 'sequence',"
            + "  'fields.order_id.start' = '1',"
            + "  'fields.order_id.end' = '3',"
            + "  'fields.user_id.min' = '1',"
            + "  'fields.user_id.max' = '3',"
            + "  'fields.amount.min' = '10.0',"
            + "  'fields.amount.max' = '100.0'"
            + ")",
        FACT_TABLE_NAME);

    // Create the result table.
    sql(
        "CREATE TABLE %s ("
            + "  order_id BIGINT,"
            + "  user_id BIGINT,"
            + "  user_name STRING,"
            + "  user_level INT,"
            + "  amount DOUBLE"
            + ") WITH ("
            + "  'connector' = 'print'"
            + ")",
        RESULT_TABLE_NAME);

    // Execute the lookup join query.
    // Note: since datagen continuously produces data, this only verifies SQL syntax correctness.
    String joinSql =
        String.format(
            "SELECT o.order_id, o.user_id, d.user_name, d.user_level, o.amount "
                + "FROM %s AS o "
                + "LEFT JOIN %s FOR SYSTEM_TIME AS OF o.proc_time AS d "
                + "ON o.user_id = d.user_id",
            FACT_TABLE_NAME, DIM_TABLE_NAME);

    // Verify the SQL can be parsed and planned successfully.
    getTableEnv().executeSql("EXPLAIN " + joinSql);
  }

  /** Tests overriding the lookup configuration using SQL hints. */
  @TestTemplate
  public void testLookupJoinWithHints() throws Exception {
    // Create the fact table.
    sql(
        "CREATE TABLE %s ("
            + "  order_id BIGINT,"
            + "  user_id BIGINT,"
            + "  amount DOUBLE,"
            + "  proc_time AS PROCTIME()"
            + ") WITH ("
            + "  'connector' = 'datagen',"
            + "  'rows-per-second' = '1',"
            + "  'fields.order_id.kind' = 'sequence',"
            + "  'fields.order_id.start' = '1',"
            + "  'fields.order_id.end' = '3',"
            + "  'fields.user_id.min' = '1',"
            + "  'fields.user_id.max' = '3',"
            + "  'fields.amount.min' = '10.0',"
            + "  'fields.amount.max' = '100.0'"
            + ")",
        FACT_TABLE_NAME);

    // Execute the lookup join with hints overriding the configuration.
    String joinSqlWithHints =
        String.format(
            "SELECT o.order_id, o.user_id, d.user_name, d.user_level, o.amount "
                + "FROM %s AS o "
                + "LEFT JOIN %s /*+ OPTIONS('lookup.mode'='partial', 'lookup.cache.ttl'='5m') */ "
                + "FOR SYSTEM_TIME AS OF o.proc_time AS d "
                + "ON o.user_id = d.user_id",
            FACT_TABLE_NAME, DIM_TABLE_NAME);

    // Verify the SQL with hints can be parsed and planned successfully.
    getTableEnv().executeSql("EXPLAIN " + joinSqlWithHints);
  }

  /** Tests a multi-key lookup join. */
  @TestTemplate
  public void testMultiKeyLookupJoin() throws Exception {
    // Create a multi-key dimension table.
    Map<String, String> tableProps = createTableProps();
    tableProps.put("lookup.mode", lookupMode);
    tableProps.put("lookup.cache.type", cacheType);

    sql("DROP TABLE IF EXISTS dim_multi_key");
    sql(
        "CREATE TABLE dim_multi_key ("
            + "  key1 BIGINT,"
            + "  key2 STRING,"
            + "  value STRING,"
            + "  PRIMARY KEY (key1, key2) NOT ENFORCED"
            + ") WITH %s",
        toWithClause(tableProps));

    // Insert the data.
    sql(
        "INSERT INTO dim_multi_key VALUES "
            + "(1, 'A', 'value1A'), "
            + "(1, 'B', 'value1B'), "
            + "(2, 'A', 'value2A')");

    // Create the fact table.
    sql(
        "CREATE TABLE fact_multi_key ("
            + "  id BIGINT,"
            + "  key1 BIGINT,"
            + "  key2 STRING,"
            + "  proc_time AS PROCTIME()"
            + ") WITH ("
            + "  'connector' = 'datagen',"
            + "  'rows-per-second' = '1',"
            + "  'number-of-rows' = '3'"
            + ")");

    // Execute the multi-key lookup join.
    String joinSql =
        "SELECT f.id, f.key1, f.key2, d.value "
            + "FROM fact_multi_key AS f "
            + "LEFT JOIN dim_multi_key FOR SYSTEM_TIME AS OF f.proc_time AS d "
            + "ON f.key1 = d.key1 AND f.key2 = d.key2";

    // Verify the SQL can be parsed and planned successfully.
    getTableEnv().executeSql("EXPLAIN " + joinSql);

    // Clean up.
    sql("DROP TABLE IF EXISTS dim_multi_key");
    sql("DROP TABLE IF EXISTS fact_multi_key");
  }

  /** Tests reading the dimension table data. */
  @TestTemplate
  public void testReadDimTableData() {
    // Verify the dimension table data was written correctly.
    List<Row> results = sql("SELECT * FROM %s ORDER BY user_id", DIM_TABLE_NAME);

    assertThat(results).hasSize(3);
    assertThat(results.get(0).getField(0)).isEqualTo(1L);
    assertThat(results.get(0).getField(1)).isEqualTo("Alice");
    assertThat(results.get(0).getField(2)).isEqualTo(1);
  }

  private Map<String, String> createTableProps() {
    Map<String, String> tableProps = new HashMap<>();
    tableProps.put("connector", "iceberg");
    tableProps.put("catalog-type", "hadoop");
    tableProps.put("catalog-name", catalogName);
    tableProps.put("warehouse", createWarehouse());
    return tableProps;
  }

  private String createWarehouse() {
    return String.format("file://%s", temporaryDirectory.toFile().getAbsolutePath());
  }
}
