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

package org.apache.druid.metadata;

import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.collect.Lists;
import com.google.common.collect.Sets;
import org.apache.commons.dbcp2.BasicDataSource;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.metadata.CentralizedDatasourceSchemaConfig;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.skife.jdbi.v2.DBI;
import org.skife.jdbi.v2.Handle;
import org.skife.jdbi.v2.exceptions.CallbackFailedException;
import org.skife.jdbi.v2.exceptions.UnableToExecuteStatementException;
import org.skife.jdbi.v2.exceptions.UnableToObtainConnectionException;

import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientConnectionException;
import java.sql.SQLTransientException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;


public class SQLMetadataConnectorTest
{
  @RegisterExtension
  public final TestDerbyConnector.DerbyConnectorRule derbyConnectorRule = new TestDerbyConnector.DerbyConnectorRule();

  private TestDerbyConnector connector;
  private MetadataStorageTablesConfig tablesConfig;

  @BeforeEach
  public void setUp()
  {
    connector = derbyConnectorRule.getConnector();
    tablesConfig = derbyConnectorRule.metadataTablesConfigSupplier().get();
  }

  @Test
  public void testCreateTables()
  {
    final List<String> tables = new ArrayList<>();
    tables.add(tablesConfig.getConfigTable());
    tables.add(tablesConfig.getSegmentsTable());
    tables.add(tablesConfig.getRulesTable());
    tables.add(tablesConfig.getTaskLockTable());
    tables.add(tablesConfig.getTasksTable());
    tables.add(tablesConfig.getAuditTable());
    tables.add(tablesConfig.getSupervisorTable());
    tables.add(tablesConfig.getIndexingStatesTable());

    connector.createSegmentTable();
    connector.createConfigTable();
    connector.createRulesTable();
    connector.createTaskTables();
    connector.createAuditTable();
    connector.createSupervisorsTable();
    connector.createIndexingStatesTable();

    connector.getDBI().withHandle(
        handle -> {
          for (String table : tables) {
            Assertions.assertTrue(
                connector.tableExists(handle, table),
                StringUtils.format("table %s was not created!", table)
            );
          }

          String taskTable = tablesConfig.getTasksTable();
          for (String column : Arrays.asList("type", "group_id")) {
            Assertions.assertTrue(
                connector.tableHasColumn(taskTable, column),
                StringUtils.format("Tasks table column %s was not created!", column)
            );
          }

          return null;
        }
    );

    for (String table : tables) {
      dropTable(table);
    }
  }

  @Test
  public void testIndexCreationOnTaskTable()
  {
    String entryTableName = tablesConfig.getTasksTable();
    connector.createTaskTables();
    final Set<String> expectedIndices = Set.of(
        StringUtils.toUpperCase(StringUtils.format("idx_%s_active_created_date", entryTableName)),
        StringUtils.toUpperCase(StringUtils.format("idx_%s_datasource_active_created_date", entryTableName))
    );
    assertIndicesPresentOnTable(entryTableName, expectedIndices);

    // The next startup must not add the superseded index to the table
    connector.createTaskTables();
    assertIndicesPresentOnTable(entryTableName, expectedIndices);
    dropTable(entryTableName);
  }

  @Test
  public void testCreateIndexOnNoTable()
  {
    String tableName = "noTable";
    try {
      connector.createIndex(
          tableName,
          "some_string",
          Lists.newArrayList("a", "b")
      );
    }
    catch (Exception e) {
      Assertions.fail("Index creation should never throw an exception");
    }
  }

  @Test
  public void testGeIndexOnNoTable()
  {
    String tableName = "noTable";
    try {
      Set<String> res = connector.getIndexOnTable(tableName);
      Assertions.assertEquals(0, res.size());
    }
    catch (Exception e) {
      Assertions.fail("getIndexOnTable should never throw an exception");
    }
  }

  /**
   * This is a test for the upgrade path where a cluster is upgrading from a version that did not have used_status_last_updated
   * in the segments table.
   */
  @Test
  public void testAlterSegmentTableAddLastUsed()
  {
    connector.createSegmentTable();
    derbyConnectorRule.segments().update("ALTER TABLE %1$s DROP COLUMN USED_STATUS_LAST_UPDATED");

    connector.alterSegmentTable();
    Assertions.assertTrue(connector.tableHasColumn(
        derbyConnectorRule.metadataTablesConfigSupplier().get().getSegmentsTable(),
        "USED_STATUS_LAST_UPDATED"
    ));

    Assertions.assertFalse(connector.tableHasColumn(
        derbyConnectorRule.metadataTablesConfigSupplier().get().getSegmentsTable(),
        "SCHEMA_FINGERPRINT"
    ));

    Assertions.assertFalse(connector.tableHasColumn(
        derbyConnectorRule.metadataTablesConfigSupplier().get().getSegmentsTable(),
        "NUM_ROWS"
    ));
  }

  /**
   * This is a test for the upgrade path where a cluster is upgrading from a version that did not have used_status_last_updated
   * in the segments table.
   */
  @Test
  public void testAlterSegmentTableAddIndexingStateFingerprint()
  {
    connector.createSegmentTable();
    derbyConnectorRule.segments().update("ALTER TABLE %1$s DROP COLUMN INDEXING_STATE_FINGERPRINT");
    connector.alterSegmentTable();
    Assertions.assertTrue(connector.tableHasColumn(
        derbyConnectorRule.metadataTablesConfigSupplier().get().getSegmentsTable(),
        "INDEXING_STATE_FINGERPRINT"
    ));
  }

  @Test
  public void testInsertOrUpdate()
  {
    final String tableName = "test";
    connector.createConfigTable(tableName);

    Assertions.assertNull(connector.lookup(tableName, "name", "payload", "emperor"));

    connector.insertOrUpdate(
        tableName,
        "name",
        "payload",
        "emperor",
        StringUtils.toUtf8("penguin")
    );
    Assertions.assertArrayEquals(
        StringUtils.toUtf8("penguin"),
        connector.lookup(tableName, "name", "payload", "emperor")
    );

    connector.insertOrUpdate(
        tableName,
        "name",
        "payload",
        "emperor",
        StringUtils.toUtf8("penguin chick")
    );

    Assertions.assertArrayEquals(
        StringUtils.toUtf8("penguin chick"),
        connector.lookup(tableName, "name", "payload", "emperor")
    );

    dropTable(tableName);
  }

  private void dropTable(final String tableName)
  {
    connector.getDBI().withHandle(
        handle -> handle.createStatement(StringUtils.format("DROP TABLE %s", tableName))
                        .execute()
    );
  }

  @Test
  public void testBasicDataSourceCreation()
  {
    Map<String, String> props = ImmutableMap.of(
        "maxConnLifetimeMillis", "1200000",
        "defaultQueryTimeout", "30000"
    );
    MetadataStorageConnectorConfig config =
        MetadataStorageConnectorConfig.create("connectURI", "user", "password", props);

    TestSQLMetadataConnector testSQLMetadataConnector = new TestSQLMetadataConnector(
        Suppliers.ofInstance(config),
        Suppliers.ofInstance(tablesConfig),
        CentralizedDatasourceSchemaConfig.create()
    );
    BasicDataSource dataSource = testSQLMetadataConnector.getDatasource();
    Assertions.assertEquals(dataSource.getMaxConnDuration(), Duration.ofMillis(1200000));
    Assertions.assertEquals(dataSource.getDefaultQueryTimeoutDuration(), Duration.ofSeconds(30000));
  }

  @Test
  public void testIsTransientException()
  {
    MetadataStorageConnectorConfig config =
        MetadataStorageConnectorConfig.create("connectURI", "user", "password", Collections.emptyMap());
    TestSQLMetadataConnector metadataConnector = new TestSQLMetadataConnector(
        Suppliers.ofInstance(config),
        Suppliers.ofInstance(tablesConfig),
        CentralizedDatasourceSchemaConfig.create()
    );

    // Transient exceptions
    Assertions.assertTrue(metadataConnector.isTransientException(new RetryTransactionException("")));
    Assertions.assertTrue(metadataConnector.isTransientException(new SQLRecoverableException()));
    Assertions.assertTrue(metadataConnector.isTransientException(new SQLTransientException()));
    Assertions.assertTrue(metadataConnector.isTransientException(new SQLTransientConnectionException()));

    // Non transient exceptions
    Assertions.assertFalse(metadataConnector.isTransientException(null));
    Assertions.assertFalse(metadataConnector.isTransientException(new SQLException()));
    Assertions.assertFalse(metadataConnector.isTransientException(new UnableToExecuteStatementException("")));

    // Nested transient exceptions
    Assertions.assertTrue(
        metadataConnector.isTransientException(
            new CallbackFailedException(new SQLTransientException())
        )
    );
    Assertions.assertTrue(
        metadataConnector.isTransientException(
            new UnableToObtainConnectionException(new SQLException())
        )
    );
    Assertions.assertTrue(
        metadataConnector.isTransientException(
            new UnableToExecuteStatementException(new SQLTransientException())
        )
    );

    // Nested non-transient exceptions
    Assertions.assertFalse(
        metadataConnector.isTransientException(
            new CallbackFailedException(new SQLException())
        )
    );
    Assertions.assertFalse(
        metadataConnector.isTransientException(
            new UnableToExecuteStatementException(new SQLException())
        )
    );
  }

  @Test
  public void test_useShortIndexNames_true_tableIndices_areNotAdded_ifExist()
  {
    tablesConfig = new MetadataStorageTablesConfig(
        "druidTest",
        null, null, null, null, null, null, null, null, null, null, null,
        true,
        null,
        null,
        null
    );
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);

    final String segmentsTable = tablesConfig.getSegmentsTable();

    connector.createSegmentTable(segmentsTable);
    connector.alterSegmentTable();
    connector.getDBI().withHandle(handle -> {
      handle.execute("DROP INDEX IDX_93A18EE829B37C5F38FC6DAFB070261D88503835");
      handle.execute(
          "CREATE INDEX IDX_DRUIDTEST_SEGMENTS_USED_USLU_DATASOURCE"
          + " ON druidTest_segments(used,used_status_last_updated,dataSource,id)"
      );
      return null;
    });

    connector.createSegmentTable(segmentsTable);
    connector.alterSegmentTable();

    final Set<String> expectedIndices = Sets.newHashSet(
        "IDX_DRUIDTEST_SEGMENTS_USED_USLU_DATASOURCE",
        "IDX_D011BD6ED76268701273CE512704C5AFA060D672",
        "IDX_6381EF2DB4824C35C0E72EF9E166626ADB2B21A3"
    );
    assertIndicesPresentOnTable(segmentsTable, expectedIndices);

    dropTable(segmentsTable);
    connector.tearDown();
  }

  @Test
  public void test_useShortIndexNames_false_tableIndices_areNotAdded_ifExist()
  {
    tablesConfig = new MetadataStorageTablesConfig(
        "druidTest",
        null, null, null, null, null, null, null, null, null, null, null,
        false,
        null,
        null,
        null
    );
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);

    final String segmentsTable = tablesConfig.getSegmentsTable();

    connector.createSegmentTable(segmentsTable);
    connector.alterSegmentTable();
    connector.getDBI().withHandle(handle -> {
      handle.execute("DROP INDEX IDX_DRUIDTEST_SEGMENTS_USED_USLU_DATASOURCE");
      handle.execute(
          "CREATE INDEX IDX_93A18EE829B37C5F38FC6DAFB070261D88503835"
          + " ON druidTest_segments(used,used_status_last_updated,dataSource,id)"
      );
      return null;
    });

    connector.createSegmentTable(segmentsTable);
    connector.alterSegmentTable();

    final Set<String> expectedIndices = Sets.newHashSet(
        "IDX_93A18EE829B37C5F38FC6DAFB070261D88503835",
        "IDX_DRUIDTEST_SEGMENTS_DATASOURCE_USED_END_START",
        "IDX_DRUIDTEST_SEGMENTS_DATASOURCE_UPGRADED_FROM_SEGMENT_ID"
    );
    assertIndicesPresentOnTable(segmentsTable, expectedIndices);

    dropTable(segmentsTable);
    connector.tearDown();
  }

  @Test
  public void test_useShortIndexNames_true_tableIndices_areAdded_IfNotExist()
  {
    tablesConfig = new MetadataStorageTablesConfig(
        "druidTest",
        null, null, null, null, null, null, null, null, null, null, null,
        true,
        null,
        null,
        null
    );
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);

    final String segmentsTable = tablesConfig.getSegmentsTable();

    final Set<String> expectedIndices = Sets.newHashSet(
        "IDX_93A18EE829B37C5F38FC6DAFB070261D88503835",
        "IDX_D011BD6ED76268701273CE512704C5AFA060D672",
        "IDX_6381EF2DB4824C35C0E72EF9E166626ADB2B21A3"
    );

    connector.createSegmentTable(segmentsTable);
    connector.alterSegmentTable();

    assertIndicesPresentOnTable(segmentsTable, expectedIndices);
    dropTable(segmentsTable);
    connector.tearDown();
  }

  @Test
  public void test_useShortIndexNames_false_tableIndices_areAdded_IfNotExist()
  {
    tablesConfig = new MetadataStorageTablesConfig(
        "druidTest",
        null, null, null, null, null, null, null, null, null, null, null,
        false,
        null,
        null,
        null
    );
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);
    final String segmentsTable = tablesConfig.getSegmentsTable();

    final Set<String> expectedIndices = Sets.newHashSet(
        "IDX_DRUIDTEST_SEGMENTS_DATASOURCE_USED_END_START",
        "IDX_DRUIDTEST_SEGMENTS_DATASOURCE_UPGRADED_FROM_SEGMENT_ID",
        "IDX_DRUIDTEST_SEGMENTS_USED_USLU_DATASOURCE"
    );

    connector.createSegmentTable(segmentsTable);
    connector.alterSegmentTable();

    assertIndicesPresentOnTable(segmentsTable, expectedIndices);
    dropTable(segmentsTable);
    connector.tearDown();
  }

  @Test
  public void test_migrateSegmentsUsedIndex_default_existingTable_isNotMigrated()
  {
    tablesConfig = MetadataStorageTablesConfig.fromBase("druidTest");
    Assertions.assertFalse(tablesConfig.isMigrateSegmentsUsedIndex());

    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);
    final String segmentsTable = tablesConfig.getSegmentsTable();

    createSegmentsTableWithLegacyUsedIndex(segmentsTable);

    // Run the full startup path for an existing segments table
    connector.createSegmentTable();

    assertIndicesPresentOnTable(
        segmentsTable,
        Set.of(
            "IDX_DRUIDTEST_SEGMENTS_USED",
            "IDX_DRUIDTEST_SEGMENTS_DATASOURCE_USED_END_START",
            "IDX_DRUIDTEST_SEGMENTS_DATASOURCE_UPGRADED_FROM_SEGMENT_ID"
        )
    );

    dropTable(segmentsTable);
    connector.tearDown();
  }

  @Test
  public void test_migrateSegmentsUsedIndex_true_existingTable_isMigrated()
  {
    tablesConfig = new MetadataStorageTablesConfig(
        "druidTest",
        null, null, null, null, null, null, null, null, null, null, null,
        false,
        null,
        true,
        null
    );
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);
    final String segmentsTable = tablesConfig.getSegmentsTable();

    createSegmentsTableWithLegacyUsedIndex(segmentsTable);

    // Run the full startup path for an existing segments table
    connector.createSegmentTable();

    assertIndicesPresentOnTable(
        segmentsTable,
        Set.of(
            "IDX_DRUIDTEST_SEGMENTS_USED_USLU_DATASOURCE",
            "IDX_DRUIDTEST_SEGMENTS_DATASOURCE_USED_END_START",
            "IDX_DRUIDTEST_SEGMENTS_DATASOURCE_UPGRADED_FROM_SEGMENT_ID"
        )
    );

    dropTable(segmentsTable);
    connector.tearDown();
  }

  /**
   * Creates a segments table which has the legacy {@code IDX_<table>_USED} index
   * instead of the covering index, as is the case for tables created by older
   * Druid versions.
   */
  private void createSegmentsTableWithLegacyUsedIndex(String segmentsTable)
  {
    connector.createSegmentTable(segmentsTable);
    connector.getDBI().withHandle(handle -> {
      handle.execute(StringUtils.format("DROP INDEX IDX_%S_USED_USLU_DATASOURCE", segmentsTable));
      handle.execute(StringUtils.format("CREATE INDEX IDX_%1$S_USED ON %1$s(used)", segmentsTable));
      return null;
    });
  }

  @Test
  public void test_migrateTasksDatasourceIndex_default_existingTable_isNotMigrated()
  {
    tablesConfig = MetadataStorageTablesConfig.fromBase("druidTest");
    Assertions.assertFalse(tablesConfig.isMigrateTasksDatasourceIndex());

    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);
    final String tasksTable = tablesConfig.getTasksTable();
    createTasksTableWithLegacyDatasourceIndex(tasksTable);

    connector.createTaskTables();

    assertIndicesPresentOnTable(
        tasksTable,
        Set.of("IDX_DRUIDTEST_TASKS_ACTIVE_CREATED_DATE", "IDX_DRUIDTEST_TASKS_DATASOURCE_ACTIVE")
    );

    dropTable(tasksTable);
    connector.tearDown();
  }

  @Test
  public void test_migrateTasksDatasourceIndex_true_existingTable_isMigrated()
  {
    tablesConfig = createTablesConfigWithTasksIndexMigration(false);
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);
    final String tasksTable = tablesConfig.getTasksTable();
    createTasksTableWithLegacyDatasourceIndex(tasksTable);

    connector.createTaskTables();

    assertIndicesPresentOnTable(
        tasksTable,
        Set.of("IDX_DRUIDTEST_TASKS_ACTIVE_CREATED_DATE", "IDX_DRUIDTEST_TASKS_DATASOURCE_ACTIVE_CREATED_DATE")
    );

    dropTable(tasksTable);
    connector.tearDown();
  }

  /**
   * The new index gets a short name, while the old index is still found and dropped under its full name.
   */
  @Test
  public void test_migrateTasksDatasourceIndex_true_useShortIndexNames_true_existingTable_isMigrated()
  {
    tablesConfig = createTablesConfigWithTasksIndexMigration(true);
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);
    final String tasksTable = tablesConfig.getTasksTable();
    final String newIndex =
        connector.generateShortIndexName(tasksTable, List.of("datasource", "active", "created_date"));

    connector.prepareTaskEntryTable(tasksTable);
    connector.getDBI().withHandle(handle -> {
      handle.execute(StringUtils.format("DROP INDEX %s", newIndex));
      handle.execute(StringUtils.format("CREATE INDEX IDX_%1$S_DATASOURCE_ACTIVE ON %1$s(datasource,active)", tasksTable));
      return null;
    });

    connector.createTaskTables();

    assertIndicesPresentOnTable(
        tasksTable,
        Set.of(connector.generateShortIndexName(tasksTable, List.of("active", "created_date")), newIndex)
    );

    dropTable(tasksTable);
    connector.tearDown();
  }

  /**
   * An operator may replace the index manually instead of enabling the migration.
   * Startup must then not bring the superseded index back.
   */
  @Test
  public void test_migrateTasksDatasourceIndex_default_manuallyMigratedTable_isUnchanged()
  {
    tablesConfig = MetadataStorageTablesConfig.fromBase("druidTest");
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig);
    final String tasksTable = tablesConfig.getTasksTable();
    createTasksTableWithLegacyDatasourceIndex(tasksTable);
    connector.getDBI().withHandle(handle -> {
      handle.execute(
          StringUtils.format(
              "CREATE INDEX IDX_%1$S_DATASOURCE_ACTIVE_CREATED_DATE ON %1$s(datasource,active,created_date)",
              tasksTable
          )
      );
      handle.execute(StringUtils.format("DROP INDEX IDX_%S_DATASOURCE_ACTIVE", tasksTable));
      return null;
    });

    connector.createTaskTables();

    assertIndicesPresentOnTable(
        tasksTable,
        Set.of("IDX_DRUIDTEST_TASKS_ACTIVE_CREATED_DATE", "IDX_DRUIDTEST_TASKS_DATASOURCE_ACTIVE_CREATED_DATE")
    );

    dropTable(tasksTable);
    connector.tearDown();
  }

  /**
   * {@link SQLMetadataConnector#createIndex} logs a failure instead of throwing it.
   * The old index must survive that, or the table would have no index on datasource.
   */
  @Test
  public void test_migrateTasksDatasourceIndex_true_keepsOldIndex_ifNewIndexIsNotCreated()
  {
    tablesConfig = createTablesConfigWithTasksIndexMigration(false);
    connector = new TestDerbyConnector(new MetadataStorageConnectorConfig(), tablesConfig)
    {
      @Override
      public void createIndex(String tableName, String fullIndexNameFormat, List<String> indexCols)
      {
        if (!"IDX_%S_DATASOURCE_ACTIVE_CREATED_DATE".equals(fullIndexNameFormat)) {
          super.createIndex(tableName, fullIndexNameFormat, indexCols);
        }
      }
    };
    final String tasksTable = tablesConfig.getTasksTable();

    // The new index can't be created, so the new table falls back to the old index
    final Set<String> expectedIndices =
        Set.of("IDX_DRUIDTEST_TASKS_ACTIVE_CREATED_DATE", "IDX_DRUIDTEST_TASKS_DATASOURCE_ACTIVE");
    connector.createTaskTables();
    assertIndicesPresentOnTable(tasksTable, expectedIndices);

    // The next startup attempts the migration, and must not drop the old index
    connector.createTaskTables();
    assertIndicesPresentOnTable(tasksTable, expectedIndices);

    dropTable(tasksTable);
    connector.tearDown();
  }

  private static MetadataStorageTablesConfig createTablesConfigWithTasksIndexMigration(boolean useShortIndexNames)
  {
    return new MetadataStorageTablesConfig(
        "druidTest",
        null, null, null, null, null, null, null, null, null, null, null,
        useShortIndexNames,
        null,
        null,
        true
    );
  }

  /**
   * Creates a tasks table which has the superseded {@code IDX_<table>_DATASOURCE_ACTIVE} index,
   * as is the case for tables created by older Druid versions.
   */
  private void createTasksTableWithLegacyDatasourceIndex(String tasksTable)
  {
    connector.prepareTaskEntryTable(tasksTable);
    connector.getDBI().withHandle(handle -> {
      handle.execute(StringUtils.format("DROP INDEX IDX_%S_DATASOURCE_ACTIVE_CREATED_DATE", tasksTable));
      handle.execute(StringUtils.format("CREATE INDEX IDX_%1$S_DATASOURCE_ACTIVE ON %1$s(datasource,active)", tasksTable));
      return null;
    });
  }

  private void assertIndicesPresentOnTable(String tableName, Set<String> expectedIndices)
  {
    // Fetch list of user-created indices, ignoring things like Derby-generated constraint indices, etc.
    final Set<String> actualIndices = connector.getIndexOnTable(tableName)
                                               .stream()
                                               .filter(name -> !name.startsWith("SQL"))
                                               .collect(Collectors.toSet());
    Assertions.assertEquals(
        actualIndices,
        expectedIndices,
        StringUtils.format(
            "Received unexpected table index set for table[%s]. Got [%s], expected [%s].",
            tableName,
            actualIndices,
            expectedIndices
        )
    );
  }

  @Test
  public void testGetTableColumns()
  {
    final String tableName = "test_get_columns";
    connector.getDBI().withHandle(
        handle -> {
          handle.execute(
              StringUtils.format(
                  "CREATE TABLE %s (id VARCHAR(255) NOT NULL, used BOOLEAN NOT NULL, PRIMARY KEY(id))",
                  tableName
              )
          );
          return null;
        }
    );

    Assertions.assertEquals(
        ImmutableList.of("ID", "USED"),
        connector.getTableColumns(StringUtils.toUpperCase(tableName))
    );
    // A table name in the wrong case must still resolve: the database folds unquoted identifiers
    // (Derby to uppercase, PostgreSQL to lowercase), while the metadata lookup is case-sensitive
    Assertions.assertEquals(
        ImmutableList.of("ID", "USED"),
        connector.getTableColumns(StringUtils.toLowerCase(tableName))
    );
    Assertions.assertEquals(ImmutableList.of(), connector.getTableColumns("NON_EXISTENT_TABLE"));

    dropTable(tableName);
  }

  static class TestSQLMetadataConnector extends SQLMetadataConnector
  {
    public TestSQLMetadataConnector(
        Supplier<MetadataStorageConnectorConfig> config,
        Supplier<MetadataStorageTablesConfig> tablesConfigSupplier,
        CentralizedDatasourceSchemaConfig centralizedDatasourceSchemaConfig
    )
    {
      super(config, tablesConfigSupplier, centralizedDatasourceSchemaConfig);
    }

    @Override
    public String getSerialType()
    {
      return null;
    }

    @Override
    public int getStreamingFetchSize()
    {
      return 0;
    }

    @Override
    public String limitClause(int limit)
    {
      return "";
    }

    @Override
    public boolean isUniqueConstraintViolation(Throwable t)
    {
      return false;
    }

    @Override
    public String getQuoteString()
    {
      return null;
    }

    @Override
    public boolean tableExists(Handle handle, String tableName)
    {
      return false;
    }

    @Override
    public DBI getDBI()
    {
      return null;
    }

    @Override
    protected BasicDataSource getDatasource()
    {
      return super.getDatasource();
    }
  }
}
