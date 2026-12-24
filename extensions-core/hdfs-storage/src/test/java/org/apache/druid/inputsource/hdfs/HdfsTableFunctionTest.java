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

package org.apache.druid.inputsource.hdfs;

import com.google.common.collect.ImmutableList;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.impl.DelimitedInputFormat;
import org.apache.druid.data.input.impl.systemfield.SystemFields;
import org.apache.druid.data.input.orc.OrcExtensionsModule;
import org.apache.druid.data.input.orc.OrcInputFormat;
import org.apache.druid.data.input.parquet.ParquetExtensionsModule;
import org.apache.druid.data.input.parquet.ParquetInputFormat;
import org.apache.druid.error.DruidExceptionMatcher;
import org.apache.druid.initialization.DruidModule;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.security.AuthConfig;
import org.apache.druid.sql.calcite.CalciteIngestionDmlTest;
import org.apache.druid.sql.calcite.SqlTestFrameworkConfig;
import org.apache.druid.sql.calcite.TempDirProducer;
import org.apache.druid.sql.calcite.external.ExternalDataSource;
import org.apache.druid.sql.calcite.external.Externals;
import org.apache.druid.sql.calcite.filtration.Filtration;
import org.apache.druid.sql.calcite.util.CalciteTests;
import org.apache.druid.sql.calcite.util.DruidModuleCollection;
import org.apache.druid.storage.hdfs.HdfsStorageDruidModule;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

import java.util.List;

/**
 * Plans ingestion through the {@code HDFS} table function, as registered by {@link HdfsStorageDruidModule}.
 */
@SqlTestFrameworkConfig.ComponentSupplier(HdfsTableFunctionTest.HdfsComponentSupplier.class)
public class HdfsTableFunctionTest extends CalciteIngestionDmlTest
{
  private static final String PATH = "hdfs://localhost:8020/data/day=1";
  private static final Configuration CONF = new Configuration();
  private static final RowSignature SIGNATURE =
      RowSignature.builder().add("x", ColumnType.STRING).add("y", ColumnType.LONG).build();

  @Test
  public void testParquetBinaryAsString()
  {
    verifyPlan(
        "paths => ARRAY['" + PATH + "'], format => 'parquet', binaryAsString => TRUE",
        List.of(PATH),
        new ParquetInputFormat(null, true, CONF)
    );
  }

  @Test
  public void testParquetPruneColumnsAndDirectRead()
  {
    verifyPlan(
        "paths => ARRAY['" + PATH + "'], format => 'parquet', pruneColumns => FALSE, directRead => FALSE",
        List.of(PATH),
        new ParquetInputFormat(null, null, false, false, CONF)
    );
  }

  @Test
  public void testOrcBinaryAsString()
  {
    verifyPlan(
        "paths => ARRAY['" + PATH + "'], format => 'orc', binaryAsString => TRUE",
        List.of(PATH),
        new OrcInputFormat(null, true, null)
    );
  }

  @Test
  public void testTsvOptions()
  {
    verifyPlan(
        "paths => ARRAY['" + PATH + "'], format => 'tsv', delimiter => ';', listDelimiter => '|', skipHeaderRows => 2",
        List.of(PATH),
        new DelimitedInputFormat(ImmutableList.of("x", "y"), "|", ";", false, false, 2, null)
    );
  }

  @Test
  public void testPathsArePassedThroughUnchanged()
  {
    final List<String> paths = List.of(PATH + "/*", PATH + "/a," + PATH + "/b");
    verifyPlan(
        "paths => ARRAY['" + paths.get(0) + "', '" + paths.get(1) + "'], format => 'parquet'",
        paths,
        new ParquetInputFormat(null, null, CONF)
    );
  }

  @Test
  public void testInputSourceSecurityRequiresReadOnHdfsOnly()
  {
    testIngestionQuery()
        .sql(insertSql("paths => ARRAY['" + PATH + "'], format => 'json'"))
        .authConfig(AuthConfig.newBuilder().setEnableInputSourceSecurity(true).build())
        .authentication(CalciteTests.SUPER_USER_AUTH_RESULT)
        .expectTarget("dst", SIGNATURE)
        .expectResources(dataSourceRead("dst"), dataSourceWrite("dst"), externalRead("hdfs"))
        .verify();
  }

  @Test
  public void testMissingPaths()
  {
    verifyError("format => 'parquet'", "Must provide one or more HDFS paths in the [paths] parameter");
  }

  @Test
  public void testBlankPath()
  {
    verifyError(
        "paths => ARRAY['" + PATH + "', ' '], format => 'parquet'",
        "The [paths] parameter cannot contain a blank path"
    );
  }

  @Test
  public void testMissingFormat()
  {
    verifyError("paths => ARRAY['" + PATH + "']", "Must provide a value for the [format] parameter");
  }

  @Test
  public void testUnknownFormat()
  {
    verifyError("paths => ARRAY['" + PATH + "'], format => 'avro'", "Format type [avro] for property [format] is not valid");
  }

  @Test
  public void testOptionOfAnotherFormatIsRejected()
  {
    verifyError(
        "paths => ARRAY['" + PATH + "'], format => 'parquet', delimiter => '|'",
        "Format [parquet] does not support parameters [delimiter]"
    );
  }

  @Test
  public void testErrorsIncludeTheReason()
  {
    verifyError("paths => ARRAY['file:///data'], format => 'json'", "Only [hdfs] protocols are allowed");
  }

  private void verifyPlan(String args, List<String> paths, InputFormat format)
  {
    final ExternalDataSource expected = new ExternalDataSource(
        new HdfsInputSource(paths, SystemFields.none(), CONF, new HdfsInputSourceConfig(null)),
        format,
        SIGNATURE
    );
    testIngestionQuery()
        .sql(insertSql(args))
        .authentication(CalciteTests.SUPER_USER_AUTH_RESULT)
        .expectTarget("dst", SIGNATURE)
        .expectResources(dataSourceRead("dst"), dataSourceWrite("dst"), Externals.EXTERNAL_RESOURCE_ACTION)
        .expectQuery(
            newScanQueryBuilder()
                .dataSource(expected)
                .intervals(querySegmentSpec(Filtration.eternity()))
                .columns("x", "y")
                .columnTypes(ColumnType.STRING, ColumnType.LONG)
                .context(PARTITIONED_BY_ALL_TIME_QUERY_CONTEXT)
                .build()
        )
        .verify();
  }

  private void verifyError(String args, String message)
  {
    testIngestionQuery()
        .sql(insertSql(args))
        .authentication(CalciteTests.SUPER_USER_AUTH_RESULT)
        .expectValidationError(messageContains(message))
        .verify();
  }

  private static DruidExceptionMatcher messageContains(String message)
  {
    return DruidExceptionMatcher.invalidInput().expectMessageContains(message);
  }

  private static String insertSql(String args)
  {
    return StringUtils.format(
        """
        INSERT INTO dst
        SELECT * FROM TABLE(HDFS(%s)) EXTEND (x VARCHAR, y BIGINT)
        PARTITIONED BY ALL TIME
        """,
        args
    );
  }

  public static class HdfsComponentSupplier extends IngestionDmlComponentSupplier
  {
    public HdfsComponentSupplier(TempDirProducer tempFolderProducer)
    {
      super(tempFolderProducer);
    }

    @Override
    public DruidModule getCoreModule()
    {
      return DruidModuleCollection.of(
          super.getCoreModule(),
          new HdfsStorageDruidModule(),
          new ParquetExtensionsModule(),
          new OrcExtensionsModule()
      );
    }
  }
}
