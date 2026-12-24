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

package org.apache.druid.testing.embedded.msq;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.datasketches.hll.HllSketch;
import org.apache.datasketches.hll.TgtHllType;
import org.apache.datasketches.quantiles.DoublesSketch;
import org.apache.datasketches.quantiles.UpdateDoublesSketch;
import org.apache.datasketches.theta.UpdateSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketch;
import org.apache.datasketches.tuple.arrayofdoubles.ArrayOfDoublesUpdatableSketchBuilder;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.impl.JsonInputFormat;
import org.apache.druid.data.input.orc.OrcExtensionsModule;
import org.apache.druid.data.input.orc.OrcInputFormat;
import org.apache.druid.data.input.parquet.ParquetExtensionsModule;
import org.apache.druid.data.input.parquet.ParquetInputFormat;
import org.apache.druid.hll.HyperLogLogCollector;
import org.apache.druid.hll.HyperLogLogHash;
import org.apache.druid.indexer.TaskStatus;
import org.apache.druid.indexing.common.task.TaskBuilder;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchMergeAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchModule;
import org.apache.druid.query.aggregation.datasketches.theta.SketchMergeAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.theta.SketchModule;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchAggregatorFactory;
import org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchModule;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountMergeAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap32.Bitmap32ExactCountModule;
import org.apache.druid.query.aggregation.exact.count.bitmap32.RoaringBitmap32Counter;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountMergeAggregatorFactory;
import org.apache.druid.query.aggregation.exact.count.bitmap64.Bitmap64ExactCountModule;
import org.apache.druid.query.aggregation.exact.count.bitmap64.RoaringBitmap64Counter;
import org.apache.druid.query.aggregation.hyperloglog.HyperUniquesAggregatorFactory;
import org.apache.druid.query.http.SqlTaskStatus;
import org.apache.druid.testing.embedded.EmbeddedBroker;
import org.apache.druid.testing.embedded.EmbeddedClusterApis;
import org.apache.druid.testing.embedded.EmbeddedCoordinator;
import org.apache.druid.testing.embedded.EmbeddedDruidCluster;
import org.apache.druid.testing.embedded.EmbeddedHistorical;
import org.apache.druid.testing.embedded.EmbeddedIndexer;
import org.apache.druid.testing.embedded.EmbeddedOverlord;
import org.apache.druid.testing.embedded.junit5.EmbeddedClusterTestBase;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.hive.ql.exec.vector.BytesColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.ColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.LongColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.OrcFile;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroup;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Ingests the same Parquet, ORC and JSON files with native batch ingestion and with MSQ, and checks that both store
 * metric columns with the same type and the same values, and that the two can be merged with each other.
 * <p>
 * The sketch columns of the files hold serialized sketches, as raw binary and as base64 strings.
 */
public class EmbeddedMSQSketchIngestionTest extends EmbeddedClusterTestBase
{
  private static final int NUM_FILES = 2;
  private static final int ROWS_PER_FILE = 60;
  private static final int VALUES_PER_SKETCH = 20;
  private static final int LG_K = 14;

  /**
   * Size of the theta, tuple and quantiles sketches. Large enough for exact results, and small enough for the query
   * buffers of the test cluster.
   */
  private static final int SKETCH_SIZE = 256;

  private static final Map<String, Object> MSQ_CONTEXT = Map.of(
      "maxNumTasks", 3,
      "taskAssignment", "max",
      "finalizeAggregations", false,
      "groupByEnableMultiValueUnnesting", false
  );

  /**
   * Column name to type, one of long, string, binary.
   */
  private static final Map<String, String> COLUMNS = new LinkedHashMap<>();

  static {
    COLUMNS.put("ts", "long");
    COLUMNS.put("dim", "string");
    COLUMNS.put("bitmap64_base64", "string");
    COLUMNS.put("bitmap32_base64", "string");
    COLUMNS.put("hll_raw", "binary");
    COLUMNS.put("hll_base64", "string");
    COLUMNS.put("theta_raw", "binary");
    COLUMNS.put("tuple_base64", "string");
    COLUMNS.put("quantiles_raw", "binary");
    COLUMNS.put("hyper_unique_base64", "string");
  }

  private final EmbeddedOverlord overlord = new EmbeddedOverlord();
  private final EmbeddedCoordinator coordinator = new EmbeddedCoordinator();
  private final EmbeddedIndexer indexer = new EmbeddedIndexer()
      .setServerMemory(500_000_000L)
      .addProperty("druid.worker.capacity", "4");
  private final EmbeddedBroker broker = new EmbeddedBroker().setServerMemory(200_000_000);

  private final Map<String, List<File>> files = new HashMap<>();
  private final Map<String, String> nativeDataSources = new HashMap<>();
  private EmbeddedMSQApis msqApis;

  @Override
  protected EmbeddedDruidCluster createCluster()
  {
    return EmbeddedDruidCluster
        .withEmbeddedDerbyAndZookeeper()
        .useLatchableEmitter()
        .addExtensions(
            ParquetExtensionsModule.class,
            OrcExtensionsModule.class,
            HllSketchModule.class,
            SketchModule.class,
            ArrayOfDoublesSketchModule.class,
            DoublesSketchModule.class,
            Bitmap32ExactCountModule.class,
            Bitmap64ExactCountModule.class
        )
        .addServer(overlord)
        .addServer(coordinator)
        .addServer(indexer)
        .addServer(broker)
        .addServer(new EmbeddedHistorical());
  }

  @BeforeAll
  public void ingestWithNativeBatch() throws IOException
  {
    msqApis = new EmbeddedMSQApis(cluster, overlord);
    final File folder = cluster.getTestFolder().newFolder();

    for (String format : List.of("parquet", "orc", "json")) {
      final List<File> formatFiles = new ArrayList<>();
      for (int i = 0; i < NUM_FILES; i++) {
        final File file = new File(folder, StringUtils.format("data%d.%s", i, format));
        final List<Map<String, Object>> rows = makeRows(i);
        switch (format) {
          case "parquet":
            writeParquet(file, rows);
            break;
          case "orc":
            writeOrc(file, rows);
            break;
          default:
            writeJson(file, rows);
        }

        formatFiles.add(file);
      }

      files.put(format, formatFiles);

      final String nativeDataSource = EmbeddedClusterApis.createTestDatasourceName();
      nativeDataSources.put(format, nativeDataSource);
      cluster.callApi().runTask(
          TaskBuilder.ofTypeIndexParallel()
                     .dataSource(nativeDataSource)
                     .timestampColumn("ts")
                     .dimensions("dim")
                     .granularitySpec("DAY", "DAY", true)
                     .metricAggregates(
                         Stream.of(Metric.values()).map(metric -> metric.nativeFactory).toArray(AggregatorFactory[]::new)
                     )
                     .localInputSourceWithFiles(formatFiles.toArray(new File[0]))
                     .inputFormat(inputFormat(format))
                     .withId(EmbeddedClusterApis.newTaskId(nativeDataSource)),
          overlord
      );
      cluster.callApi().waitForAllSegmentsToBeAvailable(nativeDataSource, coordinator, broker);
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"parquet", "orc", "json"})
  public void testRollup(String format)
  {
    runMsq(rollupSql(format));
    for (Metric metric : Metric.values()) {
      verifySameMetricAsNative(format, metric);
    }
  }

  /**
   * Stores one sketch per input row. Some rows have no sketch.
   */
  @ParameterizedTest
  @ValueSource(strings = {"parquet", "orc", "json"})
  public void testNoRollup(String format)
  {
    runMsq(
        StringUtils.format(
            """
            REPLACE INTO "%s" OVERWRITE ALL
            SELECT MILLIS_TO_TIMESTAMP("ts") AS __time, "dim", %s
            FROM %s
            PARTITIONED BY DAY
            """,
            dataSource,
            Stream.of(Metric.values())
                  .map(metric -> "\"" + metric.inputColumn + "\" AS \"" + metric.name() + "\"")
                  .collect(Collectors.joining(", ")),
            extern(format)
        )
    );
    Assertions.assertEquals(
        String.valueOf(NUM_FILES * ROWS_PER_FILE),
        cluster.runSql("SELECT COUNT(*) FROM \"%s\"", dataSource)
    );
    for (Metric metric : Metric.values()) {
      verifySameMetricAsNative(format, metric);
    }
  }

  private String rollupSql(String format)
  {
    return StringUtils.format(
        """
        REPLACE INTO "%s" OVERWRITE ALL
        SELECT TIME_FLOOR(MILLIS_TO_TIMESTAMP("ts"), 'P1D') AS __time, "dim", %s
        FROM %s
        GROUP BY 1, 2
        PARTITIONED BY DAY
        """,
        dataSource,
        Stream.of(Metric.values())
              .map(metric -> metric.msqSql + " AS \"" + metric.name() + "\"")
              .collect(Collectors.joining(", ")),
        extern(format)
    );
  }

  private void verifySameMetricAsNative(String format, Metric metric)
  {
    final String nativeDataSource = nativeDataSources.get(format);

    Assertions.assertEquals(columnType(nativeDataSource, metric), columnType(dataSource, metric));

    final String query =
        """
        SELECT TIME_FORMAT(TIME_FLOOR(__time, 'P1D'), 'yyyy-MM-dd'), "dim", %s
        FROM %s
        GROUP BY 1, 2
        ORDER BY 1, 2
        """;
    final String expected = cluster.runSql(query, metric.querySql, "\"" + nativeDataSource + "\"");
    Assertions.assertEquals(6, expected.split("\n").length, expected);
    Assertions.assertEquals(expected, cluster.runSql(query, metric.querySql, "\"" + dataSource + "\""));

    if (metric.distinct) {
      // The same values in native and MSQ segments count once.
      Assertions.assertEquals(
          expected,
          cluster.runSql(
              query,
              metric.querySql,
              StringUtils.format(
                  """
                  (SELECT __time, "dim", "%1$s" FROM "%2$s"
                   UNION ALL
                   SELECT __time, "dim", "%1$s" FROM "%3$s")
                  """,
                  metric.name(),
                  nativeDataSource,
                  dataSource
              )
          )
      );
    }
  }

  private void runMsq(String sql)
  {
    final SqlTaskStatus submitted = msqApis.submitTaskSql(MSQ_CONTEXT, "%s", sql);
    final TaskStatus status =
        cluster.callApi().waitForTaskToFinish(submitted.getTaskId(), overlord.latchableEmitter());
    Assertions.assertTrue(status.isSuccess(), () -> sql + "\nfailed with: " + status.getErrorMsg());
    cluster.callApi().waitForAllSegmentsToBeAvailable(dataSource, coordinator, broker);
  }

  private String columnType(String table, Metric metric)
  {
    return cluster.runSql(
        """
        SELECT DATA_TYPE, CAST(JDBC_TYPE AS VARCHAR) FROM INFORMATION_SCHEMA.COLUMNS
        WHERE TABLE_NAME = '%s' AND COLUMN_NAME = '%s'
        """,
        table,
        metric.name()
    );
  }

  private String extern(String format)
  {
    final String fileList =
        files.get(format).stream().map(file -> "\"" + file.getAbsolutePath() + "\"").collect(Collectors.joining(","));
    final String sketchColumns =
        Stream.of(Metric.values())
              .map(metric -> "\"" + metric.inputColumn + "\" TYPE('COMPLEX<" + metric.inputType + ">')")
              .collect(Collectors.joining(", "));
    return StringUtils.format(
        """
        TABLE(EXTERN('{"type":"local","files":[%s]}', '{"type":"%s"}'))
        EXTEND ("ts" BIGINT, "dim" VARCHAR, %s)
        """,
        fileList,
        format,
        sketchColumns
    );
  }

  private static InputFormat inputFormat(String format)
  {
    switch (format) {
      case "parquet":
        return new ParquetInputFormat(null, null, new Configuration());
      case "orc":
        return new OrcInputFormat(null, null, new Configuration());
      default:
        return new JsonInputFormat(null, null, null, null, null);
    }
  }

  /**
   * Every sketch covers {@link #VALUES_PER_SKETCH} ids from the id of its row on, so the sketches of different rows
   * and files overlap. Some rows have no sketch.
   */
  private static List<Map<String, Object>> makeRows(int file)
  {
    final List<Map<String, Object>> rows = new ArrayList<>();
    for (int i = 0; i < ROWS_PER_FILE; i++) {
      final long id = i * 7L + file * 3L;
      final Map<String, Object> row = new HashMap<>();
      row.put("ts", DateTimes.of("2026-12-01").getMillis() + (i % 2) * 86_400_000L + i * 1000L);
      row.put("dim", "d" + (i % 3));

      if (i % 10 != 5) {
        final RoaringBitmap64Counter bitmap64 = new RoaringBitmap64Counter();
        final RoaringBitmap32Counter bitmap32 = new RoaringBitmap32Counter();
        final HllSketch hll = new HllSketch(LG_K, TgtHllType.HLL_4);
        final UpdateSketch theta = UpdateSketch.builder().build();
        final ArrayOfDoublesUpdatableSketch tuple = new ArrayOfDoublesUpdatableSketchBuilder().build();
        final UpdateDoublesSketch quantiles = DoublesSketch.builder().setK(SKETCH_SIZE).build();
        final HyperLogLogCollector hyperUnique = HyperLogLogCollector.makeLatestCollector();
        for (int j = 0; j < VALUES_PER_SKETCH; j++) {
          bitmap64.add(10_000_000_000L + id + j);
          bitmap32.add((int) id + j);
          hll.update(id + j);
          theta.update(id + j);
          tuple.update(id + j, new double[]{1.0});
          quantiles.update(id + j);
          hyperUnique.add(HyperLogLogHash.getDefault().hash(String.valueOf(id + j)));
        }

        row.put("bitmap64_base64", StringUtils.encodeBase64String(toBytes(bitmap64.toByteBuffer())));
        row.put("bitmap32_base64", StringUtils.encodeBase64String(toBytes(bitmap32.toByteBuffer())));
        row.put("hll_raw", hll.toCompactByteArray());
        row.put("hll_base64", StringUtils.encodeBase64String(hll.toCompactByteArray()));
        row.put("theta_raw", theta.compact().toByteArray());
        row.put("tuple_base64", StringUtils.encodeBase64String(tuple.compact().toByteArray()));
        row.put("quantiles_raw", quantiles.toByteArray());
        row.put("hyper_unique_base64", StringUtils.encodeBase64String(hyperUnique.toByteArray()));
      }

      rows.add(row);
    }

    return rows;
  }

  private static byte[] toBytes(ByteBuffer buffer)
  {
    final byte[] bytes = new byte[buffer.remaining()];
    buffer.duplicate().get(bytes);
    return bytes;
  }

  private static void writeJson(File file, List<Map<String, Object>> rows) throws IOException
  {
    final ObjectMapper mapper = new ObjectMapper();
    final StringBuilder lines = new StringBuilder();
    for (Map<String, Object> row : rows) {
      // Jackson writes byte[] as base64
      lines.append(mapper.writeValueAsString(row)).append('\n');
    }

    Files.write(file.toPath(), lines.toString().getBytes(StandardCharsets.UTF_8));
  }

  private static void writeParquet(File file, List<Map<String, Object>> rows) throws IOException
  {
    final MessageType schema = MessageTypeParser.parseMessageType(
        COLUMNS.entrySet().stream().map(
            column -> {
              switch (column.getValue()) {
                case "long":
                  return "optional int64 " + column.getKey() + ";";
                case "string":
                  return "optional binary " + column.getKey() + " (STRING);";
                default:
                  return "optional binary " + column.getKey() + ";";
              }
            }
        ).collect(Collectors.joining("\n", "message row {\n", "\n}"))
    );
    try (ParquetWriter<Group> writer = ExampleParquetWriter.builder(new Path(file.toURI()))
                                                           .withType(schema)
                                                           .withConf(new Configuration())
                                                           .build()) {
      for (Map<String, Object> row : rows) {
        final Group group = new SimpleGroup(schema);
        for (String column : COLUMNS.keySet()) {
          final Object value = row.get(column);
          if (value instanceof Long) {
            group.add(column, (long) value);
          } else if (value instanceof String) {
            group.add(column, (String) value);
          } else if (value != null) {
            group.add(column, Binary.fromConstantByteArray((byte[]) value));
          }
        }

        writer.write(group);
      }
    }
  }

  private static void writeOrc(File file, List<Map<String, Object>> rows) throws IOException
  {
    final TypeDescription schema = TypeDescription.fromString(
        COLUMNS.entrySet().stream().map(
            column -> column.getKey() + ":" + ("long".equals(column.getValue()) ? "bigint" : column.getValue())
        ).collect(Collectors.joining(",", "struct<", ">"))
    );
    try (Writer writer = OrcFile.createWriter(
        new Path(file.toURI()),
        OrcFile.writerOptions(new Configuration()).setSchema(schema)
    )) {
      final VectorizedRowBatch batch = schema.createRowBatch(rows.size());
      for (Map<String, Object> row : rows) {
        final int rowNum = batch.size++;
        int columnNum = 0;
        for (String column : COLUMNS.keySet()) {
          final ColumnVector vector = batch.cols[columnNum++];
          final Object value = row.get(column);
          if (value == null) {
            vector.noNulls = false;
            vector.isNull[rowNum] = true;
          } else if (value instanceof Long) {
            ((LongColumnVector) vector).vector[rowNum] = (long) value;
          } else {
            ((BytesColumnVector) vector).setVal(
                rowNum,
                value instanceof String ? StringUtils.toUtf8((String) value) : (byte[]) value
            );
          }
        }
      }

      writer.addRowBatch(batch);
    }
  }

  public enum Metric
  {
    bitmap64(
        new Bitmap64ExactCountMergeAggregatorFactory("bitmap64", "bitmap64_base64"),
        "bitmap64_base64",
        "Bitmap64ExactCount",
        "BITMAP64_EXACT_COUNT(\"bitmap64_base64\")",
        "BITMAP64_EXACT_COUNT(\"bitmap64\")",
        true
    ),
    bitmap32(
        new Bitmap32ExactCountMergeAggregatorFactory("bitmap32", "bitmap32_base64"),
        "bitmap32_base64",
        "Bitmap32ExactCount",
        "BITMAP32_EXACT_COUNT(\"bitmap32_base64\")",
        "BITMAP32_EXACT_COUNT(\"bitmap32\")",
        true
    ),
    hll_merge_raw(
        new HllSketchMergeAggregatorFactory("hll_merge_raw", "hll_raw", LG_K, "HLL_4", null, true, true),
        "hll_raw",
        "HLLSketchMerge",
        "DS_HLL(\"hll_raw\", " + LG_K + ", 'HLL_4')",
        "APPROX_COUNT_DISTINCT_DS_HLL(\"hll_merge_raw\", " + LG_K + ")",
        true
    ),
    hll_merge_base64(
        new HllSketchMergeAggregatorFactory("hll_merge_base64", "hll_base64", LG_K, "HLL_4", null, true, true),
        "hll_base64",
        "HLLSketchBuild",
        "DS_HLL(\"hll_base64\", " + LG_K + ", 'HLL_4')",
        "APPROX_COUNT_DISTINCT_DS_HLL(\"hll_merge_base64\", " + LG_K + ")",
        true
    ),
    theta(
        new SketchMergeAggregatorFactory("theta", "theta_raw", SKETCH_SIZE, null, true, null),
        "theta_raw",
        "thetaSketch",
        "DS_THETA(\"theta_raw\", " + SKETCH_SIZE + ")",
        "APPROX_COUNT_DISTINCT_DS_THETA(\"theta\", " + SKETCH_SIZE + ")",
        true
    ),
    tuple(
        new ArrayOfDoublesSketchAggregatorFactory("tuple", "tuple_base64", SKETCH_SIZE, null, null),
        "tuple_base64",
        "arrayOfDoublesSketch",
        "DS_TUPLE_DOUBLES(\"tuple_base64\", " + SKETCH_SIZE + ")",
        "DS_TUPLE_DOUBLES_METRICS_SUM_ESTIMATE(DS_TUPLE_DOUBLES(\"tuple\", " + SKETCH_SIZE + "))",
        false
    ),
    quantiles(
        new DoublesSketchAggregatorFactory("quantiles", "quantiles_raw", SKETCH_SIZE),
        "quantiles_raw",
        "quantilesDoublesSketch",
        "DS_QUANTILES_SKETCH(\"quantiles_raw\", " + SKETCH_SIZE + ")",
        "DS_GET_QUANTILES(DS_QUANTILES_SKETCH(\"quantiles\", " + SKETCH_SIZE + "), 0.1, 0.5, 0.9)",
        false
    ),
    hyper_unique(
        new HyperUniquesAggregatorFactory("hyper_unique", "hyper_unique_base64", true, true),
        "hyper_unique_base64",
        "hyperUnique",
        "APPROX_COUNT_DISTINCT_BUILTIN(\"hyper_unique_base64\")",
        "APPROX_COUNT_DISTINCT_BUILTIN(\"hyper_unique\")",
        true
    );

    private final AggregatorFactory nativeFactory;
    private final String inputColumn;
    private final String inputType;
    private final String msqSql;
    private final String querySql;
    private final boolean distinct;

    /**
     * @param nativeFactory aggregator of native ingestion
     * @param inputColumn   column of the files
     * @param inputType     complex type that the column is declared with in EXTERN
     * @param msqSql        aggregation that gives the same metric in MSQ
     * @param querySql      aggregation that gives a readable result for the metric
     * @param distinct      whether the result stays the same if the same values are added again
     */
    Metric(
        AggregatorFactory nativeFactory,
        String inputColumn,
        String inputType,
        String msqSql,
        String querySql,
        boolean distinct
    )
    {
      this.nativeFactory = nativeFactory;
      this.inputColumn = inputColumn;
      this.inputType = inputType;
      this.msqSql = msqSql;
      this.querySql = querySql;
      this.distinct = distinct;
    }
  }
}
