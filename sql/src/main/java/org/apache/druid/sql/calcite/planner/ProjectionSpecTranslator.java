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

package org.apache.druid.sql.calcite.planner;

import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.druid.catalog.model.ClusteredValueGroupsBaseTableMetadata;
import org.apache.druid.catalog.model.ColumnSpec;
import org.apache.druid.catalog.model.Columns;
import org.apache.druid.catalog.model.DatasourceBaseTableMetadata;
import org.apache.druid.catalog.model.RollupTableBaseTableMetadata;
import org.apache.druid.catalog.model.TableBaseTableMetadata;
import org.apache.druid.data.input.impl.AggregateProjectionSpec;
import org.apache.druid.data.input.impl.DimensionSchema;
import org.apache.druid.data.input.impl.RollupBaseTableProjectionSpec;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularities;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.query.DataSource;
import org.apache.druid.query.Query;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.TableDataSource;
import org.apache.druid.query.aggregation.AggregatorFactory;
import org.apache.druid.query.aggregation.PostAggregator;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.dimension.DefaultDimensionSpec;
import org.apache.druid.query.dimension.DimensionSpec;
import org.apache.druid.query.filter.AndDimFilter;
import org.apache.druid.query.filter.DimFilter;
import org.apache.druid.query.filter.RangeFilter;
import org.apache.druid.query.groupby.GroupByQuery;
import org.apache.druid.query.scan.ScanQuery;
import org.apache.druid.query.timeseries.TimeseriesQuery;
import org.apache.druid.segment.VirtualColumn;
import org.apache.druid.segment.VirtualColumns;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.segment.virtual.ExpressionVirtualColumn;
import org.apache.druid.server.security.AuthorizationResult;
import org.apache.druid.server.security.NoopEscalator;
import org.apache.druid.sql.calcite.rel.DruidQuery;
import org.apache.druid.sql.calcite.rel.Grouping;
import org.apache.druid.sql.calcite.table.DatasourceTable;
import org.apache.druid.sql.calcite.table.DatasourceTable.PhysicalDatasourceMetadata;
import org.apache.druid.sql.calcite.table.DruidTable;
import org.apache.druid.utils.CollectionUtils;
import org.joda.time.Interval;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Turns the SQL body of a projection definition into the {@link AggregateProjectionSpec} the catalog stores.
 * <p>
 * The body is planned through the normal pipeline against the columns the enclosing statement declares, and the
 * specification is lifted out of the resulting native query. Going through the planner is the point: a projection is
 * only useful if it matches the queries the planner generates at query time, and that agreement is guaranteed when
 * the same machinery produces both. It also means aggregators contributed by extensions work without a second
 * registry.
 */
public class ProjectionSpecTranslator
{
  /**
   * The reserved projection name that describes the table's own physical layout.
   */
  public static final String BASE_PROJECTION_NAME = "__base";

  /**
   * Reported for a body that computes over its aggregates. Only the aggregators themselves are storable, and the
   * combining form of an expression over them does not exist.
   */
  private static final String COMPUTED_OVER_AGGREGATES =
      "its body computes an expression over aggregates, which a projection cannot store. Store the aggregates"
      + " themselves instead, for example SUM(x) and COUNT(x) rather than AVG(x)";

  /**
   * Reported for a body that computes over its grouping. What is stored is the grouping column itself, so a value
   * derived from it has nowhere to go.
   */
  private static final String COMPUTED_OVER_GROUPING =
      "its body computes an expression over the grouping, which a projection cannot store. Store the grouping columns"
      + " themselves instead, for example MV_TO_ARRAY(x) AS x rather than ARRAY_TO_MV(MV_TO_ARRAY(x)) AS x";

  /**
   * Overrides applied on top of the statement's own context, so that planning is deterministic in the shapes the lift
   * understands: no timeseries or topN rewrite to hide the grouping columns, and no approximation choices that depend
   * on unrelated configuration. These win over anything the statement set.
   */
  private static final Map<String, Object> CONTEXT = QueryContext.builder()
      .put(QueryContextParameters.SQL_USE_GRANULARITY, false)
      .put(QueryContextParameters.ENABLE_TIME_BOUNDARY_PLANNING, false)
      .put(QueryContextParameters.USE_APPROXIMATE_TOP_N, false)
      .toMap();

  private final PlannerFactory plannerFactory;
  private final QueryContext queryContext;

  /**
   * @param queryContext the context of the statement being planned, including anything its {@code SET} clauses set.
   *                     A projection body is planned by the same machinery as the query it is meant to serve, which
   *                     is what makes the two agree structurally, so it is planned under the same context too. Only
   *                     parameters that affect planning can change the stored definition; execution-time parameters
   *                     reach the nested planner but have nothing to act on, since the body is planned and lifted
   *                     rather than run.
   */
  public ProjectionSpecTranslator(PlannerFactory plannerFactory, QueryContext queryContext)
  {
    this.plannerFactory = plannerFactory;
    this.queryContext = queryContext;
  }

  /**
   * Translate one projection definition.
   *
   * @param tableName the table the projection belongs to
   * @param columns   the table's declared columns, which are the only ones the body may reference
   */
  public AggregateProjectionSpec translate(
      final String tableName,
      final List<ColumnSpec> columns,
      final String projectionName,
      final SqlSelect body
  )
  {
    rejectSubqueries(projectionName, body);

    final DruidQuery druidQuery = planBody(tableName, columns, projectionName, body);
    return lift(projectionName, tableName, druidQuery);
  }

  /**
   * Translate the reserved base-table projection, which describes the physical layout of the table itself rather
   * than an additional aggregate.
   * <p>
   * The body enumerates the table's columns in the order segments store them, so it must name every declared column,
   * in declared order. With {@code CLUSTERED BY} the layout is a clustered base table, and an item written as
   * {@code <expr> AS <name>} makes that column computed at ingest time: the expression becomes a virtual column
   * materializing the declared column, which is why the declared type has to match what the expression produces.
   * Without {@code CLUSTERED BY} the layout is a plain table, which stores columns as they arrive; the only
   * expression it accepts is {@code TIME_FLOOR(__time, <period>)} selected as {@code __time}, which becomes the
   * table's query granularity (carried as the granularity virtual column of the spec).
   * <p>
   * A body with {@code GROUP BY} declares the rollup layout: the body is the query that rolls the table up onto
   * itself. A grouping output is a declared column referenced as itself (or the {@code TIME_FLOOR} of {@code __time}),
   * and an aggregate output becomes the aggregator that fills the declared metric column it is named for, reading the
   * column it fills, since aggregating a stored rollup table is done with the combining form of its aggregators.
   *
   * @param clusteredBy the columns segments are clustered on, which must be the leading prefix of the column list;
   *                    null selects the plain-table (or, with GROUP BY, the rollup) layout
   */
  public DatasourceBaseTableMetadata translateBaseTable(
      final String tableName,
      final List<ColumnSpec> columns,
      final SqlSelect body,
      @Nullable final SqlNodeList clusteredBy
  )
  {
    if (body.getWhere() != null) {
      throw invalid(
          BASE_PROJECTION_NAME,
          "its body filters. The base table stores every ingested row, so it cannot filter"
      );
    }
    rejectSubqueries(BASE_PROJECTION_NAME, body);

    final DatasourceBaseTableMetadata metadata;
    if (body.getGroup() != null) {
      // A GROUP BY body declares the rollup layout: rows with identical grouping values aggregate into one.
      if (clusteredBy != null) {
        throw invalid(
            BASE_PROJECTION_NAME,
            "its body groups and declares CLUSTERED BY. A clustered base table stores every ingested row, so a base"
            + " table is either clustered or rollup, not both"
        );
      }
      metadata = liftRollupBaseTable(tableName, columns, planBody(tableName, columns, BASE_PROJECTION_NAME, body));
    } else {
      final DruidQuery druidQuery = planBody(tableName, columns, BASE_PROJECTION_NAME, body);
      final List<ComputedColumn> computed = liftComputedColumns(columns, druidQuery);
      if (clusteredBy == null) {
        metadata = new TableBaseTableMetadata(plainTableVirtualColumns(computed), null);
      } else {
        // liftComputedColumns already verified that the body plans to a scan.
        final VirtualColumns planned = druidQuery.getQuery().getVirtualColumns();
        metadata = new ClusteredValueGroupsBaseTableMetadata(
            clusteringColumns(clusteredBy),
            materializedVirtualColumns(computed, planned, columns),
            null
        );
      }
    }

    // Derive the physical spec now. The catalog does this too when the write lands, but doing it here attributes
    // layout problems to the statement that caused them rather than to a Coordinator round trip.
    try {
      metadata.createSpec(columns);
    }
    catch (DruidException e) {
      throw contextualize(BASE_PROJECTION_NAME, e);
    }
    return metadata;
  }

  /**
   * A computed column of a plain (non-clustered) base table can only be the table's query granularity.
   */
  private static VirtualColumns plainTableVirtualColumns(final List<ComputedColumn> computed)
  {
    final List<VirtualColumn> virtualColumns = new ArrayList<>();
    for (ComputedColumn column : computed) {
      if (!ColumnHolder.TIME_COLUMN_NAME.equals(column.declaredName)) {
        throw invalid(
            BASE_PROJECTION_NAME,
            StringUtils.format(
                "its column [%s] is computed by an expression. Computed columns are not supported; compute the column"
                + " at ingestion time instead",
                column.declaredName
            )
        );
      }
      final Granularity granularity = Granularities.fromTimeVirtualColumn(column.virtualColumn);
      if (granularity == null) {
        throw invalid(
            BASE_PROJECTION_NAME,
            StringUtils.format(
                "it computes [%s] with an expression that is not a granularity. A base table computes [%s] only as"
                + " TIME_FLOOR(%s, <period>), which declares the table's query granularity",
                ColumnHolder.TIME_COLUMN_NAME,
                ColumnHolder.TIME_COLUMN_NAME,
                ColumnHolder.TIME_COLUMN_NAME
            )
        );
      }
      virtualColumns.add(Granularities.toVirtualColumn(granularity, Granularities.GRANULARITY_VIRTUAL_COLUMN_NAME));
    }
    return VirtualColumns.create(virtualColumns);
  }

  /**
   * The clustered write path materializes computed columns: each planned virtual column is stored under the name of
   * the declared column it fills, together with its dependency closure. The planner composes specialized virtual
   * columns by reference so the intermediaries a materialized column reads are carried into the spec under those
   * synthetic names, as unstored inputs of the columns they feed. Only the materialized roots are renamed.
   */
  private static VirtualColumns materializedVirtualColumns(
      final List<ComputedColumn> computed,
      final VirtualColumns planned,
      final List<ColumnSpec> columns
  )
  {
    final Set<String> declared = new HashSet<>();
    for (ColumnSpec column : columns) {
      declared.add(column.name());
    }
    final List<VirtualColumn> materialized = new ArrayList<>(computed.size());
    final Map<String, VirtualColumn> intermediaries = new LinkedHashMap<>();
    for (ComputedColumn column : computed) {
      if (!column.virtualColumn.supportsOutputNameRewrite()) {
        throw invalid(
            BASE_PROJECTION_NAME,
            "column [" + column.declaredName + "] is computed by an expression the base table cannot store"
        );
      }
      materialized.add(column.virtualColumn.withOutputName(column.declaredName));
      collectDependencies(column.virtualColumn, planned, declared, intermediaries);
    }
    materialized.addAll(intermediaries.values());
    return VirtualColumns.create(materialized);
  }

  /**
   * Collects the planned virtual columns that {@code root} (transitively) reads by synthetic name. A required column
   * that is declared is a stored column reference and needs nothing; one that names a planned virtual column is an
   * intermediary to carry along; anything else is left for the spec's own validation to report.
   */
  private static void collectDependencies(
      final VirtualColumn root,
      final VirtualColumns planned,
      final Set<String> declared,
      final Map<String, VirtualColumn> intermediaries
  )
  {
    for (String input : root.requiredColumns()) {
      if (declared.contains(input) || intermediaries.containsKey(input)) {
        continue;
      }
      final VirtualColumn dependency = planned.getVirtualColumn(input);
      if (dependency == null) {
        continue;
      }
      intermediaries.put(input, dependency);
      collectDependencies(dependency, planned, declared, intermediaries);
    }
  }

  /**
   * Whether {@code virtualColumn} is {@code MV_TO_ARRAY(declared)}, which groups a column's values as one set
   * instead of one at a time and so declares the column to hold more than one value per row. The column is still
   * stored as the table declares it; this says only how rows are grouped onto it, which is why it becomes a carrier
   * on the spec rather than a computed column.
   */
  private static boolean declaresMultiValued(VirtualColumn virtualColumn, String declared)
  {
    if (!(virtualColumn instanceof ExpressionVirtualColumn)) {
      return false;
    }
    return RollupBaseTableProjectionSpec.toMultiValueVirtualColumn(declared)
                                        .getParsedExpression()
                                        .get()
                                        .equals(((ExpressionVirtualColumn) virtualColumn).getParsedExpression().get());
  }

  /**
   * Lift a GROUP BY body into the rollup layout's metadata. The body plans like an aggregate projection body, and its
   * outputs must name every declared column in declared order: an output backed by a grouping dimension must reference
   * the declared column itself (or {@code TIME_FLOOR(__time, <period>) AS __time}, which becomes the query
   * granularity carrier) and an output backed by an aggregate becomes the aggregator filling the declared metric
   * column it is named for.
   */
  private static RollupTableBaseTableMetadata liftRollupBaseTable(
      final String tableName,
      final List<ColumnSpec> columns,
      final DruidQuery druidQuery
  )
  {
    final PlannedAggregation planned = plannedAggregation(BASE_PROJECTION_NAME, tableName, druidQuery);
    if (planned.virtualColumnsAndFilter.filter(BASE_PROJECTION_NAME) != null) {
      throw invalid(BASE_PROJECTION_NAME, "its body filters. The base table stores every ingested row");
    }
    rejectComputedColumns(BASE_PROJECTION_NAME, druidQuery, planned);

    final List<String> outputNames = druidQuery.getOutputRowType().getFieldNames();
    if (outputNames.size() != columns.size()) {
      throw invalid(
          BASE_PROJECTION_NAME,
          StringUtils.format(
              "it selects %d column(s) but the table declares %d. The body lists the columns in the order segments"
              + " store them, so it must name every declared column",
              outputNames.size(),
              columns.size()
          )
      );
    }

    final Map<String, DimensionSpec> dimensionsByInternalName = new HashMap<>();
    for (DimensionSpec dimension : planned.dimensions) {
      dimensionsByInternalName.put(dimension.getOutputName(), dimension);
    }
    final Map<String, AggregatorFactory> aggregatorsByInternalName = new HashMap<>();
    for (AggregatorFactory aggregator : planned.aggregators) {
      aggregatorsByInternalName.put(aggregator.getName(), aggregator);
    }

    final RowSignature sources = druidQuery.getOutputRowSignature();
    final List<VirtualColumn> carrier = new ArrayList<>(1);
    final List<AggregatorFactory> aggregators = new ArrayList<>(planned.aggregators.size());
    for (int i = 0; i < columns.size(); i++) {
      final String declared = columns.get(i).name();
      if (!declared.equals(outputNames.get(i))) {
        throw invalid(
            BASE_PROJECTION_NAME,
            StringUtils.format(
                "its column %d is [%s] but the table declares [%s] there. The body lists the columns in the order"
                + " segments store them",
                i + 1,
                outputNames.get(i),
                declared
            )
        );
      }
      final String source = sources.getColumnName(i);
      final AggregatorFactory aggregator = aggregatorsByInternalName.get(source);
      if (aggregator != null) {
        aggregators.add(aggregator.withName(declared));
        continue;
      }
      final DimensionSpec dimension = dimensionsByInternalName.get(source);
      if (!(dimension instanceof DefaultDimensionSpec)) {
        throw invalid(
            BASE_PROJECTION_NAME,
            "its grouping column [" + declared + "] is not a plain column reference"
        );
      }
      final String grouped = dimension.getDimension();
      if (grouped.equals(declared)) {
        // A grouping column referenced as itself: derived from the declared column by the catalog, nothing to lift.
        continue;
      }
      final VirtualColumn virtualColumn =
          planned.virtualColumnsAndFilter.virtualColumns.getVirtualColumn(grouped);
      if (ColumnHolder.TIME_COLUMN_NAME.equals(declared) && virtualColumn != null) {
        final Granularity granularity = Granularities.fromTimeVirtualColumn(virtualColumn);
        if (granularity == null) {
          throw invalid(
              BASE_PROJECTION_NAME,
              StringUtils.format(
                  "it computes [%s] with an expression that is not a granularity. A base table computes [%s] only as"
                  + " TIME_FLOOR(%s, <period>), which declares the table's query granularity",
                  ColumnHolder.TIME_COLUMN_NAME,
                  ColumnHolder.TIME_COLUMN_NAME,
                  ColumnHolder.TIME_COLUMN_NAME
              )
          );
        }
        carrier.add(Granularities.toVirtualColumn(granularity, Granularities.GRANULARITY_VIRTUAL_COLUMN_NAME));
      } else if (virtualColumn != null && declaresMultiValued(virtualColumn, declared)) {
        carrier.add(RollupBaseTableProjectionSpec.toMultiValueVirtualColumn(declared));
      } else if (virtualColumn != null) {
        throw invalid(
            BASE_PROJECTION_NAME,
            StringUtils.format(
                "its column [%s] is computed by an expression. Computed columns are not supported; compute the column"
                + " at ingestion time instead, or write MV_TO_ARRAY(%s) to declare that [%s] holds more than one"
                + " value per row",
                declared,
                declared,
                declared
            )
        );
      } else {
        throw invalid(
            BASE_PROJECTION_NAME,
            StringUtils.format(
                "its column %d groups [%s] but declares it as [%s]. A grouping column is stored under the name it"
                + " groups, so nothing would fill [%s]",
                i + 1,
                grouped,
                declared,
                declared
            )
        );
      }
    }
    return new RollupTableBaseTableMetadata(
        VirtualColumns.create(carrier),
        aggregators.toArray(new AggregatorFactory[0]),
        null
    );
  }

  private static List<String> clusteringColumns(@Nullable final SqlNodeList clusteredBy)
  {
    if (clusteredBy == null) {
      return Collections.emptyList();
    }
    final List<String> names = new ArrayList<>(clusteredBy.size());
    for (SqlNode node : clusteredBy) {
      if (!(node instanceof SqlIdentifier) || !((SqlIdentifier) node).isSimple()) {
        throw invalid(
            BASE_PROJECTION_NAME,
            "its CLUSTERED BY names [" + node + "], which is not a column. Segments are clustered on stored columns;"
            + " to cluster on a computed value, declare it as a column of the table"
        );
      }
      names.add(((SqlIdentifier) node).getSimple());
    }
    return names;
  }

  /**
   * A body item written as {@code <expr> AS <name>}: the declared column it fills, paired with the planned virtual
   * column that computes it. The virtual column is exactly what the planner would generate for the same expression in
   * a query — including specializations such as the nested-field virtual column — so a layout can interpret it before
   * deciding how (or whether) to store it, and what it stores matches what queries plan.
   */
  private static final class ComputedColumn
  {
    private final String declaredName;
    private final VirtualColumn virtualColumn;

    private ComputedColumn(String declaredName, VirtualColumn virtualColumn)
    {
      this.declaredName = declaredName;
      this.virtualColumn = virtualColumn;
    }
  }

  /**
   * Pair the planned output with the declared columns and lift the expressions behind the computed ones.
   * <p>
   * The planner names its virtual columns {@code v0}, {@code v1}, ...; each is paired with the declared column it
   * fills, which is what makes it a materialized column rather than an anonymous intermediate.
   */
  private static List<ComputedColumn> liftComputedColumns(
      final List<ColumnSpec> columns,
      final DruidQuery druidQuery
  )
  {
    final Query<?> query = druidQuery.getQuery();
    if (!(query instanceof ScanQuery)) {
      throw invalid(
          BASE_PROJECTION_NAME,
          "its body does not select rows directly. The base table stores every ingested row as it arrives"
      );
    }
    final RowSignature sources = druidQuery.getOutputRowSignature();
    final List<String> outputNames = druidQuery.getOutputRowType().getFieldNames();

    if (outputNames.size() != columns.size()) {
      throw invalid(
          BASE_PROJECTION_NAME,
          StringUtils.format(
              "it selects %d column(s) but the table declares %d. The body lists the columns in the order segments"
              + " store them, so it must name every declared column",
              outputNames.size(),
              columns.size()
          )
      );
    }

    final VirtualColumns planned = query.getVirtualColumns();
    final List<ComputedColumn> computed = new ArrayList<>();
    for (int i = 0; i < columns.size(); i++) {
      final String declared = columns.get(i).name();
      if (!declared.equals(outputNames.get(i))) {
        throw invalid(
            BASE_PROJECTION_NAME,
            StringUtils.format(
                "its column %d is [%s] but the table declares [%s] there. The body lists the columns in the order"
                + " segments store them",
                i + 1,
                outputNames.get(i),
                declared
            )
        );
      }
      final String source = sources.getColumnName(i);
      final VirtualColumn virtualColumn = planned.getVirtualColumn(source);
      if (virtualColumn == null) {
        if (!source.equals(declared)) {
          throw invalid(
              BASE_PROJECTION_NAME,
              StringUtils.format(
                  "its column %d selects [%s] but declares it as [%s]. A base table column is either ingested under"
                  + " its own name or computed by an expression, so nothing would materialize [%s]",
                  i + 1,
                  source,
                  declared,
                  declared
              )
          );
        }
        // A plain reference: the column is ingested as it arrives.
        continue;
      }
      computed.add(new ComputedColumn(declared, virtualColumn));
    }
    return computed;
  }

  /**
   * Plan the body against a table built from the declared columns. The table is synthesized rather than looked up
   * because for {@code CREATE TABLE} it does not exist yet, and for {@code ALTER TABLE} the statement's own columns
   * are what the projection must agree with, not whatever a possibly stale cache holds.
   */
  private DruidQuery planBody(
      final String tableName,
      final List<ColumnSpec> columns,
      final String projectionName,
      final SqlSelect body
  )
  {
    final SqlSelect query = (SqlSelect) body.clone(body.getParserPosition());
    query.setFrom(new SqlIdentifier(tableName, SqlParserPos.ZERO));

    final ProjectionSqlEngine engine = new ProjectionSqlEngine();
    final String sql = query.toString();
    final QueryContext context = queryContext.override(CONTEXT);
    try (DruidPlanner planner = plannerFactory.createPlannerForTable(
        engine,
        sql,
        query,
        NoopEscalator.getInstance().createEscalatedAuthenticationResult(),
        context,
        tableName,
        tableFor(tableName, columns)
    )) {
      planner.validate();
      planner.authorize(ra -> AuthorizationResult.ALLOW_NO_RESTRICTION, Collections.emptySet());
      planner.plan().run();
    }
    catch (DruidException e) {
      throw contextualize(projectionName, e);
    }
    return engine.captured();
  }

  /**
   * Build the table the body is planned against. Mirrors how a catalog-only table is presented to the planner:
   * declared columns in declared order, with {@code __time} supplied if the statement did not declare it.
   */
  private static DruidTable tableFor(final String tableName, final List<ColumnSpec> columns)
  {
    RowSignature.Builder builder = RowSignature.builder();
    boolean hasTime = false;
    for (ColumnSpec column : columns) {
      ColumnType type = Columns.druidType(column);
      if (type == null) {
        type = ColumnType.STRING;
      }
      if (Columns.isTimeColumn(column.name())) {
        hasTime = true;
      }
      builder.add(column.name(), type);
    }
    if (!hasTime) {
      builder = RowSignature.builder()
                            .add(Columns.TIME_COLUMN, ColumnType.LONG)
                            .addAll(builder.build());
    }
    final RowSignature signature = builder.build();
    return new DatasourceTable(
        signature,
        new PhysicalDatasourceMetadata(new TableDataSource(tableName), signature, false, false),
        DatasourceTable.EffectiveMetadata.of(signature)
    );
  }

  /**
   * Lift the projection specification out of the planned query.
   */
  private static AggregateProjectionSpec lift(
      final String projectionName,
      final String tableName,
      final DruidQuery druidQuery
  )
  {
    final PlannedAggregation planned = plannedAggregation(projectionName, tableName, druidQuery);
    rejectComputedColumns(projectionName, druidQuery, planned);
    return AggregateProjectionSpec
        .builder(projectionName)
        .virtualColumns(planned.virtualColumnsAndFilter.virtualColumns)
        .filter(planned.virtualColumnsAndFilter.filter(projectionName))
        .groupingColumns(groupingColumns(projectionName, planned.dimensions))
        .aggregators(renameToOutputNames(projectionName, druidQuery, planned.aggregators))
        .build();
  }

  /**
   * The pieces of a planned aggregating body that both the aggregate-projection lift and the rollup base-table lift
   * consume: the grouping dimensions, the aggregators, and the virtual columns / filter / intervals of the query.
   */
  private static final class PlannedAggregation
  {
    private final List<DimensionSpec> dimensions;
    private final List<AggregatorFactory> aggregators;
    private final VirtualColumnsAndFilter virtualColumnsAndFilter;

    private PlannedAggregation(
        List<DimensionSpec> dimensions,
        List<AggregatorFactory> aggregators,
        VirtualColumnsAndFilter virtualColumnsAndFilter
    )
    {
      this.dimensions = dimensions;
      this.aggregators = aggregators;
      this.virtualColumnsAndFilter = virtualColumnsAndFilter;
    }
  }

  private static PlannedAggregation plannedAggregation(
      final String projectionName,
      final String tableName,
      final DruidQuery druidQuery
  )
  {
    final DataSource dataSource = druidQuery.getDataSource();
    if (!(dataSource instanceof TableDataSource) || !tableName.equals(((TableDataSource) dataSource).getName())) {
      throw invalid(
          projectionName,
          "its body requires more than one pass over the data. Rewrite it as a single aggregation, for example by"
          + " using APPROX_COUNT_DISTINCT instead of COUNT(DISTINCT ...)"
      );
    }

    final Grouping grouping = druidQuery.getGrouping();
    if (grouping == null) {
      throw invalid(projectionName, "its body does not aggregate. Add a GROUP BY clause, or use SELECT DISTINCT");
    }
    if (grouping.getHavingFilter() != null) {
      throw invalid(projectionName, "its body has a HAVING clause, which a projection cannot store");
    }

    final Query<?> query = druidQuery.getQuery();
    if (query instanceof GroupByQuery) {
      final GroupByQuery groupBy = (GroupByQuery) query;
      if (!CollectionUtils.isNullOrEmpty(groupBy.getSubtotalsSpec())) {
        // Subtotal groupings produce rows of several different grouping shapes; a stored grouping has exactly one.
        throw invalid(
            projectionName,
            "its body uses GROUPING SETS (or ROLLUP/CUBE), which a projection cannot store: each grouping is a"
            + " different row shape. Store each grouping as its own projection instead"
        );
      }
      return new PlannedAggregation(
          groupBy.getDimensions(),
          groupBy.getAggregatorSpecs(),
          new VirtualColumnsAndFilter(
              groupBy.getVirtualColumns(),
              groupBy.getDimFilter(),
              groupBy.getIntervals()
          )
      );
    } else if (query instanceof TimeseriesQuery) {
      // GROUP BY () plans to a timeseries over all time; it has no grouping columns.
      final TimeseriesQuery timeseries = (TimeseriesQuery) query;
      return new PlannedAggregation(
          Collections.emptyList(),
          List.of(timeseries.getAggregatorSpecs().toArray(new AggregatorFactory[0])),
          new VirtualColumnsAndFilter(
              timeseries.getVirtualColumns(),
              timeseries.getFilter(),
              timeseries.getIntervals()
          )
      );
    } else {
      throw invalid(
          projectionName,
          "its body did not plan to an aggregation. Add a GROUP BY clause, or use SELECT DISTINCT"
      );
    }
  }

  /**
   * Reject a body that plans to post-aggregations, which compute a column no layout can store. The two ways to get
   * there are opposite mistakes — computing over the aggregates, as {@code AVG} does since it plans to a sum divided
   * by a count, or computing over a grouping column instead of selecting it as grouped — and both arrive as the same
   * non-empty list, so they are told apart by what the computation reads.
   */
  private static void rejectComputedColumns(
      final String projectionName,
      final DruidQuery druidQuery,
      final PlannedAggregation planned
  )
  {
    final List<PostAggregator> postAggregators = druidQuery.getGrouping().getPostAggregators();
    if (postAggregators.isEmpty()) {
      return;
    }
    throw invalid(
        projectionName,
        computedOnlyFromGrouping(postAggregators, planned.dimensions)
        ? COMPUTED_OVER_GROUPING
        : COMPUTED_OVER_AGGREGATES
    );
  }

  /**
   * Whether the post-aggregations read the grouping and nothing else. Reading neither counts as computing over the
   * aggregates, which is the general case.
   */
  private static boolean computedOnlyFromGrouping(
      final List<PostAggregator> postAggregators,
      final List<DimensionSpec> dimensions
  )
  {
    final Set<String> grouped = new HashSet<>();
    for (DimensionSpec dimension : dimensions) {
      grouped.add(dimension.getOutputName());
    }
    boolean readsGrouping = false;
    for (PostAggregator postAggregator : postAggregators) {
      for (String field : postAggregator.getDependentFields()) {
        if (!grouped.contains(field)) {
          return false;
        }
        readsGrouping = true;
      }
    }
    return readsGrouping;
  }

  private static List<DimensionSchema> groupingColumns(
      final String projectionName,
      final List<DimensionSpec> dimensions
  )
  {
    final List<DimensionSchema> groupingColumns = new ArrayList<>(dimensions.size());
    for (DimensionSpec dimension : dimensions) {
      if (!(dimension instanceof DefaultDimensionSpec)) {
        throw invalid(
            projectionName,
            "its grouping column [" + dimension.getOutputName() + "] is not a plain column reference"
        );
      }
      final ColumnType type = dimension.getOutputType();
      if (type == null || (!type.isPrimitive() && !type.isArray())) {
        throw invalid(
            projectionName,
            "its grouping column [" + dimension.getDimension() + "] has type [" + type
            + "], which a projection cannot group on"
        );
      }
      // The stored name is the physical column or virtual column the planner grouped on, not the SELECT alias:
      // projections are matched structurally against a query's grouping columns, not by output name.
      groupingColumns.add(DimensionSchema.getDefaultSchemaForBuiltInType(dimension.getDimension(), type));
    }
    return groupingColumns;
  }

  /**
   * Aggregators are stored under the name the projection's own column will have, which is the SELECT alias. The
   * planner names them {@code a0}, {@code a1}, ... internally, so an explicit alias is required.
   */
  private static AggregatorFactory[] renameToOutputNames(
      final String projectionName,
      final DruidQuery druidQuery,
      final List<AggregatorFactory> aggregators
  )
  {
    final RowSignature internal = druidQuery.getOutputRowSignature();
    final List<String> outputNames = druidQuery.getOutputRowType().getFieldNames();
    final AggregatorFactory[] renamed = new AggregatorFactory[aggregators.size()];
    for (int i = 0; i < aggregators.size(); i++) {
      final AggregatorFactory aggregator = aggregators.get(i);
      final int position = internal.indexOf(aggregator.getName());
      final String outputName = position < 0 || position >= outputNames.size()
                                ? aggregator.getName()
                                : outputNames.get(position);
      if (isPlannerGeneratedName(outputName)) {
        throw invalid(
            projectionName,
            "one of its aggregate expressions has no name. Give every aggregate an alias, for example"
            + " SUM(x) AS sum_x"
        );
      }
      renamed[i] = aggregator.withName(outputName);
    }
    return renamed;
  }

  private static boolean isPlannerGeneratedName(String name)
  {
    return name.startsWith("EXPR$");
  }

  /**
   * The virtual columns, filter and intervals of the planned query. Kept together because a time filter written in
   * the body is moved out of the filter and into the query's intervals during planning, and has to be put back:
   * a projection has nowhere to store an interval.
   */
  private static class VirtualColumnsAndFilter
  {
    private final VirtualColumns virtualColumns;
    @Nullable
    private final DimFilter dimFilter;
    private final List<Interval> intervals;

    VirtualColumnsAndFilter(
        VirtualColumns virtualColumns,
        @Nullable DimFilter dimFilter,
        List<Interval> intervals
    )
    {
      this.virtualColumns = virtualColumns;
      this.dimFilter = dimFilter;
      this.intervals = intervals;
    }

    @Nullable
    DimFilter filter(String projectionName)
    {
      if (intervals.size() == 1 && Intervals.ETERNITY.equals(intervals.get(0))) {
        return dimFilter;
      }
      if (intervals.size() != 1) {
        throw invalid(
            projectionName,
            "its WHERE clause selects more than one time range, which a projection cannot store"
        );
      }
      final Interval interval = intervals.get(0);
      final DimFilter timeFilter = new RangeFilter(
          Columns.TIME_COLUMN,
          ColumnType.LONG,
          interval.getStartMillis(),
          interval.getEndMillis(),
          false,
          true,
          null
      );
      return dimFilter == null ? timeFilter : new AndDimFilter(timeFilter, dimFilter);
    }
  }

  /**
   * Subqueries would be planned as a second pass over the data, which a projection cannot represent. The grammar
   * cannot exclude them, because they appear inside expressions.
   */
  private static void rejectSubqueries(final String projectionName, final SqlSelect body)
  {
    body.accept(new SqlBasicVisitor<Void>()
    {
      @Override
      public Void visit(SqlCall call)
      {
        if (call instanceof SqlSelect && call != body) {
          throw invalid(projectionName, "its body contains a subquery, which a projection cannot store");
        }
        return super.visit(call);
      }
    });
  }

  private static DruidException contextualize(final String projectionName, final DruidException e)
  {
    if (e.getTargetPersona() == DruidException.Persona.USER) {
      return InvalidSqlInput.exception(e, "Cannot define projection [%s]: %s", projectionName, e.getMessage());
    }
    return e;
  }

  private static DruidException invalid(final String projectionName, final String reason)
  {
    return InvalidSqlInput.exception("Cannot define projection [%s] because %s", projectionName, reason);
  }

}
