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

import com.fasterxml.jackson.core.JsonProcessingException;
import org.apache.calcite.adapter.java.JavaTypeFactory;
import org.apache.calcite.prepare.BaseDruidSqlValidator;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeField;
import org.apache.calcite.rel.type.RelRecordType;
import org.apache.calcite.runtime.CalciteContextException;
import org.apache.calcite.runtime.CalciteException;
import org.apache.calcite.runtime.Resources;
import org.apache.calcite.sql.SqlAggFunction;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlIdentifier;
import org.apache.calcite.sql.SqlInsert;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlLiteral;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlNumericLiteral;
import org.apache.calcite.sql.SqlOperator;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.SqlSelect;
import org.apache.calcite.sql.SqlSelectKeyword;
import org.apache.calcite.sql.SqlSyntax;
import org.apache.calcite.sql.SqlUpdate;
import org.apache.calcite.sql.SqlUtil;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.SqlWith;
import org.apache.calcite.sql.fun.SqlLibraryOperators;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParserPos;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.type.SqlTypeUtil;
import org.apache.calcite.sql.validate.IdentifierNamespace;
import org.apache.calcite.sql.validate.SelectNamespace;
import org.apache.calcite.sql.validate.SqlNonNullableAccessors;
import org.apache.calcite.sql.validate.SqlValidatorException;
import org.apache.calcite.sql.validate.SqlValidatorNamespace;
import org.apache.calcite.sql.validate.SqlValidatorScope;
import org.apache.calcite.sql.validate.SqlValidatorTable;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.util.Pair;
import org.apache.calcite.util.Static;
import org.apache.calcite.util.Util;
import org.apache.druid.catalog.model.facade.DatasourceFacade;
import org.apache.druid.catalog.model.table.ClusterKeySpec;
import org.apache.druid.common.utils.IdUtils;
import org.apache.druid.error.InvalidSqlInput;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.granularity.Granularity;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.Types;
import org.apache.druid.segment.column.ValueType;
import org.apache.druid.segment.nested.NestedPathArrayElement;
import org.apache.druid.segment.nested.NestedPathField;
import org.apache.druid.segment.nested.NestedPathFinder;
import org.apache.druid.segment.nested.NestedPathPart;
import org.apache.druid.sql.calcite.aggregation.NativelySupportsDistinct;
import org.apache.druid.sql.calcite.expression.builtin.ScalarInArrayOperatorConversion;
import org.apache.druid.sql.calcite.parser.DruidSqlIngest;
import org.apache.druid.sql.calcite.parser.DruidSqlParserUtils;
import org.apache.druid.sql.calcite.parser.ExternalDestinationSqlIdentifier;
import org.apache.druid.sql.calcite.run.EngineFeature;
import org.apache.druid.sql.calcite.table.DatasourceTable;
import org.apache.druid.sql.calcite.table.RowSignatures;
import org.apache.druid.utils.CollectionUtils;
import org.apache.druid.utils.SimilarNames;
import org.checkerframework.checker.nullness.qual.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Druid extended SQL validator. (At present, it doesn't actually
 * have any extensions yet, but it will soon.)
 */
public class DruidSqlValidator extends BaseDruidSqlValidator
{
  private static final Pattern UNNAMED_COLUMN_PATTERN = Pattern.compile("^EXPR\\$\\d+$", Pattern.CASE_INSENSITIVE);
  /**
   * @deprecated Use {@link QueryContextParameters#ROWS_PER_SEGMENT} instead.
   */
  @Deprecated(since = "39.0.0", forRemoval = true)
  public static final String CTX_ROWS_PER_SEGMENT = "rowsPerSegment";

  private final PlannerContext plannerContext;

  protected DruidSqlValidator(
      SqlOperatorTable opTab,
      CalciteCatalogReader catalogReader,
      JavaTypeFactory typeFactory,
      Config validatorConfig,
      PlannerContext plannerContext
  )
  {
    super(opTab, catalogReader, typeFactory, validatorConfig);
    this.plannerContext = plannerContext;
  }

  @Override
  public void validateWindow(
      SqlNode windowOrId,
      SqlValidatorScope scope,
      @Nullable SqlCall call,
      @Nullable SqlNodeList groupOrderList
  )
  {
    if (isSqlCallDistinct(call)) {
      throw buildCalciteContextException("DISTINCT is not supported for window functions", windowOrId);
    }

    final SqlWindow targetWindow;
    switch (windowOrId.getKind()) {
      case IDENTIFIER:
        targetWindow = getWindowByName((SqlIdentifier) windowOrId, scope);
        break;
      case WINDOW:
        targetWindow = (SqlWindow) windowOrId;
        break;
      default:
        throw Util.unexpected(windowOrId.getKind());
    }

    updateBoundsIfNeeded(targetWindow);

    @Nullable
    SqlNode lowerBound = targetWindow.getLowerBound();
    @Nullable
    SqlNode upperBound = targetWindow.getUpperBound();
    if (!isValidEndpoint(lowerBound) || !isValidEndpoint(upperBound)) {
      throw buildCalciteContextException(
          "Window frames with expression based lower/upper bounds are not supported.",
          windowOrId
      );
    }

    boolean hasBounds = lowerBound != null || upperBound != null;
    if (call.getKind() == SqlKind.NTILE && hasBounds) {
      throw buildCalciteContextException(
          "Framing of NTILE is not supported.",
          call
      );
    }

    if (!targetWindow.isRows() &&
        (!isUnboundedOrCurrent(lowerBound) || !isUnboundedOrCurrent(upperBound))) {
      // this limitation can be lifted when https://github.com/apache/druid/issues/15767 is addressed
      throw buildCalciteContextException(
          "Order By with RANGE clause currently supports only UNBOUNDED or CURRENT ROW. Use ROWS clause instead.",
          windowOrId
      );
    }

    super.validateWindow(windowOrId, scope, call, groupOrderList);
  }

  /**
   * Most of the implementation here is copied over from {@link org.apache.calcite.sql.validate.SqlValidator#validateInsert(SqlInsert)}
   * we've extended, refactored, and extracted methods, to fit out needs, and added comments where appropriate.
   *
   * @param insert INSERT statement
   */
  @Override
  public void validateInsert(final SqlInsert insert)
  {
    final DruidSqlIngest ingestNode = (DruidSqlIngest) insert;
    if (insert.isUpsert()) {
      throw InvalidSqlInput.exception("UPSERT is not supported.");
    }


    // SQL-style INSERT INTO dst (a, b, c) is not (yet) supported.
    final String operationName = insert.getOperator().getName();
    if (insert.getTargetColumnList() != null) {
      throw InvalidSqlInput.exception(
          "Operation [%s] cannot be run with a target column list, given [%s (%s)]",
          operationName,
          ingestNode.getTargetTable(), ingestNode.getTargetColumnList()
      );
    }

    // The target namespace is both the target table ID and the row type for that table.
    final SqlValidatorNamespace targetNamespace = Objects.requireNonNull(
        getNamespace(insert),
        () -> "namespace for " + insert
    );
    final IdentifierNamespace insertNs = (IdentifierNamespace) targetNamespace;
    // The target is a new or existing datasource.
    final DatasourceTable table = validateInsertTarget(targetNamespace, insertNs, operationName);

    // An existing datasource may have metadata.
    final DatasourceFacade tableMetadata = table == null ? null : table.effectiveMetadata().catalogMetadata();

    // Validate segment granularity, which depends on nothing else.
    if (!(ingestNode.getTargetTable() instanceof ExternalDestinationSqlIdentifier)) {
      Granularity effectiveGranularity = getEffectiveGranularity(operationName, ingestNode, tableMetadata);
      // Note: though this is the validator, we cheat a bit and write the target
      // granularity into the query context. Perhaps this step should be done
      // during conversion, however, we've just worked out the granularity, so we
      // do it here instead.
      try {
        plannerContext.setQueryContextParameter(
            QueryContextParameters.SQL_INSERT_SEGMENT_GRANULARITY,
            plannerContext.getPlannerToolbox().jsonMapper().writeValueAsString(effectiveGranularity)
        );
      }
      catch (JsonProcessingException e) {
        throw InvalidSqlInput.exception(e, "Invalid partition granularity [%s]", effectiveGranularity);
      }
    }

    // The source must be a SELECT
    final SqlNode source = insert.getSource();

    // Validate the source statement.
    // Because of the non-standard Druid semantics, we can't define the target type: we don't know
    // the target columns yet, and we can't infer types when they must come from the SELECT.
    // Normally, the target type is known, and is pushed into the SELECT. In Druid, the SELECT
    // usually defines the target types, unless the catalog says otherwise. Since catalog entries
    // are optional, we don't know the target type until we validate the SELECT. (Also, we won't
    // know names and we match by name.) Thus, we'd have to validate (to know names and types)
    // to get the target types, but we need the target types to validate. Catch-22. So, we punt.
    final SqlValidatorScope scope;
    if (source instanceof SqlSelect sqlSelect) {
      validateSelect(sqlSelect, unknownType);
      scope = null;
    } else {
      scope = scopes.get(source);
      validateQuery(source, scope, unknownType);
    }

    final SqlValidatorNamespace sourceNamespace = namespaces.get(source);
    final RelRecordType sourceType = (RelRecordType) sourceNamespace.getRowType();

    // Determine the output (target) schema.
    final RelDataType targetType = validateTargetType(scope, insertNs, insert, sourceType, tableMetadata);

    // WITH node type is computed to be the type of the body recursively in
    // org.apache.calcite.sql2rel.SqlToRelConverter.convertQuery}. If this computed type
    // is different than the type validated and stored for the node in memory a nasty relational
    // algebra error will occur in org.apache.calcite.sql2rel.SqlToRelConverter.checkConvertedType.
    // During the validateTargetType call above, the WITH body node validated type may be updated
    // with any coercions applied. We update the validated node type of the WITH node here so
    // that they are consistent.
    if (source instanceof SqlWith) {
      final RelDataType withBodyType = getValidatedNodeTypeIfKnown(((SqlWith) source).body);
      if (withBodyType != null) {
        setValidatedNodeType(source, withBodyType);
      }
    }

    // Set the type for the INSERT/REPLACE node
    setValidatedNodeType(insert, targetType);

    // Segment size
    if (tableMetadata != null && !plannerContext.queryContext().has(QueryContextParameters.ROWS_PER_SEGMENT)) {
      final Integer targetSegmentRows = tableMetadata.targetSegmentRows();
      if (targetSegmentRows != null) {
        plannerContext.setQueryContextParameter(QueryContextParameters.ROWS_PER_SEGMENT, targetSegmentRows);
      }
    }
  }

  @Override
  protected SelectNamespace createSelectNamespace(
      SqlSelect select,
      SqlNode enclosingNode)
  {
    SqlNodeList catalogClustering = null;
    if (enclosingNode instanceof DruidSqlIngest) {
      // The target is a new or existing datasource.
      // The target namespace is both the target table ID and the row type for that table.
      final SqlValidatorNamespace targetNamespace = Objects.requireNonNull(
          getNamespace(enclosingNode),
          () -> "namespace for " + enclosingNode
      );
      final IdentifierNamespace insertNs = (IdentifierNamespace) targetNamespace;
      SqlIdentifier identifier = insertNs.getId();
      SqlValidatorTable catalogTable = getCatalogReader().getTable(identifier.names);
      if (catalogTable != null) {
        final DatasourceTable table = catalogTable.unwrap(DatasourceTable.class);

        // An existing datasource may have metadata.
        final DatasourceFacade tableMetadata = table == null
            ? null
            : table.effectiveMetadata().catalogMetadata();
        catalogClustering = convertCatalogClustering(tableMetadata);
      }
      // Convert CLUSTERED BY, or the catalog equivalent, to an ORDER BY clause
      rewriteClusteringToOrderBy(select, (DruidSqlIngest) enclosingNode, catalogClustering);
    }
    return super.createSelectNamespace(select, enclosingNode);
  }

  /**
   * Validate the target table. Druid {@code INSERT/REPLACE} can create a new datasource,
   * or insert into an existing one. If the target exists, it must be a datasource. If it
   * does not exist, the target must be in the datasource schema, normally "druid".
   */
  private DatasourceTable validateInsertTarget(
      final SqlValidatorNamespace targetNamespace,
      final IdentifierNamespace insertNs,
      final String operationName
  )
  {
    // Get the target table ID
    final SqlIdentifier destId = insertNs.getId();
    if (destId.names.isEmpty()) {
      // I don't think this can happen, but include a branch for it just in case.
      throw InvalidSqlInput.exception("Operation [%s] requires a target table", operationName);
    }

    // Druid does not support 3+ part names.
    final int n = destId.names.size();
    if (n > 2) {
      throw InvalidSqlInput.exception("Druid does not support 3+ part names: [%s]", destId, operationName);
    }
    String tableName = destId.names.get(n - 1);

    // If this is a 2-part name, the first part must be the datasource schema.
    if (n == 2 && !plannerContext.getPlannerToolbox().druidSchemaName().equals(destId.names.get(0))) {
      throw InvalidSqlInput.exception(
          "Table [%s] does not support operation [%s] because it is not a Druid datasource",
          destId,
          operationName
      );
    }
    try {
      // Try to resolve the table. Will fail if this is an INSERT into a new table.
      validateNamespace(targetNamespace, unknownType);
      SqlValidatorTable target = insertNs.resolve().getTable();
      try {
        return target.unwrap(DatasourceTable.class);
      }
      catch (Exception e) {
        throw InvalidSqlInput.exception(
            "Table [%s] does not support operation [%s] because it is not a Druid datasource",
            destId,
            operationName
        );
      }
    }
    catch (CalciteContextException e) {
      // Something failed. Let's make sure it was the table lookup.
      // The check is kind of a hack, but its the best we can do given that Calcite
      // didn't expect this non-SQL use case.
      if (e.getCause() instanceof SqlValidatorException && e.getMessage()
          .contains(StringUtils.format("Object '%s' not found", tableName))) {
        // The catalog implementation may be "strict": and require that the target
        // table already exists, rather than the default "lenient" mode that can
        // create a new table.
        if (plannerContext.getPlannerToolbox().catalogResolver().ingestRequiresExistingTable()) {
          throw InvalidSqlInput.exception("Cannot %s into [%s] because it does not exist", operationName, destId);
        }
        // New table. Validate the shape of the name.
        IdUtils.validateId("table", tableName);
        return null;
      }
      throw e;
    }
  }

  /**
   * Clustering is a kind of ordering. We push the CLUSTERED BY clause into the source query as
   * an ORDER BY clause. In an ideal world, clustering would be outside of SELECT: it is an operation
   * applied after the data is selected. For now, we push it into the SELECT, then MSQ pulls it back
   * out. This is unfortunate as errors will be attributed to ORDER BY, which the user did not
   * actually specify (it is an error to do so.) However, with the current hybrid structure, it is
   * not possible to add the ORDER by later: doing so requires access to the order by namespace
   * which is not visible to subclasses.
   */
  private void rewriteClusteringToOrderBy(SqlNode source, DruidSqlIngest ingestNode, @Nullable SqlNodeList catalogClustering)
  {
    SqlNodeList clusteredBy = ingestNode.getClusteredBy();
    if (clusteredBy == null || clusteredBy.getList().isEmpty()) {
      if (catalogClustering == null || catalogClustering.getList().isEmpty()) {
        return;
      }
      clusteredBy = catalogClustering;
    }
    while (source instanceof SqlWith) {
      source = ((SqlWith) source).getOperandList().get(1);
    }
    final SqlSelect select = (SqlSelect) source;

    DruidSqlParserUtils.validateClusteredByColumns(clusteredBy);
    select.setOrderBy(clusteredBy);
  }

  /**
   * Gets the effective PARTITIONED BY granularity. Resolves the granularity from the granularity specified on the
   * ingest node, and on the table metadata as stored in catalog, if any. Mismatches between the 2 granularities are
   * allowed if both are specified. The granularity specified on the ingest node is taken to be the effective
   * granulartiy if specified. If no granulartiy is specified on either the ingestNode or in the table catalog entry
   * for the table, an error is thrown.
   *
   * @param operationName The operation name
   * @param ingestNode    The ingest node.
   * @param tableMetadata The table metadata as stored in the catalog, if any.
   *
   * @return The effective granularity
   * @throws org.apache.druid.error.DruidException indicating invalud Sql if both the ingest node and table metadata
   * for the respective target table have no PARTITIONED BY granularity defined.
   */
  private Granularity getEffectiveGranularity(
      final String operationName,
      final DruidSqlIngest ingestNode,
      @Nullable final DatasourceFacade tableMetadata
  )
  {
    Granularity effectiveGranularity = null;
    final Granularity ingestionGranularity = ingestNode.getPartitionedBy() != null
        ? ingestNode.getPartitionedBy().getGranularity()
        : null;
    if (ingestionGranularity != null) {
      DruidSqlParserUtils.validateSupportedGranularityForPartitionedBy(ingestNode, ingestionGranularity);
      effectiveGranularity = ingestionGranularity;
    } else {
      final Granularity definedGranularity = tableMetadata == null
          ? null
          : tableMetadata.segmentGranularity();
      if (definedGranularity != null) {
        // Should already have been checked when creating the catalog entry
        DruidSqlParserUtils.validateSupportedGranularityForPartitionedBy(null, definedGranularity);
        effectiveGranularity = definedGranularity;
      }
    }

    if (effectiveGranularity == null) {
      SqlNode source = ingestNode.getSource();
      while (source instanceof SqlWith) {
        source = ((SqlWith) source).getOperandList().get(1);
      }
      final SqlSelect select = (SqlSelect) source;

      if (select.getOrderList() != null) {
        throw DruidSqlParserUtils.problemParsing(
            "CLUSTERED BY found before PARTITIONED BY, CLUSTERED BY must come after the PARTITIONED BY clause"
        );
      }
      throw InvalidSqlInput.exception(
          "Operation [%s] requires a PARTITIONED BY to be explicitly defined, but none was found.",
          operationName);
    }

    return effectiveGranularity;
  }

  @Nullable
  private SqlNodeList convertCatalogClustering(final DatasourceFacade tableMetadata)
  {
    if (tableMetadata == null) {
      return null;
    }
    final List<ClusterKeySpec> keyCols = tableMetadata.clusterKeys();
    if (CollectionUtils.isNullOrEmpty(keyCols)) {
      return null;
    }
    final SqlNodeList keyNodes = new SqlNodeList(SqlParserPos.ZERO);
    for (ClusterKeySpec keyCol : keyCols) {
      final SqlIdentifier colIdent = new SqlIdentifier(
          Collections.singletonList(keyCol.expr()),
          null, SqlParserPos.ZERO,
          Collections.singletonList(SqlParserPos.ZERO)
      );
      final SqlNode keyNode;
      if (keyCol.desc()) {
        keyNode = SqlStdOperatorTable.DESC.createCall(SqlParserPos.ZERO, colIdent);
      } else {
        keyNode = colIdent;
      }
      keyNodes.add(keyNode);
    }
    return keyNodes;
  }

  /**
   * Compute and validate the target type. In normal SQL, the engine would insert
   * a project operator after the SELECT before the write to cast columns from the
   * input type to the (compatible) defined output type. Druid doesn't work that way.
   * In MSQ, the output the just is the input type. If the user wants to control the
   * output type, then the user must manually insert any required CAST: Druid is not
   * in the business of changing the type to suit the catalog.
   * <p>
   * As a result, we first propagate column names and types using Druid rules: the
   * output is exactly what SELECT says it is. We then apply restrictions from the
   * catalog. If the table is strict, only column names from the catalog can be
   * used.
   */
  private RelDataType validateTargetType(
      SqlValidatorScope scope,
      final IdentifierNamespace insertNs,
      SqlInsert insert,
      RelRecordType sourceType,
      DatasourceFacade tableMetadata
  )
  {
    final List<RelDataTypeField> sourceFields = sourceType.getFieldList();
    for (final RelDataTypeField sourceField : sourceFields) {
      // Check that there are no unnamed columns in the insert.
      if (UNNAMED_COLUMN_PATTERN.matcher(sourceField.getName()).matches()) {
        throw buildCalciteContextException(
            "Insertion requires columns to be named, but at least one of the columns was unnamed.  This is usually "
            + "the result of applying a function without having an AS clause, please ensure that all function calls"
            + "are named with an AS clause as in \"func(X) as myColumn\".",
            getSqlNodeFor(insert, sourceFields.indexOf(sourceField))
        );
      }
    }
    final boolean isCatalogValidationEnabled = plannerContext.queryContext().isCatalogValidationEnabled();
    if (tableMetadata == null || !isCatalogValidationEnabled) {
      return sourceType;
    }

    final List<Map.Entry<String, RelDataType>> fields = new ArrayList<>();
    for (RelDataTypeField sourceField : sourceFields) {
      final String colName = sourceField.getName();
      final DatasourceFacade.ColumnFacade definedCol =
          tableMetadata.insertColumn(colName, insert.getTargetTable().toString());
      if (definedCol == null) {
        // Table is not strict: add a new column based on the SELECT column.
        fields.add(Pair.of(colName, sourceField.getType()));
        continue;
      }

      // If the column name is defined, but no type is given then, use the
      // column type from SELECT.
      if (!definedCol.hasType()) {
        fields.add(Pair.of(colName, sourceField.getType()));
        continue;
      }

      // Both the column name and type are provided. Use the name and type
      // from the catalog.
      // Note to future readers: this check is preliminary. It works for the
      // simple column types and has not yet been extended to complex types, aggregates,
      // types defined in extensions, etc. It may be that SQL
      // has types that Druid cannot store. This may crop up with types defined in
      // extensions which are not loaded. Those details are not known at the time
      // of this code so we are not yet in a position to make the right decision.
      // This is a task to be revisited when we have more information.
      if (definedCol.sqlStorageType() == null) {
        // Don't know the storage type. Just skip this one: Druid types are
        // fluid so let Druid sort out what to store. This is probably not the right
        // answer, but should avoid problems until full type system support is completed.
        fields.add(Pair.of(colName, sourceField.getType()));
        continue;
      }
      RelDataType relType = computeTypeForDefinedCol(definedCol, sourceField);
      fields.add(Pair.of(
          colName,
          typeFactory.createTypeWithNullability(relType, sourceField.getType().isNullable())
      ));
    }

    // Perform the SQL-standard check: that the SELECT column can be
    // converted to the target type. This check is retained to mimic SQL
    // behavior, but doesn't do anything because we enforced exact type
    // matches above.
    final RelDataType targetType = typeFactory.createStructType(fields);
    final SqlValidatorTable target = insertNs.resolve().getTable();

    // disable type checking if catalog validation is disabled.
    checkTypeAssignment(scope, target, sourceType, targetType, insert);
    return targetType;
  }

  @Override
  protected void checkTypeAssignment(
      @Nullable SqlValidatorScope sourceScope,
      SqlValidatorTable table,
      RelDataType sourceRowType,
      RelDataType targetRowType,
      final SqlNode query
  )
  {
    final List<RelDataTypeField> sourceFields = sourceRowType.getFieldList();
    List<RelDataTypeField> targetFields = targetRowType.getFieldList();
    final int sourceCount = sourceFields.size();
    for (int i = 0; i < sourceCount; ++i) {
      RelDataType sourceFielRelDataType = sourceFields.get(i).getType();
      RelDataType targetFieldRelDataType = targetFields.get(i).getType();
      ColumnType sourceFieldColumnType = Calcites.getColumnTypeForRelDataType(sourceFielRelDataType);
      ColumnType targetFieldColumnType = Calcites.getColumnTypeForRelDataType(targetFieldRelDataType);
      try {
        if (!Objects.equals(
            targetFieldColumnType,
            ColumnType.leastRestrictiveType(targetFieldColumnType, sourceFieldColumnType))) {
          throw new Types.IncompatibleTypeException(targetFieldColumnType, sourceFieldColumnType);
        }
      }
      catch (Types.IncompatibleTypeException e) {
        SqlNode node = getNthExpr(query, i, sourceCount);
        String targetTypeString;
        String sourceTypeString;
        if (SqlTypeUtil.areCharacterSetsMismatched(
            sourceFielRelDataType,
            targetFieldRelDataType)) {
          sourceTypeString = sourceFielRelDataType.getFullTypeString();
          targetTypeString = targetFieldRelDataType.getFullTypeString();
        } else {
          sourceTypeString = sourceFielRelDataType.toString();
          targetTypeString = targetFieldRelDataType.toString();
        }
        throw newValidationError(node,
            Static.RESOURCE.typeNotAssignable(
                targetFields.get(i).getName(), targetTypeString,
                sourceFields.get(i).getName(), sourceTypeString));

      }
    }
    // the call to base class definition will insert implicit casts / coercions where needed.
    super.checkTypeAssignment(sourceScope, table, sourceRowType, targetRowType, query);
  }

  protected RelDataType computeTypeForDefinedCol(
      final DatasourceFacade.ColumnFacade definedCol,
      final RelDataTypeField sourceField
  )
  {
    SqlTypeName sqlTypeName = SqlTypeName.get(definedCol.sqlStorageType());
    RelDataType relType;
    if (sqlTypeName != null) {
      relType = typeFactory.createSqlType(sqlTypeName);
    } else {
      ColumnType columnType = ColumnType.fromString(definedCol.sqlStorageType());
      if (columnType != null && columnType.getType().equals(ValueType.COMPLEX)) {
        relType = RowSignatures.makeComplexType(typeFactory, columnType, sourceField.getType().isNullable());
      } else {
        relType = RowSignatures.columnTypeToRelDataType(
            typeFactory,
            columnType,
            // this nullability is ignored for complex types for some reason, hence the check for complex above.
            sourceField.getType().isNullable()
        );
      }
    }

    return relType;
  }

  /**
   * Locates the n'th expression in an INSERT or UPDATE query.
   *
   * @param query       Query
   * @param ordinal     Ordinal of expression
   * @param sourceCount Number of expressions
   * @return Ordinal'th expression, never null
   */
  private static SqlNode getNthExpr(SqlNode query, int ordinal, int sourceCount)
  {
    if (query instanceof SqlInsert) {
      SqlInsert insert = (SqlInsert) query;
      if (insert.getTargetColumnList() != null) {
        return insert.getTargetColumnList().get(ordinal);
      } else {
        return getNthExpr(
            insert.getSource(),
            ordinal,
            sourceCount);
      }
    } else if (query instanceof SqlUpdate) {
      SqlUpdate update = (SqlUpdate) query;
      if (update.getSourceExpressionList() != null) {
        return update.getSourceExpressionList().get(ordinal);
      } else {
        return getNthExpr(
            SqlNonNullableAccessors.getSourceSelect(update),
            ordinal, sourceCount);
      }
    } else if (query instanceof SqlSelect) {
      SqlSelect select = (SqlSelect) query;
      SqlNodeList selectList = SqlNonNullableAccessors.getSelectList(select);
      if (selectList.size() == sourceCount) {
        return selectList.get(ordinal);
      } else {
        return query; // give up
      }
    } else {
      return query; // give up
    }
  }

  private boolean isPrecedingOrFollowing(@Nullable SqlNode bound)
  {
    if (bound == null) {
      return false;
    }
    SqlKind kind = bound.getKind();
    return kind == SqlKind.PRECEDING || kind == SqlKind.FOLLOWING;
  }

  /**
   * Checks if the given endpoint is acceptable.
   */
  private boolean isValidEndpoint(@Nullable SqlNode bound)
  {
    if (isUnboundedOrCurrent(bound)) {
      return true;
    }
    if (bound.getKind() == SqlKind.FOLLOWING || bound.getKind() == SqlKind.PRECEDING) {
      final SqlNode boundVal = ((SqlCall) bound).operand(0);
      if (SqlUtil.isLiteral(boundVal)) {
        return true;
      }
    }
    return false;
  }

  /**
   * Checks if the given endpoint is valid for a RANGE window frame.
   */
  private boolean isUnboundedOrCurrent(@Nullable SqlNode bound)
  {
    return bound == null
        || SqlWindow.isCurrentRow(bound)
        || SqlWindow.isUnboundedFollowing(bound)
        || SqlWindow.isUnboundedPreceding(bound);
  }

  /**
   * Checks if any bound is null and updates with CURRENT ROW
   */
  private void updateBoundsIfNeeded(SqlWindow window)
  {
    @Nullable
    SqlNode lowerBound = window.getLowerBound();
    @Nullable
    SqlNode upperBound = window.getUpperBound();

    if (lowerBound != null && upperBound == null) {
      if (lowerBound.getKind() == SqlKind.FOLLOWING || SqlWindow.isUnboundedFollowing(lowerBound)) {
        upperBound = lowerBound;
        lowerBound = SqlWindow.createCurrentRow(SqlParserPos.ZERO);
      } else {
        upperBound = SqlWindow.createCurrentRow(SqlParserPos.ZERO);
      }
      window.setLowerBound(lowerBound);
      window.setUpperBound(upperBound);
    }
  }

  @Override
  public void validateCall(SqlCall call, SqlValidatorScope scope)
  {
    if (call.getKind() == SqlKind.OVER) {
      if (!plannerContext.featureAvailable(EngineFeature.WINDOW_FUNCTIONS)) {
        throw buildCalciteContextException(
            StringUtils.format(
                "The query contains window functions; They are not supported on engine[%s].",
                plannerContext.getEngine().name()
            ),
            call
        );
      }
    }
    if (call.getKind() == SqlKind.NULLS_FIRST) {
      SqlNode op0 = call.getOperandList().get(0);
      if (op0.getKind() == SqlKind.DESCENDING) {
        throw buildCalciteContextException("DESCENDING ordering with NULLS FIRST is not supported!", call);
      }
    }
    if (call.getKind() == SqlKind.NULLS_LAST) {
      SqlNode op0 = call.getOperandList().get(0);
      if (op0.getKind() != SqlKind.DESCENDING) {
        throw buildCalciteContextException("ASCENDING ordering with NULLS LAST is not supported!", call);
      }
    }
    if (plannerContext.getPlannerConfig().isUseApproximateCountDistinct() && isSqlCallDistinct(call)) {
      if (call.getOperator().getKind() != SqlKind.COUNT && call.getOperator() instanceof SqlAggFunction) {
        if (!call.getOperator().getClass().isAnnotationPresent(NativelySupportsDistinct.class)) {
          throw buildCalciteContextException(
              StringUtils.format(
                  "Aggregation [%s] with DISTINCT is not supported when useApproximateCountDistinct is enabled. Run with disabling it.",
                  call.getOperator().getName()
              ),
              call
          );
        }
      }
    }
    super.validateCall(call, scope);
  }

  /**
   * Replaces Calcite's "No match found for function signature" error for a function name that no operator has with
   * an error that says the function is unknown and suggests up to three functions with similar names. When an
   * operator with the name exists, the arguments are wrong rather than the name, so Calcite's error is kept.
   */
  @Override
  public CalciteException handleUnresolvedFunction(
      SqlCall call,
      SqlOperator unresolvedFunction,
      List<RelDataType> argTypes,
      @Nullable List<String> argNames
  )
  {
    final List<SqlOperator> overloads = new ArrayList<>();
    getOperatorTable().lookupOperatorOverloads(
        unresolvedFunction.getNameAsId(),
        null,
        SqlSyntax.FUNCTION,
        overloads,
        getCatalogReader().nameMatcher()
    );
    if (!overloads.isEmpty()) {
      return super.handleUnresolvedFunction(call, unresolvedFunction, argTypes, argNames);
    }

    final String name = unresolvedFunction.getName();
    final Set<String> functionNames =
        getOperatorTable().getOperatorList()
                          .stream()
                          .filter(operator -> DruidOperatorTable.isFunctionSyntax(operator.getSyntax()))
                          .map(SqlOperator::getName)
                          .collect(Collectors.toCollection(TreeSet::new));
    final List<String> suggestions = SimilarNames.find(name, functionNames, 3, '_');
    final String message = suggestions.isEmpty()
                           ? StringUtils.format("Unknown function [%s].", name)
                           : StringUtils.format(
                               "Unknown function [%s]. Did you mean [%s]?",
                               name,
                               String.join(", ", suggestions)
                           );
    throw buildCalciteContextException(message, call);
  }

  @Override
  protected void validateWindowClause(SqlSelect select)
  {
    SqlNodeList windows = select.getWindowList();
    for (SqlNode sqlNode : windows) {
      if (SqlUtil.containsAgg(sqlNode)) {
        throw buildCalciteContextException(
            "Aggregation inside window is currently not supported with syntax WINDOW W AS <DEF>. "
            + "Try providing window definition directly without alias",
            sqlNode
        );
      }
      if (sqlNode instanceof SqlWindow) {
        SqlWindow window = (SqlWindow) sqlNode;
        updateBoundsIfNeeded(window);
      }
    }
    super.validateWindowClause(select);
  }

  @Override
  protected SqlNode performUnconditionalRewrites(SqlNode node, final boolean underFrom)
  {
    if (node != null && (node.getKind() == SqlKind.IN || node.getKind() == SqlKind.NOT_IN)) {
      final SqlNode rewritten = rewriteInToScalarInArrayIfNeeded((SqlCall) node, underFrom);
      //noinspection ObjectEquality
      if (rewritten != node) {
        return rewritten;
      }
    }

    if (node instanceof SqlSelect) {
      aliasSelectItems((SqlSelect) node);
    }

    final SqlNode toRewrite;
    if (node != null && node.getKind() == SqlKind.COLON) {
      // Rewrite "x:path" to JSON_VALUE.
      toRewrite = rewriteColonToJsonValue((SqlCall) node);
    } else if (node instanceof SqlCall call && SqlLibraryOperators.INFIX_CAST.equals(call.getOperator())) {
      // Rewrite "x::TYPE" to standard CAST.
      toRewrite = SqlStdOperatorTable.CAST.createCall(call.getParserPosition(), call.getOperandList());
    } else {
      toRewrite = node;
    }

    return super.performUnconditionalRewrites(toRewrite, underFrom);
  }

  /**
   * Wraps select items in "AS" when {@link #deriveSelectItemAlias} has a better name for them. This must run
   * before other rewrites, since it looks at the syntax the user wrote.
   */
  private static void aliasSelectItems(final SqlSelect select)
  {
    final SqlNodeList selectList = select.getSelectList();
    final List<String> aliases = new ArrayList<>(selectList.size());
    final List<String> names = new ArrayList<>(selectList.size());
    for (int i = 0; i < selectList.size(); i++) {
      final SqlNode item = selectList.get(i);
      if (item instanceof SqlIdentifier && ((SqlIdentifier) item).isStar()) {
        // Keep all defaults, since we can't tell which names the star expands to.
        return;
      }
      final String alias = deriveSelectItemAlias(item);
      aliases.add(alias);
      // Use the ordinal, so unnamed items reserve the "EXPR$i" names that Calcite will generate for them.
      names.add(alias != null ? alias : SqlValidatorUtil.alias(item, i));
    }
    for (int i = 0; i < selectList.size(); i++) {
      final String alias = aliases.get(i);
      // Skip duplicate names, since we can't have two output columns with the same name and different types.
      if (alias != null && Collections.frequency(names, alias) == 1) {
        selectList.set(i, SqlValidatorUtil.addAlias(selectList.get(i), alias));
      }
    }
  }

  /**
   * Rewrites "x IN (values)" to "SCALAR_IN_ARRAY(x, values)", if appropriate. Checks the form of the IN and checks
   * the value of {@link QueryContext#getInFunctionThreshold()}.
   *
   * @param call      call to {@link SqlKind#IN} or {@link SqlKind#NOT_IN}
   * @param underFrom underFrom arg from {@link #performUnconditionalRewrites(SqlNode, boolean)}, used for
   *                  recursive calls
   *
   * @return rewritten call, or the original call if no rewrite was appropriate
   */
  private SqlNode rewriteInToScalarInArrayIfNeeded(final SqlCall call, final boolean underFrom)
  {
    if (call.getOperandList().size() == 2 && call.getOperandList().get(1) instanceof SqlNodeList) {
      // expr IN (values)
      final SqlNode exprNode = call.getOperandList().get(0);
      final SqlNodeList valuesNode = (SqlNodeList) call.getOperandList().get(1);

      // Confirm valuesNode is big enough to convert to SCALAR_IN_ARRAY, and references only nonnull literals.
      // (Can't include NULL literals in the conversion, because SCALAR_IN_ARRAY matches NULLs as if they were regular
      // values, whereas IN does not.)
      if (valuesNode.size() > plannerContext.queryContext().getInFunctionThreshold()
          && valuesNode.stream().allMatch(node -> node.getKind() == SqlKind.LITERAL && !SqlUtil.isNull(node))) {
        final SqlCall newCall = ScalarInArrayOperatorConversion.SQL_FUNCTION.createCall(
            call.getParserPosition(),
            performUnconditionalRewrites(exprNode, underFrom),
            SqlStdOperatorTable.ARRAY_VALUE_CONSTRUCTOR.createCall(valuesNode)
        );

        if (call.getKind() == SqlKind.NOT_IN) {
          return SqlStdOperatorTable.NOT.createCall(call.getParserPosition(), newCall);
        } else {
          return newCall;
        }
      }
    }

    return call;
  }

  /**
   * Restores the names of complex types in error messages.
   *
   * Since Calcite 1.43, {@link SqlCall#getCallSignature} describes operands using {@link SqlTypeUtil#asSqlType}, which
   * returns an empty string for {@link RowSignatures.ComplexSqlType}.
   * Without this, messages would say "{@code SUM(<>)}" rather than "{@code SUM(<COMPLEX<HYPERUNIQUE>>)}".
   */
  @Override
  public CalciteContextException newValidationError(
      final SqlNode node,
      final Resources.ExInst<SqlValidatorException> e
  )
  {
    if (node instanceof SqlCall) {
      final SqlCall call = (SqlCall) node;
      final List<String> calciteTypes = new ArrayList<>();
      final List<String> druidTypes = new ArrayList<>();

      for (final SqlNode operand : call.getOperandList()) {
        final RelDataType type = operand == null ? null : getValidatedNodeTypeIfKnown(operand);
        if (type != null) {
          final String calciteType = SqlTypeUtil.asSqlType(type, SqlTypeUtil.NullabilityDisplay.DoNotDisplay);
          calciteTypes.add(calciteType);
          druidTypes.add(type instanceof RowSignatures.ComplexSqlType ? type.toString() : calciteType);
        }
      }

      if (!calciteTypes.equals(druidTypes)) {
        final String message = e.str();
        final String fixedMessage = StringUtils.replace(
            message,
            SqlUtil.getOperatorSignature(call.getOperator(), calciteTypes),
            SqlUtil.getOperatorSignature(call.getOperator(), druidTypes)
        );
        if (!fixedMessage.equals(message)) {
          return buildCalciteContextException(fixedMessage, node);
        }
      }
    }

    return super.newValidationError(node, e);
  }

  public static CalciteContextException buildCalciteContextException(String message, SqlNode call)
  {
    return buildCalciteContextException(new CalciteException(message, null), message, call);
  }

  public static CalciteContextException buildCalciteContextException(Throwable t, String message, SqlNode call)
  {
    SqlParserPos pos = call.getParserPosition();
    return new CalciteContextException(
        message,
        t,
        pos.getLineNum(),
        pos.getColumnNum(),
        pos.getEndLineNum(),
        pos.getEndColumnNum()
    );
  }

  /**
   * Returns a preferred name for a select item. We use this so "x::TYPE" can be automatically named "x", and so
   * "x:a.b" can be named "b".
   */
  @Nullable
  private static String deriveSelectItemAlias(final SqlNode item)
  {
    if (item.getKind() == SqlKind.COLON) {
      final NestedPathPart lastPart = Util.last(getColonPathParts((SqlCall) item));
      if (lastPart instanceof NestedPathField && !lastPart.getPartIdentifier().isEmpty()) {
        return lastPart.getPartIdentifier();
      }
    } else if (item.getKind() == SqlKind.CAST) {
      final SqlCall cast = (SqlCall) item;

      // This rule is only for infix cast (x::TYPE), not regular CAST.
      if (SqlLibraryOperators.INFIX_CAST.equals(cast.getOperator())) {
        final SqlNode operand = cast.operand(0);
        if (operand instanceof SqlIdentifier identifier && !identifier.isStar()) {
          return Util.last(identifier.names);
        } else {
          return deriveSelectItemAlias(operand);
        }
      }
    }

    return null;
  }

  /**
   * Rewrites "x:a.b[0]" to "JSON_VALUE(x, '$.a.b[0]')". The parser only produces {@link SqlKind#COLON} when
   * {@link DruidConformance#isColonFieldAccessAllowed()}.
   *
   * @param call call to {@link SqlKind#COLON}, whose second operand is a {@link SqlNodeList} of path segments
   */
  private static SqlCall rewriteColonToJsonValue(final SqlCall call)
  {
    return SqlStdOperatorTable.JSON_VALUE.createCall(
        call.getParserPosition(),
        call.operand(0),
        SqlLiteral.createCharString(
            NestedPathFinder.toNormalizedJsonPath(getColonPathParts(call)),
            call.operand(1).getParserPosition()
        )
    );
  }

  /**
   * Returns the path of a {@link SqlKind#COLON} call, whose second operand is a {@link SqlNodeList} of identifiers,
   * string literals, and integer literals.
   */
  private static List<NestedPathPart> getColonPathParts(final SqlCall call)
  {
    final List<NestedPathPart> pathParts = new ArrayList<>();
    for (final SqlNode segment : (SqlNodeList) call.operand(1)) {
      if (segment instanceof SqlIdentifier) {
        pathParts.add(new NestedPathField(((SqlIdentifier) segment).getSimple()));
      } else if (segment instanceof SqlNumericLiteral) {
        pathParts.add(new NestedPathArrayElement(((SqlNumericLiteral) segment).intValue(true)));
      } else {
        // The parser accepts any string literal in brackets, including binary strings like X'61'.
        final SqlLiteral literal = SqlLiteral.unchain(segment);
        if (!(literal instanceof SqlCharStringLiteral)) {
          throw buildCalciteContextException(
              StringUtils.format(
                  "Invalid path element [%s] after ':'. Use a character string like ['x'] or an integer like [0].",
                  segment
              ),
              segment
          );
        }
        pathParts.add(new NestedPathField(literal.getValueAs(String.class)));
      }
    }
    return pathParts;
  }

  private SqlNode getSqlNodeFor(SqlInsert insert, int idx)
  {
    SqlNode src = insert.getSource();
    if (src instanceof SqlSelect) {
      SqlSelect sqlSelect = (SqlSelect) src;
      SqlNodeList selectList = sqlSelect.getSelectList();
      if (idx < selectList.size()) {
        return selectList.get(idx);
      }
    }
    return src;
  }

  private boolean isSqlCallDistinct(@Nullable SqlCall call)
  {
    return call != null
           && call.getFunctionQuantifier() != null
           && call.getFunctionQuantifier().getValue() == SqlSelectKeyword.DISTINCT;
  }
}
