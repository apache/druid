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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Throwables;
import org.apache.druid.catalog.model.CatalogUtils;
import org.apache.druid.catalog.model.ColumnSpec;
import org.apache.druid.catalog.model.TableDefnRegistry;
import org.apache.druid.catalog.model.table.BaseTableFunction.Parameter;
import org.apache.druid.catalog.model.table.ExternalTableSpec;
import org.apache.druid.catalog.model.table.FormattedInputSourceDefn;
import org.apache.druid.catalog.model.table.InputFormatDefn;
import org.apache.druid.catalog.model.table.ResolvedExternalTable;
import org.apache.druid.catalog.model.table.TableFunction;
import org.apache.druid.catalog.model.table.TableFunction.ParameterDefn;
import org.apache.druid.catalog.model.table.TableFunction.ParameterType;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.data.input.InputSource;
import org.apache.druid.error.DruidException;
import org.apache.druid.error.InvalidInput;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.utils.CollectionUtils;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.stream.Collectors;

/**
 * Definition of the {@link HdfsInputSource} for the {@code HDFS} SQL table function.
 *
 * <p>Each input format contributes its own parameters to the function. A parameter that belongs to a format other than
 * the one selected is rejected, rather than ignored.
 */
public class HdfsInputSourceDefn extends FormattedInputSourceDefn
{
  public static final String TYPE_KEY = HdfsInputSource.TYPE_KEY;
  public static final String PATHS_PARAMETER = "paths";

  private static final String PATHS_FIELD = "paths";

  /**
   * Arguments of the Parquet and ORC formats. The function always declares them, so that a call which uses one without
   * those extensions reaches {@link #convertArgsToFormat} and gets an error which says why.
   */
  private static final List<ParameterDefn> EXTENSION_FORMAT_PARAMETERS = List.of(
      new Parameter("binaryAsString", ParameterType.BOOLEAN, true),
      new Parameter("pruneColumns", ParameterType.BOOLEAN, true),
      new Parameter("directRead", ParameterType.BOOLEAN, true)
  );

  /**
   * Formats which the {@code HDFS} function documents but other extensions define, so a missing one gets a hint.
   */
  private static final Map<String, String> FORMAT_EXTENSIONS = Map.of(
      "parquet", "druid-parquet-extensions",
      "orc", "druid-orc-extensions"
  );

  private Map<String, InputFormatDefn> registeredFormats = Collections.emptyMap();

  @Override
  public void bind(TableDefnRegistry registry)
  {
    registeredFormats = registry.formats();
    super.bind(registry);
  }

  @Override
  public String typeValue()
  {
    return TYPE_KEY;
  }

  @Override
  protected Class<? extends InputSource> inputSourceClass()
  {
    return HdfsInputSource.class;
  }

  /**
   * Reports bad arguments as {@link InvalidInput} with the underlying reason. Otherwise, the planner turns the plain
   * {@link IAE}s of the base classes into an internal server error.
   */
  @Override
  protected AdHocTableFunction defineAdHocTableFunction()
  {
    return new AdHocTableFunction(super.defineAdHocTableFunction().parameters())
    {
      @Override
      public ExternalTableSpec apply(
          String fnName,
          Map<String, Object> args,
          List<ColumnSpec> columns,
          ObjectMapper jsonMapper
      )
      {
        try {
          return super.apply(fnName, args, columns, jsonMapper);
        }
        catch (IAE e) {
          if (e.getCause() == null) {
            throw InvalidInput.exception(e, "%s", e.getMessage());
          }

          throw InvalidInput.exception(e, "%s: %s", e.getMessage(), describe(Throwables.getRootCause(e)));
        }
      }
    };
  }

  private static String describe(Throwable t)
  {
    if (t instanceof JsonProcessingException) {
      // The full message adds a source location, which means nothing here.
      return ((JsonProcessingException) t).getOriginalMessage();
    }

    return t instanceof IllegalArgumentException ? t.getMessage() : t.toString();
  }

  @Override
  protected List<ParameterDefn> adHocTableFnParameters()
  {
    // Required, but marked optional for the reason given in FormattedInputSourceDefn#addFormatParameters.
    return Collections.singletonList(new Parameter(PATHS_PARAMETER, ParameterType.VARCHAR_ARRAY, true));
  }

  @Override
  protected List<ParameterDefn> addFormatParameters(List<ParameterDefn> properties)
  {
    final List<ParameterDefn> parameters = super.addFormatParameters(properties);
    final Set<String> declared = parameters.stream().map(ParameterDefn::name).collect(Collectors.toSet());
    final List<ParameterDefn> missing = EXTENSION_FORMAT_PARAMETERS.stream()
                                                                   .filter(param -> !declared.contains(param.name()))
                                                                   .toList();
    return CatalogUtils.concatLists(parameters, missing);
  }

  @Override
  protected void convertArgsToSourceMap(Map<String, Object> jsonMap, Map<String, Object> args)
  {
    final List<String> paths = CatalogUtils.getStringArray(args, PATHS_PARAMETER);
    if (CollectionUtils.isNullOrEmpty(paths)) {
      throw new IAE("Must provide one or more HDFS paths in the [%s] parameter", PATHS_PARAMETER);
    }

    if (paths.stream().anyMatch(path -> path.trim().isEmpty())) {
      throw new IAE("The [%s] parameter cannot contain a blank path", PATHS_PARAMETER);
    }

    jsonMap.put(InputSource.TYPE_PROPERTY, TYPE_KEY);
    jsonMap.put(PATHS_FIELD, paths);
  }

  @Override
  protected InputFormat convertArgsToFormat(Map<String, Object> args, List<ColumnSpec> columns, ObjectMapper jsonMapper)
  {
    final String formatType = CatalogUtils.getString(args, FORMAT_PARAMETER);
    final InputFormatDefn format = registeredFormats.get(formatType);
    if (format != null) {
      rejectParametersOfOtherFormats(format, args);
    } else if (formatType != null && FORMAT_EXTENSIONS.containsKey(formatType)) {
      throw InvalidInput.exception(
          "Format [%s] requires the [%s] extension to be loaded",
          formatType,
          FORMAT_EXTENSIONS.get(formatType)
      );
    }

    // The superclass reports a missing or unknown format.
    return super.convertArgsToFormat(args, columns, jsonMapper);
  }

  private void rejectParametersOfOtherFormats(InputFormatDefn format, Map<String, Object> args)
  {
    final Set<String> unsupported = registeredFormats.values()
                                                     .stream()
                                                     .flatMap(defn -> defn.parameters().stream())
                                                     .map(ParameterDefn::name)
                                                     .filter(args::containsKey)
                                                     .collect(Collectors.toCollection(TreeSet::new));
    EXTENSION_FORMAT_PARAMETERS.stream()
                               .map(ParameterDefn::name)
                               .filter(args::containsKey)
                               .forEach(unsupported::add);
    format.parameters().forEach(param -> unsupported.remove(param.name()));
    if (!unsupported.isEmpty()) {
      throw new IAE("Format [%s] does not support parameters %s", format.typeValue(), unsupported);
    }
  }

  @Override
  public void validate(ResolvedExternalTable table)
  {
    throw catalogTablesNotSupported();
  }

  @Override
  public TableFunction partialTableFn(ResolvedExternalTable table)
  {
    throw catalogTablesNotSupported();
  }

  @Override
  protected ExternalTableSpec convertCompletedTable(
      ResolvedExternalTable table,
      Map<String, Object> args,
      List<ColumnSpec> columns
  )
  {
    throw catalogTablesNotSupported();
  }

  /**
   * Only the {@code HDFS} table function uses this definition. The catalog rejects HDFS tables when they are saved.
   */
  private static DruidException catalogTablesNotSupported()
  {
    return InvalidInput.exception("Catalog tables do not support the [%s] input source", TYPE_KEY);
  }
}
