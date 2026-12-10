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

package org.apache.druid.server.system.table;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.query.BadQueryContextException;
import org.apache.druid.query.QueryConfigProvider;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.DefaultValue;
import org.apache.druid.query.context.QueryContextParameter;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.context.constraint.ParameterConstraint;
import org.apache.druid.query.context.constraint.Range;
import org.apache.druid.query.context.docs.ParameterDocumentation;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.system.table.QueryContextParametersTableDescriptor.EffectiveSource;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Properties;

/**
 * Native row supplier for {@code sys.query_context_parameters}, which lists the query context parameters declared in
 * {@link QueryContextParameters#ALL} that users can set, together with their type, default, applicability and
 * documentation.
 * {@link QueryContextParameter.Visibility#SYSTEM} parameters, which only Druid sets, are excluded.
 *
 * <p>Rows hold every effective default.
 * The access from {@link QueryContextParametersTableDescriptor#getRowAuthorizer()} hides them from users who may not
 * read the Broker configuration.</p>
 */
public class QueryContextParametersTableDataProvider implements SystemTableDataProvider
{
  private final ObjectMapper jsonMapper;
  private final QueryConfigProvider queryConfigProvider;
  private final Properties properties;

  @Inject
  public QueryContextParametersTableDataProvider(
      @Json final ObjectMapper jsonMapper,
      final QueryConfigProvider queryConfigProvider,
      final Properties properties
  )
  {
    this.jsonMapper = jsonMapper;
    this.queryConfigProvider = queryConfigProvider;
    this.properties = properties;
  }

  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return SystemTableRowGroup.fromRows(
        () -> getRows(jsonMapper, queryConfigProvider, properties).iterator(),
        columns,
        maxRows
    );
  }

  /**
   * Returns a row for every parameter that users can set, in the table's row-signature order, with its effective
   * default.
   * Array columns hold {@code Object[]}s of strings.
   * The Broker dynamic configuration is read on every call, so that a change shows up on the next query.
   */
  public static List<Object[]> getRows(
      final ObjectMapper jsonMapper,
      final QueryConfigProvider queryConfigProvider,
      final Properties properties
  )
  {
    final QueryConfigProvider.ContextWithOverrides contextWithOverrides = queryConfigProvider.getContextWithOverrides();
    final QueryContext effectiveContext = contextWithOverrides.context();
    final QueryContext dynamicContext = contextWithOverrides.dynamicOverrides();
    final List<Object[]> rows = new ArrayList<>();
    for (final QueryContextParameter<?> parameter : QueryContextParameters.ALL.get().values()) {
      if (parameter.getVisibility() != QueryContextParameter.Visibility.SYSTEM) {
        rows.add(toRow(jsonMapper, properties, parameter, effectiveContext, dynamicContext));
      }
    }
    return rows;
  }

  /**
   * @param effectiveContext the default query context that queries get, the runtime properties merged with the
   *                         Broker dynamic configuration
   * @param dynamicContext   the Broker dynamic configuration part of it, to tell where a value comes from
   */
  private static Object[] toRow(
      final ObjectMapper jsonMapper,
      final Properties properties,
      final QueryContextParameter<?> parameter,
      final QueryContext effectiveContext,
      final QueryContext dynamicContext
  )
  {
    final Object contextValue = effectiveContext.get(parameter.getName());
    final Object builtInValue = parameter.getLiteralDefault();
    final String defaultProperty = defaultProperty(parameter);
    final String propertyValue = defaultProperty == null ? null : properties.getProperty(defaultProperty);
    final Object effectiveValue;
    final EffectiveSource effectiveSource;
    if (contextValue != null) {
      effectiveValue = parseOrRaw(parameter, contextValue);
      effectiveSource = dynamicContext.get(parameter.getName()) != null
                        ? EffectiveSource.BROKER_DYNAMIC_CONFIG
                        : EffectiveSource.DEFAULT_CONTEXT_PROPERTY;
    } else if (propertyValue != null) {
      effectiveValue = parseOrRaw(parameter, propertyValue);
      effectiveSource = EffectiveSource.RUNTIME_PROPERTY;
    } else if (builtInValue != null) {
      effectiveValue = builtInValue;
      effectiveSource = EffectiveSource.BUILT_IN;
    } else {
      effectiveValue = null;
      effectiveSource = null;
    }

    final ParameterDocumentation docs = parameter.getDocumentation();
    final Object[] row = new Object[QueryContextParametersTableDescriptor.ROW_SIGNATURE.size()];
    row[QueryContextParametersTableDescriptor.COL_NAME.index] = parameter.getName();
    row[QueryContextParametersTableDescriptor.COL_TYPE.index] = parameter.getType().getDisplayName();
    row[QueryContextParametersTableDescriptor.COL_VALUE_RANGE.index] = valueRange(parameter);
    row[QueryContextParametersTableDescriptor.COL_DEFAULT_VALUE.index] = defaultValue(jsonMapper, parameter);
    row[QueryContextParametersTableDescriptor.COL_EFFECTIVE_VALUE.index] =
        effectiveValue == null ? null : toJsonForm(jsonMapper, effectiveValue);
    row[QueryContextParametersTableDescriptor.COL_EFFECTIVE_SOURCE.index] =
        effectiveSource == null ? null : effectiveSource.name();
    row[QueryContextParametersTableDescriptor.COL_DEFAULT_DESCRIPTION.index] =
        docs.getDefaultDescription().orElse(null);
    row[QueryContextParametersTableDescriptor.COL_DESCRIPTION.index] = docs.getDescription();
    row[QueryContextParametersTableDescriptor.COL_VISIBILITY.index] = parameter.getVisibility().name();
    row[QueryContextParametersTableDescriptor.COL_QUERY_LANGUAGES.index] = names(docs.getQueries());
    row[QueryContextParametersTableDescriptor.COL_ENGINES.index] = names(docs.getEngines());
    row[QueryContextParametersTableDescriptor.COL_NATIVE_QUERY_TYPES.index] =
        docs.getEngines().contains(ParameterDocumentation.Engine.NATIVE) ? values(docs.getQueryTypes()) : null;
    row[QueryContextParametersTableDescriptor.COL_STATEMENT_TYPES.index] =
        docs.getQueries().contains(ParameterDocumentation.Query.SQL) ? names(docs.getStatementTypes()) : null;
    row[QueryContextParametersTableDescriptor.COL_SINCE.index] = parameter.getSince();
    row[QueryContextParametersTableDescriptor.COL_IS_NULLABLE.index] = parameter.isNullable() ? 1L : 0L;
    row[QueryContextParametersTableDescriptor.COL_DEPRECATION.index] = parameter.getDeprecationMessage();
    return row;
  }

  @Nullable
  private static String valueRange(final QueryContextParameter<?> parameter)
  {
    for (final ParameterConstraint<?> constraint : parameter.getConstraints()) {
      if (constraint instanceof Range.Constraint<?> range) {
        return "[" + range.getLowerBound() + ", " + range.getUpperBound() + "]";
      }
    }
    return null;
  }

  /**
   * Returns a configured value as the parameter reads it, so that it is shown in the same form as
   * {@code default_value}.
   * A value the parameter rejects is shown as configured.
   */
  private static Object parseOrRaw(final QueryContextParameter<?> parameter, final Object value)
  {
    try {
      return parameter.parse(value);
    }
    catch (BadQueryContextException e) {
      return value;
    }
  }

  private static Object[] names(final Collection<? extends Enum<?>> values)
  {
    return values.stream().sorted().map(Enum::name).toArray();
  }

  private static Object[] values(final Collection<? extends Enum<?>> values)
  {
    return values.stream().sorted().map(Enum::toString).toArray();
  }

  /**
   * The default_value column: a literal default in its JSON form, or {@code ${property}} for a default that is the
   * value of a runtime property.
   */
  @Nullable
  private static String defaultValue(final ObjectMapper jsonMapper, final QueryContextParameter<?> parameter)
  {
    return switch (parameter.getDefaultValue()) {
      case DefaultValue.Literal<?> literal -> toJsonForm(jsonMapper, literal.value());
      case DefaultValue.FromProperty<?> fromProperty -> "${" + fromProperty.property() + "}";
      case DefaultValue.None<?> _ -> null;
    };
  }

  /**
   * The runtime property that is the default of the parameter, if any.
   */
  @Nullable
  private static String defaultProperty(final QueryContextParameter<?> parameter)
  {
    return parameter.getDefaultValue() instanceof DefaultValue.FromProperty<?> fromProperty
           ? fromProperty.property()
           : null;
  }

  /**
   * Returns the value as it appears in a JSON query context: strings as is, other values as JSON text.
   */
  private static String toJsonForm(final ObjectMapper jsonMapper, final Object value)
  {
    final Object json = jsonMapper.convertValue(value, Object.class);
    if (json instanceof String) {
      return (String) json;
    }
    try {
      return jsonMapper.writeValueAsString(json);
    }
    catch (JsonProcessingException e) {
      throw DruidException.defensive(e, "Cannot serialize query context value[%s]", value);
    }
  }
}
