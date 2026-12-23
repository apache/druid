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
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Properties;

/**
 * Native row supplier for {@code sys.query_context_parameters}, which lists the query context parameters declared in
 * {@link QueryContextParameters#ALL} that users can set, together with their type, default, applicability and
 * documentation.
 * {@link QueryContextParameter.Visibility#SYSTEM} parameters, which only Druid sets, are excluded.
 *
 * <p>Row groups hold every effective default.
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

  /**
   * Returns row groups that hold a row for every parameter that users can set, with only the selected columns filled.
   * Array columns hold {@code Object[]}s of strings.
   * The Broker dynamic configuration is read once per pass over the row groups, so that a change shows up on the next
   * query.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return () -> new RowGroupIterator(columns, maxRows);
  }

  /**
   * Fills one row group at a time with the parameters that users can set.
   * The same row group is refilled for each group, as {@link SystemTableRowGroup} allows.
   */
  private class RowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final SystemTableColumnSelection columns;
    private final SystemTableRowGroup group;
    private final Iterator<QueryContextParameter<?>> parameters;
    private final boolean readsEffectiveDefault;

    /**
     * The default query context that queries get, the runtime properties merged with the Broker dynamic
     * configuration, or null if the effective default isn't read.
     */
    @Nullable
    private final QueryContext effectiveContext;

    /**
     * The Broker dynamic configuration part of {@link #effectiveContext}, to tell where a value comes from.
     */
    @Nullable
    private final QueryContext dynamicContext;
    private boolean ready;

    RowGroupIterator(final SystemTableColumnSelection columns, final int maxRows)
    {
      this.columns = columns;
      this.group = new SystemTableRowGroup(columns.getRowSignature(), maxRows);
      this.parameters = QueryContextParameters.ALL
          .get()
          .values()
          .stream()
          .filter(parameter -> parameter.getVisibility() != QueryContextParameter.Visibility.SYSTEM)
          .iterator();
      this.readsEffectiveDefault = isRead(QueryContextParametersTableDescriptor.COL_EFFECTIVE_VALUE)
                                   || isRead(QueryContextParametersTableDescriptor.COL_EFFECTIVE_SOURCE);
      if (readsEffectiveDefault) {
        final QueryConfigProvider.ContextWithOverrides contextWithOverrides =
            queryConfigProvider.getContextWithOverrides();
        this.effectiveContext = contextWithOverrides.context();
        this.dynamicContext = contextWithOverrides.dynamicOverrides();
      } else {
        this.effectiveContext = null;
        this.dynamicContext = null;
      }
    }

    @Override
    public boolean hasNext()
    {
      if (!ready) {
        int row = 0;
        for (; row < group.capacity() && parameters.hasNext(); row++) {
          fillRow(row, parameters.next());
        }
        group.setSize(row);
        ready = row > 0;
      }
      return ready;
    }

    @Override
    public SystemTableRowGroup next()
    {
      if (!hasNext()) {
        throw new NoSuchElementException();
      }
      ready = false;
      return group;
    }

    private void fillRow(final int row, final QueryContextParameter<?> parameter)
    {
      final ParameterDocumentation docs = parameter.getDocumentation();
      setString(row, QueryContextParametersTableDescriptor.COL_NAME, parameter.getName());
      setString(row, QueryContextParametersTableDescriptor.COL_TYPE, parameter.getType().getDisplayName());
      if (isRead(QueryContextParametersTableDescriptor.COL_VALUE_RANGE)) {
        setString(row, QueryContextParametersTableDescriptor.COL_VALUE_RANGE, valueRange(parameter));
      }
      if (isRead(QueryContextParametersTableDescriptor.COL_DEFAULT_VALUE)) {
        setString(row, QueryContextParametersTableDescriptor.COL_DEFAULT_VALUE, defaultValue(jsonMapper, parameter));
      }
      if (readsEffectiveDefault) {
        fillEffectiveDefault(row, parameter);
      }
      setString(
          row,
          QueryContextParametersTableDescriptor.COL_DEFAULT_DESCRIPTION,
          docs.getDefaultDescription().orElse(null)
      );
      setString(row, QueryContextParametersTableDescriptor.COL_DESCRIPTION, docs.getDescription());
      setString(row, QueryContextParametersTableDescriptor.COL_VISIBILITY, parameter.getVisibility().name());
      if (isRead(QueryContextParametersTableDescriptor.COL_QUERY_LANGUAGES)) {
        setObject(row, QueryContextParametersTableDescriptor.COL_QUERY_LANGUAGES, names(docs.getQueries()));
      }
      if (isRead(QueryContextParametersTableDescriptor.COL_ENGINES)) {
        setObject(row, QueryContextParametersTableDescriptor.COL_ENGINES, names(docs.getEngines()));
      }
      if (isRead(QueryContextParametersTableDescriptor.COL_NATIVE_QUERY_TYPES)) {
        setObject(
            row,
            QueryContextParametersTableDescriptor.COL_NATIVE_QUERY_TYPES,
            docs.getEngines().contains(ParameterDocumentation.Engine.NATIVE) ? values(docs.getQueryTypes()) : null
        );
      }
      if (isRead(QueryContextParametersTableDescriptor.COL_STATEMENT_TYPES)) {
        setObject(
            row,
            QueryContextParametersTableDescriptor.COL_STATEMENT_TYPES,
            docs.getQueries().contains(ParameterDocumentation.Query.SQL) ? names(docs.getStatementTypes()) : null
        );
      }
      setString(row, QueryContextParametersTableDescriptor.COL_SINCE, parameter.getSince());
      if (isRead(QueryContextParametersTableDescriptor.COL_IS_NULLABLE)) {
        group.setLong(
            QueryContextParametersTableDescriptor.COL_IS_NULLABLE.index,
            row,
            parameter.isNullable() ? 1L : 0L
        );
      }
      setString(row, QueryContextParametersTableDescriptor.COL_DEPRECATION, parameter.getDeprecationMessage());
    }

    /**
     * Fills the effective default of a parameter, and where it comes from, in increasing precedence: the built-in
     * default, the runtime property that is the default of the parameter, and the default query context.
     */
    private void fillEffectiveDefault(final int row, final QueryContextParameter<?> parameter)
    {
      final Object contextValue = effectiveContext.get(parameter.getName());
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
      } else if (parameter.getLiteralDefault() != null) {
        effectiveValue = parameter.getLiteralDefault();
        effectiveSource = EffectiveSource.BUILT_IN;
      } else {
        effectiveValue = null;
        effectiveSource = null;
      }
      if (isRead(QueryContextParametersTableDescriptor.COL_EFFECTIVE_VALUE)) {
        setString(
            row,
            QueryContextParametersTableDescriptor.COL_EFFECTIVE_VALUE,
            effectiveValue == null ? null : toJsonForm(jsonMapper, effectiveValue)
        );
      }
      setString(
          row,
          QueryContextParametersTableDescriptor.COL_EFFECTIVE_SOURCE,
          effectiveSource == null ? null : effectiveSource.name()
      );
    }

    private boolean isRead(final SystemTableColumn column)
    {
      return columns.isRead(column.index);
    }

    /**
     * Sets a value of a {@code STRING} column, if the column is read.
     * Only values that are cheap to compute are passed here; the others are computed only if their column is read.
     */
    private void setString(final int row, final SystemTableColumn column, @Nullable final String value)
    {
      if (isRead(column)) {
        group.setString(column.index, row, value);
      }
    }

    /**
     * Sets a value of an array column.
     * Callers check that the column is read before they compute the value.
     */
    private void setObject(final int row, final SystemTableColumn column, @Nullable final Object value)
    {
      group.setObject(column.index, row, value);
    }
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
      // The value isn't in the message: it may be an effective default that the caller may not read.
      throw DruidException.defensive(e, "Cannot serialize a query context value of type[%s]", value.getClass().getName());
    }
  }
}
