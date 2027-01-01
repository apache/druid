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

package org.apache.druid.catalog.model;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Strings;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.catalog.model.table.DatasourceDefn;
import org.apache.druid.catalog.model.table.ExternalTableDefn;
import org.apache.druid.catalog.model.table.HttpInputSourceDefn;
import org.apache.druid.catalog.model.table.InlineInputSourceDefn;
import org.apache.druid.catalog.model.table.InputFormatDefn;
import org.apache.druid.catalog.model.table.InputFormats;
import org.apache.druid.catalog.model.table.InputSourceDefn;
import org.apache.druid.catalog.model.table.LocalInputSourceDefn;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.java.util.common.IAE;

import javax.annotation.Nullable;
import javax.inject.Inject;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Registry of the table types supported in the catalog. This registry
 * is used to validate insertions and updates. A table spec has a type field.
 * That spec is said to be "resolved" when we use that type field to look up
 * the definition for that type, and combine them into a {@link ResolvedTable}.
 * <p>
 * Note an inherent race condition:
 * once a record is written into the metadata DB, that record has a life
 * independent of what happens in this table. It may be that a catalog entry
 * is created for a table type defined in an extension. Later, that extension
 * is removed. The system must still work with the now "unknown" table types
 * in the DB. But, we won't allow the use of, changes to, or new instances of
 * that type. The choice is to delete the now undefined table, or restore the
 * extension.
 * <p>
 * Holds onto the JSON mapper to simplify the resolution process: the
 * {@link ResolvedTable} provides the mapper used to serialize the table spec.
 * <p>
 * Guice provides one registry, which holds the built-in definitions plus those
 * extensions add through {@link org.apache.druid.guice.TableDefnBindings}.
 */
public class TableDefnRegistry
{
  private final Map<String, TableDefn> tableDefns;
  private final Map<String, InputSourceDefn> inputSourceDefns;
  private final Map<String, InputFormatDefn> inputFormatDefns;
  private final ObjectMapper jsonMapper;

  /**
   * Creates a registry which holds exactly the given definitions. Use {@link #builtinTableDefns()},
   * {@link #builtinInputSourceDefns()} and {@link #builtinInputFormatDefns()} to include the built-in ones.
   * Table and input source definitions are bound to this registry, so they must not be shared with another one.
   */
  public TableDefnRegistry(
      @Nullable final List<TableDefn> tableDefns,
      @Nullable final List<InputSourceDefn> inputSourceDefns,
      @Nullable final List<InputFormatDefn> inputFormatDefns,
      final ObjectMapper jsonMapper
  )
  {
    this.jsonMapper = jsonMapper;

    ImmutableMap.Builder<String, TableDefn> tableBuilder = ImmutableMap.builder();
    for (TableDefn defn : nullToEmpty(tableDefns)) {
      tableBuilder.put(defn.typeValue(), defn);
    }
    this.tableDefns = tableBuilder.build();

    ImmutableMap.Builder<String, InputSourceDefn> sourceBuilder = ImmutableMap.builder();
    for (InputSourceDefn defn : nullToEmpty(inputSourceDefns)) {
      sourceBuilder.put(defn.typeValue(), defn);
    }
    this.inputSourceDefns = sourceBuilder.build();

    ImmutableMap.Builder<String, InputFormatDefn> formatBuilder = ImmutableMap.builder();
    for (InputFormatDefn defn : nullToEmpty(inputFormatDefns)) {
      formatBuilder.put(defn.typeValue(), defn);
    }
    this.inputFormatDefns = formatBuilder.build();

    // Initialize all items once the entire set of bindings is defined.
    for (InputSourceDefn defn : this.inputSourceDefns.values()) {
      defn.bind(this);
    }
    for (TableDefn defn : this.tableDefns.values()) {
      defn.bind(this);
    }
  }

  /**
   * Creates the registry which Guice provides, from every definition bound through
   * {@link org.apache.druid.guice.TableDefnBindings}.
   */
  @Inject
  public TableDefnRegistry(
      final Set<TableDefn> tableDefns,
      final Set<InputSourceDefn> inputSourceDefns,
      final Set<InputFormatDefn> inputFormatDefns,
      @Json final ObjectMapper jsonMapper
  )
  {
    this(List.copyOf(tableDefns), List.copyOf(inputSourceDefns), List.copyOf(inputFormatDefns), jsonMapper);
  }

  /**
   * Creates a registry which holds only the built-in definitions, for use outside Guice.
   */
  public TableDefnRegistry(final ObjectMapper jsonMapper)
  {
    this(builtinTableDefns(), builtinInputSourceDefns(), builtinInputFormatDefns(), jsonMapper);
  }

  public static List<TableDefn> builtinTableDefns()
  {
    return Arrays.asList(new DatasourceDefn(), new ExternalTableDefn());
  }

  public static List<InputSourceDefn> builtinInputSourceDefns()
  {
    return Arrays.asList(new InlineInputSourceDefn(), new HttpInputSourceDefn(), new LocalInputSourceDefn());
  }

  public static List<InputFormatDefn> builtinInputFormatDefns()
  {
    return Arrays.asList(
        new InputFormats.CsvFormatDefn(),
        new InputFormats.DelimitedFormatDefn(),
        new InputFormats.JsonFormatDefn()
    );
  }

  private static <T> List<T> nullToEmpty(@Nullable List<T> list)
  {
    return list == null ? List.of() : list;
  }

  public TableDefn tableDefnFor(String type)
  {
    return tableDefns.get(type);
  }

  public ObjectMapper jsonMapper()
  {
    return jsonMapper;
  }

  public ResolvedTable resolve(TableSpec spec)
  {
    String type = spec.type();
    if (Strings.isNullOrEmpty(type)) {
      throw new IAE("The table type is required.");
    }
    TableDefn defn = tableDefns.get(type);
    if (defn == null) {
      throw new IAE("Table type [%s] is not valid.", type);
    }
    return new ResolvedTable(defn, spec, jsonMapper);
  }

  /**
   * Return input source definition for the given input source type name, or
   * {@code null} if there is no such definition.
   */
  public InputSourceDefn inputSourceDefnFor(String type)
  {
    return inputSourceDefns.get(type);
  }

  /**
   * Return input format definition for the given input format type name, or
   * {@code null} if there is no such definition.
   */
  public InputFormatDefn inputFormatDefnFor(String type)
  {
    return inputFormatDefns.get(type);
  }

  public Map<String, InputFormatDefn> formats()
  {
    return inputFormatDefns;
  }
}
