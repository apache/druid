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

package org.apache.druid.guice;

import com.google.inject.Binder;
import com.google.inject.multibindings.Multibinder;
import org.apache.druid.catalog.model.TableDefn;
import org.apache.druid.catalog.model.TableDefnRegistry;
import org.apache.druid.catalog.model.table.InputFormatDefn;
import org.apache.druid.catalog.model.table.InputSourceDefn;

/**
 * Adds definitions to the {@link TableDefnRegistry} which Guice provides. Extensions call these from their module to
 * make an input source or format available to catalog tables and to the table functions built on the registry.
 *
 * <p>Bind classes, not instances: the registry binds each definition to itself, so a definition must not be shared.
 *
 * <p>Each method declares all three sets, so an injector which loads an extension without {@link CatalogCoreModule},
 * which binds the built-in definitions, can still create a registry.
 */
public class TableDefnBindings
{
  private TableDefnBindings()
  {
  }

  public static void addTableDefn(final Binder binder, final Class<? extends TableDefn> clazz)
  {
    declareSets(binder);
    Multibinder.newSetBinder(binder, TableDefn.class).addBinding().to(clazz);
  }

  public static void addInputSourceDefn(final Binder binder, final Class<? extends InputSourceDefn> clazz)
  {
    declareSets(binder);
    Multibinder.newSetBinder(binder, InputSourceDefn.class).addBinding().to(clazz);
  }

  public static void addInputFormatDefn(final Binder binder, final Class<? extends InputFormatDefn> clazz)
  {
    declareSets(binder);
    Multibinder.newSetBinder(binder, InputFormatDefn.class).addBinding().to(clazz);
  }

  private static void declareSets(final Binder binder)
  {
    Multibinder.newSetBinder(binder, TableDefn.class);
    Multibinder.newSetBinder(binder, InputSourceDefn.class);
    Multibinder.newSetBinder(binder, InputFormatDefn.class);
  }
}
