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

package org.apache.druid.server.system.table.query;

import java.util.Map;
import java.util.function.Supplier;

/**
 * Contributes one engine's query executions on this server to the native {@code sys.queries} table. An engine that
 * keeps completed queries may contribute those too.
 */
public interface RunningQueryProvider
{
  /**
   * Returns the name of the engine that runs all of this provider's queries, as the {@code engine} column shows it.
   * A provider isn't asked for its queries when a filter on that column excludes its engine.
   */
  String getEngine();

  Iterable<Query> getQueries();

  /**
   * A query execution on this server.
   *
   * @param info supplies the query details, which are serialized to a JSON string, like the {@code info} column of the
   *             SQL {@code sys.queries} table. It's called only when a query reads that column.
   */
  record Query(
      String id,
      String state,
      Supplier<Map<String, Object>> info,
      String initialQueryId,
      boolean initialQuery,
      String server,
      String serverType
  )
  {
  }
}
