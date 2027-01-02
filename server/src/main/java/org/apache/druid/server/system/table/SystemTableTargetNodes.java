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

/**
 * Which nodes a cluster-scoped read of a system table reads rows from.
 */
public enum SystemTableTargetNodes
{
  /**
   * Every discovered service with one of the table's node roles contributes its own rows, gathered by the Broker.
   */
  ALL_NODES,

  /**
   * Only the current leader among the services with the table's single node role serves the table, such as
   * {@code sys.tasks} on the leader Overlord. Standby services don't own the table's state.
   */
  LEADER_ONLY,

  /**
   * Any one of the services with the table's single node role serves the whole table,
   * because every one of them reads the same shared state, such as {@code sys.unused_segments} from the metadata store.
   * The Broker picks one at random,
   * and tries another once if the one it picked can't be reached before it returns any row.
   */
  ANY_NODE
}
