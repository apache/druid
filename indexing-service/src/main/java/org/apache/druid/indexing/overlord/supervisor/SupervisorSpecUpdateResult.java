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

package org.apache.druid.indexing.overlord.supervisor;

/**
 * Outcome of {@link SupervisorManager#createOrUpdateAndStartSupervisor(SupervisorSpec, boolean)}.
 */
public final class SupervisorSpecUpdateResult
{
  private final boolean modified;
  private final SupervisorSpecUpdateAction action;

  private SupervisorSpecUpdateResult(final boolean modified, final SupervisorSpecUpdateAction action)
  {
    this.modified = modified;
    this.action = action;
  }

  public static SupervisorSpecUpdateResult of(final boolean modified, final SupervisorSpecUpdateAction action)
  {
    return new SupervisorSpecUpdateResult(modified, action);
  }

  public boolean isModified()
  {
    return modified;
  }

  public SupervisorSpecUpdateAction getAction()
  {
    return action;
  }

  public boolean isRestarted()
  {
    return action != SupervisorSpecUpdateAction.NONE;
  }

}
