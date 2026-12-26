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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.base.Optional;
import com.google.inject.Inject;
import org.apache.druid.error.DruidException;
import org.apache.druid.guice.annotations.Json;
import org.apache.druid.indexing.overlord.TaskMaster;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.server.system.table.SupervisorTableDescriptor;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableStringFilters;

import javax.annotation.Nullable;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Set;

/**
 * Native row supplier for {@code sys.supervisors}, served by the leader Overlord.
 *
 * <p>Rows hold the same values as the supervisor statuses that {@code GET /druid/indexer/v1/supervisor?system} returns.
 * Columns that aren't read are left null, so the spec isn't serialized and the supervisor state isn't looked up unless
 * a column that needs them is read.</p>
 */
public class SupervisorsTableDataProvider implements SystemTableDataProvider
{
  private static final Set<String> PUSHDOWN_COLUMNS = Set.of(SupervisorTableDescriptor.COL_SUPERVISOR_ID.name);

  private static final int SUPERVISOR_ID = SupervisorTableDescriptor.COL_SUPERVISOR_ID.index;
  private static final int DATASOURCE = SupervisorTableDescriptor.COL_DATASOURCE.index;
  private static final int STATE = SupervisorTableDescriptor.COL_STATE.index;
  private static final int DETAILED_STATE = SupervisorTableDescriptor.COL_DETAILED_STATE.index;
  private static final int HEALTHY = SupervisorTableDescriptor.COL_HEALTHY.index;
  private static final int TYPE = SupervisorTableDescriptor.COL_TYPE.index;
  private static final int SOURCE = SupervisorTableDescriptor.COL_SOURCE.index;
  private static final int SUSPENDED = SupervisorTableDescriptor.COL_SUSPENDED.index;
  private static final int SPEC = SupervisorTableDescriptor.COL_SPEC.index;

  private final TaskMaster taskMaster;
  private final ObjectMapper objectMapper;

  @Inject
  public SupervisorsTableDataProvider(
      final TaskMaster taskMaster,
      @Json final ObjectMapper objectMapper
  )
  {
    this.taskMaster = taskMaster;
    this.objectMapper = objectMapper;
  }

  /**
   * Returns {@code supervisor_id}, whose filters let the Overlord build rows for only the matching supervisors.
   */
  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  /**
   * Returns the rows of the supervisors that the filters on {@code supervisor_id} allow.
   * Each pass checks that this Overlord is the leader, reads the supervisor ids again, and fills one reused row group
   * with each group of rows.
   * Each column is filled only if {@code columns} says it is read.
   * The framework adds {@code datasource} to the columns, since rows are authorized by it.
   * The state columns, which need the supervisor's state, and the {@code spec} column, which serializes the spec, are
   * looked up or computed only then.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    // A null value set means the query doesn't restrict supervisor_id.
    final Set<String> supervisorIdFilter =
        SystemTableStringFilters.getStringValues(filters).get(SupervisorTableDescriptor.COL_SUPERVISOR_ID.name);
    final ColumnsToRead columnsToRead = new ColumnsToRead(columns);
    return () -> new RowGroupIterator(
        getSupervisorManager(),
        supervisorIdFilter,
        columnsToRead,
        new SystemTableRowGroup(columns.getRowSignature(), maxRows)
    );
  }

  /**
   * Returns the supervisor manager, which {@link TaskMaster} has only while this Overlord is the full leader.
   */
  private SupervisorManager getSupervisorManager()
  {
    final Optional<SupervisorManager> manager = taskMaster.getSupervisorManager();
    if (!manager.isPresent()) {
      throw notLeader();
    }
    return manager.get();
  }

  private static DruidException notLeader()
  {
    return DruidException.forPersona(DruidException.Persona.OPERATOR)
                         .ofCategory(DruidException.Category.SERVICE_UNAVAILABLE)
                         .build("sys.supervisors must be read from the current Overlord leader");
  }

  /**
   * Which columns are read.
   */
  private static class ColumnsToRead
  {
    private final boolean supervisorId;
    private final boolean dataSource;
    private final boolean state;
    private final boolean type;
    private final boolean source;
    private final boolean suspended;
    private final boolean spec;

    private ColumnsToRead(final SystemTableColumnSelection columns)
    {
      this.supervisorId = columns.isRead(SUPERVISOR_ID);
      this.dataSource = columns.isRead(DATASOURCE);
      this.state = columns.isRead(STATE) || columns.isRead(DETAILED_STATE) || columns.isRead(HEALTHY);
      this.type = columns.isRead(TYPE);
      this.source = columns.isRead(SOURCE);
      this.suspended = columns.isRead(SUSPENDED);
      this.spec = columns.isRead(SPEC);
    }
  }

  /**
   * One pass over the supervisors, which refills one row group with each group of rows.
   */
  private class RowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final SupervisorManager manager;
    @Nullable
    private final Set<String> supervisorIdFilter;
    private final ColumnsToRead columnsToRead;
    private final SystemTableRowGroup rowGroup;
    private final Iterator<String> supervisorIds;
    private boolean ready;
    private boolean done;

    RowGroupIterator(
        final SupervisorManager manager,
        @Nullable final Set<String> supervisorIdFilter,
        final ColumnsToRead columnsToRead,
        final SystemTableRowGroup rowGroup
    )
    {
      this.manager = manager;
      this.supervisorIdFilter = supervisorIdFilter;
      this.columnsToRead = columnsToRead;
      this.rowGroup = rowGroup;
      // Copy the ids, since the manager's set changes as supervisors are created and terminated.
      this.supervisorIds = List.copyOf(manager.getSupervisorIds()).iterator();
    }

    @Override
    public boolean hasNext()
    {
      if (!ready && !done) {
        int row = 0;
        while (row < rowGroup.capacity() && supervisorIds.hasNext()) {
          final String supervisorId = supervisorIds.next();
          if (supervisorIdFilter != null && !supervisorIdFilter.contains(supervisorId)) {
            continue;
          }
          final Optional<SupervisorSpec> spec = manager.getSupervisorSpec(supervisorId);
          if (spec.isPresent()) {
            writeRow(row++, supervisorId, spec.get());
          }
        }
        // Losing leadership clears the supervisor manager while the rows are read, which would otherwise return a
        // partial or empty table.
        // So once the ids run out, the pass ends only if this Overlord is still the leader.
        if (!supervisorIds.hasNext()) {
          if (!taskMaster.isFullLeader()) {
            throw notLeader();
          }
          done = true;
        }
        rowGroup.setSize(row);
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
      return rowGroup;
    }

    /**
     * Fills the read columns of one row, setting a value or null in each of them, since the row group is reused.
     */
    private void writeRow(final int row, final String supervisorId, final SupervisorSpec spec)
    {
      if (columnsToRead.supervisorId) {
        rowGroup.setString(SUPERVISOR_ID, row, supervisorId);
      }
      if (columnsToRead.dataSource) {
        rowGroup.setString(DATASOURCE, row, spec.getDataSources().stream().findFirst().orElse(null));
      }
      if (columnsToRead.state) {
        final Optional<SupervisorStateManager.State> state = manager.getSupervisorState(supervisorId);
        // A supervisor without a state is reported as unhealthy, as in the supervisor status API.
        rowGroup.setLong(HEALTHY, row, state.isPresent() && state.get().isHealthy() ? 1L : 0L);
        if (state.isPresent()) {
          rowGroup.setString(STATE, row, state.get().getBasicState().toString());
          rowGroup.setString(DETAILED_STATE, row, state.get().toString());
        } else {
          rowGroup.setNull(STATE, row);
          rowGroup.setNull(DETAILED_STATE, row);
        }
      }
      if (columnsToRead.type) {
        rowGroup.setString(TYPE, row, spec.getType());
      }
      if (columnsToRead.source) {
        rowGroup.setString(SOURCE, row, spec.getSource());
      }
      if (columnsToRead.suspended) {
        rowGroup.setLong(SUSPENDED, row, spec.isSuspended() ? 1L : 0L);
      }
      if (columnsToRead.spec) {
        try {
          // Serialize the spec, so the Broker doesn't need bindings for every SupervisorSpec subtype.
          rowGroup.setString(SPEC, row, objectMapper.writeValueAsString(spec));
        }
        catch (JsonProcessingException e) {
          throw DruidException.defensive(e, "Failed to serialize spec of supervisor[%s]", supervisorId);
        }
      }
    }
  }
}
