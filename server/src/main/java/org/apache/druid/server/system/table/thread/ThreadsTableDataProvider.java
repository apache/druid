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

package org.apache.druid.server.system.table.thread;

import com.google.inject.Inject;
import org.apache.druid.discovery.NodeRole;
import org.apache.druid.guice.annotations.Self;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.segment.column.RowSignature;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.system.table.SystemTableColumn;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableDataProvider;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.apache.druid.server.system.table.SystemTableStringFilters;

import javax.annotation.Nullable;
import java.lang.management.LockInfo;
import java.lang.management.ManagementFactory;
import java.lang.management.MonitorInfo;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.Collections;
import java.util.HashSet;
import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.function.LongUnaryOperator;

/**
 * Native row supplier for {@code sys.threads}.
 *
 * <p>Each pass over the rows takes a thread dump of this service.
 * The service returns no rows unless it matches the filters on {@code server} and {@code service_name}.
 * SQL queries must filter on {@code server},
 * which {@link ThreadsTableDescriptor#validateNodeQuery} checks on the Broker.</p>
 */
public class ThreadsTableDataProvider implements SystemTableDataProvider
{
  private static final Set<String> PUSHDOWN_COLUMNS =
      Set.of(ThreadsTableDescriptor.COL_SERVER.name, ThreadsTableDescriptor.COL_SERVICE_NAME.name);

  private final DruidNode selfNode;
  private final Set<NodeRole> selfNodeRoles;

  @Inject
  public ThreadsTableDataProvider(
      @Self final DruidNode selfNode,
      @Self final Set<NodeRole> selfNodeRoles
  )
  {
    this.selfNode = selfNode;
    this.selfNodeRoles = selfNodeRoles;
  }

  @Override
  public Set<String> getPushdownColumns()
  {
    return PUSHDOWN_COLUMNS;
  }

  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows
  )
  {
    return getRowGroups(filters, columns, maxRows, QueryContext.empty());
  }

  /**
   * Returns this service's threads, filling only the columns that the query reads.
   * Each pass over the result takes a new thread dump, and fills the row groups from it directly.
   * The columns that cost the most are skipped when unread:
   * {@code stack}, which needs every thread's frames and locks,
   * {@code is_deadlocked}, which needs deadlock detection,
   * the two CPU time columns, which need one call per thread,
   * and {@code node_roles} and {@code collected_at}, which are formatted.
   * The row authorizer reads no column, so no column must be filled.
   */
  @Override
  public Iterable<SystemTableRowGroup> getRowGroups(
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final int maxRows,
      final QueryContext queryContext
  )
  {
    // Read the depth first, so an invalid value fails the query even on a service that returns no rows.
    final int maxStackTraceFrameDepth = queryContext.get(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH);

    final String server = selfNode.getHostAndPortToUse();
    final Map<String, Set<String>> allowedValues = SystemTableStringFilters.getStringValues(filters);
    final Set<String> allowedServers = allowedValues.get(ThreadsTableDescriptor.COL_SERVER.name);
    final Set<String> allowedServices = allowedValues.get(ThreadsTableDescriptor.COL_SERVICE_NAME.name);
    if ((allowedServers != null && !allowedServers.contains(server))
        || (allowedServices != null && !allowedServices.contains(selfNode.getServiceName()))) {
      return Collections.emptyList();
    }

    final String nodeRoles = columns.isRead(ThreadsTableDescriptor.COL_NODE_ROLES.index)
                             ? selfNodeRoles.stream().map(NodeRole::getJsonName).sorted().toList().toString()
                             : null;
    return () -> new ThreadRowGroupIterator(
        server,
        selfNode.getServiceName(),
        nodeRoles,
        maxStackTraceFrameDepth,
        columns,
        maxRows
    );
  }

  /**
   * Takes a thread dump of this service, and fills one row group at a time with its threads.
   * The same row group is refilled for each group of the pass.
   */
  private static class ThreadRowGroupIterator implements Iterator<SystemTableRowGroup>
  {
    private final String server;
    private final String serviceName;
    @Nullable
    private final String nodeRoles;
    @Nullable
    private final String collectedAt;
    private final ThreadMXBean threadMxBean;
    private final ThreadInfo[] threadInfos;
    @Nullable
    private final Set<Long> deadlockedThreadIds;
    private final boolean readsCpuTime;
    private final boolean readsUserCpuTime;
    private final boolean cpuTimeEnabled;
    private final boolean[] read;
    private final SystemTableRowGroup group;
    private final int maxRows;
    private int nextThread;
    private boolean ready;

    private ThreadRowGroupIterator(
        final String server,
        final String serviceName,
        @Nullable final String nodeRoles,
        final int maxStackTraceFrameDepth,
        final SystemTableColumnSelection columns,
        final int maxRows
    )
    {
      final RowSignature signature = columns.getRowSignature();
      this.read = new boolean[signature.size()];
      for (int column = 0; column < read.length; column++) {
        read[column] = columns.isRead(column);
      }
      this.server = server;
      this.serviceName = serviceName;
      this.nodeRoles = nodeRoles;
      this.maxRows = maxRows;
      this.group = new SystemTableRowGroup(signature, maxRows);

      final boolean readsStack = read[ThreadsTableDescriptor.COL_STACK.index];
      this.readsCpuTime = read[ThreadsTableDescriptor.COL_CPU_TIME_NS.index];
      this.readsUserCpuTime = read[ThreadsTableDescriptor.COL_USER_CPU_TIME_NS.index];
      this.collectedAt = read[ThreadsTableDescriptor.COL_COLLECTED_AT.index] ? DateTimes.nowUtc().toString() : null;
      this.threadMxBean = ManagementFactory.getThreadMXBean();
      this.cpuTimeEnabled = (readsCpuTime || readsUserCpuTime) && isCpuTimeEnabled(threadMxBean);
      this.deadlockedThreadIds = read[ThreadsTableDescriptor.COL_IS_DEADLOCKED.index]
                                 ? findDeadlockedThreadIds(threadMxBean)
                                 : null;
      // Frames and held locks are only needed to format the stack.
      this.threadInfos = threadMxBean.getThreadInfo(
          threadMxBean.getAllThreadIds(),
          readsStack && threadMxBean.isObjectMonitorUsageSupported(),
          readsStack && threadMxBean.isSynchronizerUsageSupported(),
          readsStack ? maxStackTraceFrameDepth : 0
      );
    }

    @Override
    public boolean hasNext()
    {
      if (!ready) {
        int row = 0;
        while (row < maxRows && nextThread < threadInfos.length) {
          final ThreadInfo threadInfo = threadInfos[nextThread++];
          // A thread that ended after its ID was read has no info.
          if (threadInfo != null) {
            fillRow(row++, threadInfo);
          }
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

    private void fillRow(final int row, final ThreadInfo threadInfo)
    {
      final long threadId = threadInfo.getThreadId();
      setString(ThreadsTableDescriptor.COL_SERVER, row, server);
      setString(ThreadsTableDescriptor.COL_SERVICE_NAME, row, serviceName);
      setString(ThreadsTableDescriptor.COL_NODE_ROLES, row, nodeRoles);
      setString(ThreadsTableDescriptor.COL_COLLECTED_AT, row, collectedAt);
      setLong(ThreadsTableDescriptor.COL_THREAD_ID, row, threadId);
      setString(ThreadsTableDescriptor.COL_THREAD_NAME, row, threadInfo.getThreadName());
      setString(ThreadsTableDescriptor.COL_THREAD_STATE, row, threadInfo.getThreadState().name());
      setLong(ThreadsTableDescriptor.COL_DAEMON, row, threadInfo.isDaemon() ? 1L : 0L);
      setLong(ThreadsTableDescriptor.COL_PRIORITY, row, (long) threadInfo.getPriority());
      if (readsCpuTime) {
        setLong(
            ThreadsTableDescriptor.COL_CPU_TIME_NS,
            row,
            cpuTimeEnabled ? getThreadTime(threadMxBean::getThreadCpuTime, threadId) : null
        );
      }
      if (readsUserCpuTime) {
        setLong(
            ThreadsTableDescriptor.COL_USER_CPU_TIME_NS,
            row,
            cpuTimeEnabled ? getThreadTime(threadMxBean::getThreadUserTime, threadId) : null
        );
      }
      setString(ThreadsTableDescriptor.COL_LOCK_NAME, row, threadInfo.getLockName());
      final long lockOwnerId = threadInfo.getLockOwnerId();
      setLong(ThreadsTableDescriptor.COL_LOCK_OWNER_ID, row, lockOwnerId < 0 ? null : lockOwnerId);
      setString(ThreadsTableDescriptor.COL_LOCK_OWNER_NAME, row, threadInfo.getLockOwnerName());
      if (deadlockedThreadIds != null) {
        setLong(ThreadsTableDescriptor.COL_IS_DEADLOCKED, row, deadlockedThreadIds.contains(threadId) ? 1L : 0L);
      }
      if (read[ThreadsTableDescriptor.COL_STACK.index]) {
        group.setString(ThreadsTableDescriptor.COL_STACK.index, row, formatThreadInfo(threadInfo));
      }
      setString(ThreadsTableDescriptor.COL_ERROR_MESSAGE, row, null);
    }

    /**
     * Sets a value of a {@code STRING} column, if the query reads it.
     */
    private void setString(final SystemTableColumn column, final int row, @Nullable final String value)
    {
      if (read[column.index]) {
        group.setString(column.index, row, value);
      }
    }

    /**
     * Sets a value of a {@code LONG} column, if the query reads it.
     */
    private void setLong(final SystemTableColumn column, final int row, @Nullable final Long value)
    {
      if (!read[column.index]) {
        return;
      }
      if (value == null) {
        group.setNull(column.index, row);
      } else {
        group.setLong(column.index, row, value);
      }
    }
  }

  /**
   * Formats a thread stack in the format of {@link ThreadInfo#toString()},
   * but includes all frames returned by the MX bean, up to {@code maxStackTraceFrameDepth}.
   * {@code ThreadInfo.toString()} intentionally limits its output to eight frames and appends an ellipsis.
   */
  private static String formatThreadInfo(final ThreadInfo threadInfo)
  {
    final StringBuilder builder = new StringBuilder();
    builder.append('"')
           .append(threadInfo.getThreadName())
           .append('"')
           .append(threadInfo.isDaemon() ? " daemon" : "")
           .append(" prio=")
           .append(threadInfo.getPriority())
           .append(" Id=")
           .append(threadInfo.getThreadId())
           .append(' ')
           .append(threadInfo.getThreadState());

    if (threadInfo.getLockName() != null) {
      builder.append(" on ").append(threadInfo.getLockName());
    }
    if (threadInfo.getLockOwnerName() != null) {
      builder.append(" owned by \"")
             .append(threadInfo.getLockOwnerName())
             .append("\" Id=")
             .append(threadInfo.getLockOwnerId());
    }
    if (threadInfo.isSuspended()) {
      builder.append(" (suspended)");
    }
    if (threadInfo.isInNative()) {
      builder.append(" (in native)");
    }
    builder.append('\n');

    final StackTraceElement[] stackTrace = threadInfo.getStackTrace();
    final MonitorInfo[] lockedMonitors = threadInfo.getLockedMonitors();
    for (int i = 0; i < stackTrace.length; i++) {
      builder.append("\tat ").append(stackTrace[i]).append('\n');

      if (i == 0) {
        final LockInfo lockInfo = threadInfo.getLockInfo();
        if (lockInfo != null) {
          switch (threadInfo.getThreadState()) {
            case BLOCKED:
              builder.append("\t-  blocked on ").append(lockInfo).append('\n');
              break;
            case WAITING:
            case TIMED_WAITING:
              builder.append("\t-  waiting on ").append(lockInfo).append('\n');
              break;
            default:
              break;
          }
        }
      }

      for (final MonitorInfo monitorInfo : lockedMonitors) {
        if (monitorInfo.getLockedStackDepth() == i) {
          builder.append("\t-  locked ").append(monitorInfo).append('\n');
        }
      }
    }

    final LockInfo[] lockedSynchronizers = threadInfo.getLockedSynchronizers();
    if (lockedSynchronizers.length > 0) {
      builder.append("\n\tNumber of locked synchronizers = ")
             .append(lockedSynchronizers.length)
             .append('\n');
      for (final LockInfo lockedSynchronizer : lockedSynchronizers) {
        builder.append("\t- ").append(lockedSynchronizer).append('\n');
      }
    }

    return builder.append('\n').toString();
  }

  private static boolean isCpuTimeEnabled(final ThreadMXBean threadMxBean)
  {
    try {
      return threadMxBean.isThreadCpuTimeSupported() && threadMxBean.isThreadCpuTimeEnabled();
    }
    catch (UnsupportedOperationException | SecurityException e) {
      return false;
    }
  }

  /**
   * Reads a thread's time in nanoseconds, or returns null if the time is unavailable.
   * The reader is a {@link ThreadMXBean} method, such as {@link ThreadMXBean#getThreadCpuTime}.
   */
  @Nullable
  private static Long getThreadTime(final LongUnaryOperator threadTimeReader, final long threadId)
  {
    try {
      final long time = threadTimeReader.applyAsLong(threadId);
      return time < 0 ? null : time;
    }
    catch (UnsupportedOperationException | SecurityException e) {
      return null;
    }
  }

  private static Set<Long> findDeadlockedThreadIds(final ThreadMXBean threadMxBean)
  {
    try {
      final long[] threadIds = threadMxBean.findDeadlockedThreads();
      if (threadIds == null) {
        return Collections.emptySet();
      }

      final Set<Long> deadlockedThreadIds = new HashSet<>();
      for (final long threadId : threadIds) {
        deadlockedThreadIds.add(threadId);
      }
      return deadlockedThreadIds;
    }
    catch (UnsupportedOperationException | SecurityException e) {
      return Collections.emptySet();
    }
  }
}
