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

import org.apache.druid.discovery.NodeRole;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.BadQueryContextException;
import org.apache.druid.query.QueryContext;
import org.apache.druid.query.context.QueryContextParameters;
import org.apache.druid.query.filter.EqualityFilter;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.InDimFilter;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.filter.SelectorFilter;
import org.apache.druid.server.DruidNode;
import org.apache.druid.server.system.table.SystemTableColumnSelection;
import org.apache.druid.server.system.table.SystemTableRowGroup;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import javax.annotation.Nullable;
import java.lang.Thread.State;
import java.lang.management.ManagementFactory;
import java.lang.management.ThreadInfo;
import java.lang.management.ThreadMXBean;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.ReentrantLock;

public class ThreadsTableDataProviderTest
{
  private static final List<Filter> SELF_SERVER_FILTER = List.of(new SelectorFilter("server", "localhost:8080"));
  private static final SystemTableColumnSelection ALL_COLUMNS =
      SystemTableColumnSelection.all(ThreadsTableDescriptor.ROW_SIGNATURE);
  /**
   * Much fewer rows than the service has threads, so that each read fills and refills several row groups.
   */
  private static final int ROW_GROUP_SIZE = 3;

  /**
   * A native query reaches only the contacted service,
   * so the provider returns its own threads without a {@code server} filter.
   * The filter is required only for SQL, before fan-out.
   */
  @Test
  public void testReturnsOwnRowsWithNodeMetadataWithoutServerFilter()
  {
    final List<Object[]> rows = toRows(rows(provider(), List.of(), ALL_COLUMNS));

    Assertions.assertFalse(rows.isEmpty());
    final Object[] row = rows.get(0);
    Assertions.assertEquals("localhost:8080", row[0]);
    Assertions.assertEquals("coordinator", row[1]);
    Assertions.assertEquals("[coordinator, overlord]", row[2]);
    Assertions.assertNotNull(row[3]);
    Assertions.assertInstanceOf(Long.class, row[4]);
    Assertions.assertInstanceOf(String.class, row[5]);
    Assertions.assertInstanceOf(Long.class, row[14]);
    Assertions.assertInstanceOf(String.class, row[15]);
    Assertions.assertTrue(((String) row[15]).contains("\n\tat "));
    Assertions.assertNull(row[16]);
  }

  /**
   * Columns that the query doesn't read are left null.
   * The provider skips the thread dump's costly parts:
   * stack frames and locks, deadlock detection, per-thread CPU times,
   * and formatting the node roles and collection time.
   */
  @Test
  public void testSkipsColumnsTheQueryDoesNotRead()
  {
    final List<Object[]> rows = toRows(rows(provider(), SELF_SERVER_FILTER, columns("thread_id", "thread_name")));

    Assertions.assertFalse(rows.isEmpty());
    for (final Object[] row : rows) {
      Assertions.assertInstanceOf(Long.class, row[4]);
      Assertions.assertInstanceOf(String.class, row[5]);
      Assertions.assertNull(row[0], "server");
      Assertions.assertNull(row[2], "node_roles");
      Assertions.assertNull(row[3], "collected_at");
      Assertions.assertNull(row[9], "cpu_time_ns");
      Assertions.assertNull(row[10], "user_cpu_time_ns");
      Assertions.assertNull(row[14], "is_deadlocked");
      Assertions.assertNull(row[15], "stack");
    }
  }

  /**
   * The provider returns no rows when the {@code server} or {@code service_name} filters rule this service out.
   * Which filters it can read is covered by {@code SystemTableStringFiltersTest}.
   */
  @Test
  public void testAppliesServerAndServiceNameFilters()
  {
    final ThreadsTableDataProvider provider = provider();
    final Filter wrongServer = new SelectorFilter("server", "other:8080");
    final Filter wrongService = new EqualityFilter("service_name", ColumnType.STRING, "broker", null);
    final Filter serverIn = new InDimFilter("server", List.of("other:8080", "localhost:8080"), null);

    Assertions.assertTrue(toRows(rows(provider, List.of(wrongServer), ALL_COLUMNS)).isEmpty());
    Assertions.assertTrue(
        toRows(rows(provider, List.of(SELF_SERVER_FILTER.get(0), wrongService), ALL_COLUMNS)).isEmpty()
    );
    Assertions.assertFalse(toRows(rows(provider, List.of(serverIn), ALL_COLUMNS)).isEmpty());
  }

  /**
   * Each pass over the row groups takes its own thread dump, so the rows can be read again, as when a cursor is reset.
   */
  @Test
  public void testEachPassReadsAllThreads()
  {
    final Iterable<Object[]> rows = rows(provider(), SELF_SERVER_FILTER, columns("thread_id"));

    final long threadId = Thread.currentThread().threadId();
    Assertions.assertNotNull(findThreadRow(toRows(rows), threadId));
    Assertions.assertNotNull(findThreadRow(toRows(rows), threadId));
  }

  @Test
  public void testUsesMaxStackTraceFrameDepthFromQueryContext()
  {
    final ThreadsTableDataProvider provider = provider();
    final List<Object[]> rows = toRows(
        rows(
            provider,
            SELF_SERVER_FILTER,
            ALL_COLUMNS,
            QueryContext.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH, 10)
        )
    );

    final Object[] currentThread = findThreadRow(rows, Thread.currentThread().threadId());
    Assertions.assertNotNull(currentThread);
    // The test runs well over 10 frames deep, so its stack is cut at exactly 10.
    Assertions.assertEquals(10, countStackFrames((String) currentThread[15]), (String) currentThread[15]);
    Assertions.assertTrue(rows.stream().allMatch(row -> countStackFrames((String) row[15]) <= 10));
  }

  /**
   * An invalid depth fails the query even on a service that the filters exclude.
   */
  @Test
  public void testRejectsInvalidMaxStackTraceFrameDepth()
  {
    // The typed builders reject an out-of-range value, so the invalid context is built with the parameter name.
    final QueryContext invalidDepth =
        QueryContext.of(Map.of(QueryContextParameters.MAX_STACK_TRACE_FRAME_DEPTH.getName(), 1001));
    final ThreadsTableDataProvider provider = provider();
    final BadQueryContextException e = Assertions.assertThrows(
        BadQueryContextException.class,
        () -> provider.getRowGroups(
            List.of(new SelectorFilter("server", "other:8080")),
            ALL_COLUMNS,
            ROW_GROUP_SIZE,
            invalidDepth
        )
    );
    Assertions.assertTrue(e.getMessage().contains("maxStackTraceFrameDepth"), e.getMessage());
  }

  @Test
  public void testCollectsCurrentThreadWithoutThreadInfoTruncation()
  {
    final Object[] currentThread = findThreadRow(
        toRows(rows(provider(), SELF_SERVER_FILTER, ALL_COLUMNS)),
        Thread.currentThread().threadId()
    );
    Assertions.assertNotNull(currentThread);
    Assertions.assertEquals(Thread.currentThread().getName(), currentThread[5]);
    Assertions.assertEquals(State.RUNNABLE.name(), currentThread[6]);
    final String stack = (String) currentThread[15];
    Assertions.assertTrue(stack.contains("\n\tat "));
    Assertions.assertTrue(countStackFrames(stack) > 8);
    Assertions.assertFalse(stack.contains("\t...\n"));
  }

  @Test
  public void testFormatsWaitingLockOnStackFrame() throws Exception
  {
    final Object monitor = new Object();
    final CountDownLatch enteredMonitor = new CountDownLatch(1);
    final Thread waitingThread = new Thread(
        () -> {
          synchronized (monitor) {
            enteredMonitor.countDown();
            try {
              monitor.wait();
            }
            catch (InterruptedException e) {
              Thread.currentThread().interrupt();
            }
          }
        },
        "threads-table-waiting-thread"
    );
    waitingThread.start();

    try {
      Assertions.assertTrue(enteredMonitor.await(5, TimeUnit.SECONDS));
      final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
      while (waitingThread.getState() != State.WAITING && System.nanoTime() < deadline) {
        Thread.yield();
      }

      final Object[] thread = findThreadRow(
          toRows(rows(provider(), SELF_SERVER_FILTER, ALL_COLUMNS)),
          waitingThread.threadId()
      );
      Assertions.assertNotNull(thread);
      Assertions.assertEquals(State.WAITING.name(), thread[6]);
      final String stack = (String) thread[15];
      // Like ThreadInfo.toString(), the lock is on its own line after the first frame.
      final String[] lines = stack.split("\n");
      Assertions.assertTrue(lines[1].startsWith("\tat "), stack);
      Assertions.assertEquals("\t-  waiting on " + thread[11], lines[2], stack);
    }
    finally {
      waitingThread.interrupt();
      waitingThread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  public void testFormatsLockedMonitorAfterOwningFrame() throws Exception
  {
    final Object monitor = new Object();
    final CountDownLatch enteredMonitor = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final Thread lockingThread = new Thread(
        () -> {
          synchronized (monitor) {
            enteredMonitor.countDown();
            awaitQuietly(release);
          }
        },
        "threads-table-locking-thread"
    );
    lockingThread.start();

    try {
      Assertions.assertTrue(enteredMonitor.await(5, TimeUnit.SECONDS));
      awaitState(lockingThread, State.WAITING);

      final Object[] thread = findThreadRow(
          toRows(rows(provider(), SELF_SERVER_FILTER, ALL_COLUMNS)),
          lockingThread.threadId()
      );
      Assertions.assertNotNull(thread);
      final String stack = (String) thread[15];
      final List<String> lines = stack.lines().toList();
      final int lockedLine = lines.indexOf("\t-  locked " + lockString(monitor));
      // Like ThreadInfo.toString(), the locked monitor follows the frame that entered it.
      Assertions.assertTrue(lockedLine > 1, stack);
      Assertions.assertTrue(lines.get(lockedLine - 1).startsWith("\tat "), stack);
      Assertions.assertTrue(lines.get(lockedLine - 1).contains(ThreadsTableDataProviderTest.class.getName()), stack);
    }
    finally {
      release.countDown();
      lockingThread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  @Test
  public void testFormatsBlockedLockOnStackFrame() throws Exception
  {
    final Object monitor = new Object();
    final Thread blockedThread = new Thread(
        () -> {
          synchronized (monitor) {
            // The test only observes the thread while it is blocked on entry.
            monitor.notifyAll();
          }
        },
        "threads-table-blocked-thread"
    );

    final Object[] thread;
    synchronized (monitor) {
      blockedThread.start();
      awaitState(blockedThread, State.BLOCKED);
      thread = findThreadRow(toRows(rows(provider(), SELF_SERVER_FILTER, ALL_COLUMNS)), blockedThread.threadId());
    }
    blockedThread.join(TimeUnit.SECONDS.toMillis(5));

    Assertions.assertNotNull(thread);
    Assertions.assertEquals(State.BLOCKED.name(), thread[6]);
    final String lock = lockString(monitor);
    Assertions.assertEquals(lock, thread[11]);
    final String stack = (String) thread[15];
    final String[] lines = stack.split("\n");
    Assertions.assertEquals(
        StringUtils.format(
            "\"threads-table-blocked-thread\"%s prio=%d Id=%d BLOCKED on %s owned by \"%s\" Id=%d",
            blockedThread.isDaemon() ? " daemon" : "",
            blockedThread.getPriority(),
            blockedThread.threadId(),
            lock,
            Thread.currentThread().getName(),
            Thread.currentThread().threadId()
        ),
        lines[0],
        stack
    );
    Assertions.assertTrue(lines[1].startsWith("\tat "), stack);
    Assertions.assertEquals("\t-  blocked on " + lock, lines[2], stack);
  }

  @Test
  public void testFormatsLockedSynchronizers() throws Exception
  {
    final ReentrantLock lock = new ReentrantLock();
    final CountDownLatch acquiredLock = new CountDownLatch(1);
    final CountDownLatch release = new CountDownLatch(1);
    final Thread lockingThread = new Thread(
        () -> {
          lock.lock();
          try {
            acquiredLock.countDown();
            awaitQuietly(release);
          }
          finally {
            lock.unlock();
          }
        },
        "threads-table-synchronizer-thread"
    );
    lockingThread.start();

    try {
      Assertions.assertTrue(acquiredLock.await(5, TimeUnit.SECONDS));
      awaitState(lockingThread, State.WAITING);

      final ThreadInfo threadInfo =
          ManagementFactory.getThreadMXBean().getThreadInfo(new long[]{lockingThread.threadId()}, true, true)[0];
      Assertions.assertNotNull(threadInfo);
      Assertions.assertEquals(1, threadInfo.getLockedSynchronizers().length);

      final Object[] thread = findThreadRow(
          toRows(rows(provider(), SELF_SERVER_FILTER, ALL_COLUMNS)),
          lockingThread.threadId()
      );
      Assertions.assertNotNull(thread);
      final String stack = (String) thread[15];
      // Like ThreadInfo.toString(), the synchronizers follow the frames after a blank line,
      // and the stack ends with a blank line.
      Assertions.assertTrue(
          stack.endsWith(
              "\n\n\tNumber of locked synchronizers = 1\n\t- " + threadInfo.getLockedSynchronizers()[0] + "\n\n"
          ),
          stack
      );
    }
    finally {
      release.countDown();
      lockingThread.join(TimeUnit.SECONDS.toMillis(5));
    }
  }

  /**
   * JVM-internal threads such as {@code Signal Dispatcher} have no Java frames.
   * Like {@link ThreadInfo#toString()}, their stack is the header line followed by a blank line.
   */
  @Test
  public void testFormatsThreadWithoutFrames()
  {
    final ThreadMXBean threadMxBean = ManagementFactory.getThreadMXBean();
    final List<Long> threadIdsWithoutFrames = new ArrayList<>();
    for (final ThreadInfo threadInfo : threadMxBean.getThreadInfo(threadMxBean.getAllThreadIds(), true, true)) {
      if (threadInfo != null && threadInfo.getStackTrace().length == 0
          && threadInfo.getLockName() == null && threadInfo.getLockedSynchronizers().length == 0) {
        threadIdsWithoutFrames.add(threadInfo.getThreadId());
      }
    }
    Assumptions.assumeFalse(threadIdsWithoutFrames.isEmpty(), "No thread without frames in this JVM");

    final List<Object[]> rows = toRows(rows(provider(), SELF_SERVER_FILTER, ALL_COLUMNS));
    boolean found = false;
    for (final long threadId : threadIdsWithoutFrames) {
      final Object[] thread = findThreadRow(rows, threadId);
      if (thread == null) {
        continue;
      }
      found = true;
      final String stack = (String) thread[15];
      Assertions.assertEquals(0, countStackFrames(stack), stack);
      Assertions.assertTrue(stack.endsWith("\n\n"), stack);
      final List<String> lines = stack.lines().toList();
      Assertions.assertEquals(List.of(lines.get(0), ""), lines, stack);
      // The header may end with " (suspended)" or " (in native)", as in ThreadInfo.toString().
      Assertions.assertTrue(
          lines.get(0).startsWith(
              StringUtils.format(
                  "\"%s\"%s prio=%d Id=%d %s",
                  thread[5],
                  Long.valueOf(1L).equals(thread[7]) ? " daemon" : "",
                  thread[8],
                  threadId,
                  thread[6]
              )
          ),
          stack
      );
    }
    Assertions.assertTrue(found);
  }

  private static String lockString(final Object lock)
  {
    return lock.getClass().getName() + '@' + Integer.toHexString(System.identityHashCode(lock));
  }

  private static void awaitState(final Thread thread, final State state)
  {
    final long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
    while (thread.getState() != state && System.nanoTime() < deadline) {
      Thread.yield();
    }
    Assertions.assertEquals(state, thread.getState());
  }

  private static void awaitQuietly(final CountDownLatch latch)
  {
    try {
      latch.await();
    }
    catch (InterruptedException e) {
      Thread.currentThread().interrupt();
    }
  }

  private static SystemTableColumnSelection columns(final String... columns)
  {
    return SystemTableColumnSelection.of(ThreadsTableDescriptor.ROW_SIGNATURE, Set.of(columns), Set.of());
  }

  private static ThreadsTableDataProvider provider()
  {
    return new ThreadsTableDataProvider(
        new DruidNode("coordinator", "localhost", false, 8080, null, true, false),
        Set.of(NodeRole.COORDINATOR, NodeRole.OVERLORD)
    );
  }

  private static Iterable<Object[]> rows(
      final ThreadsTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns
  )
  {
    return rows(provider, filters, columns, QueryContext.empty());
  }

  private static Iterable<Object[]> rows(
      final ThreadsTableDataProvider provider,
      final List<Filter> filters,
      final SystemTableColumnSelection columns,
      final QueryContext queryContext
  )
  {
    return SystemTableRowGroup.toRows(provider.getRowGroups(filters, columns, ROW_GROUP_SIZE, queryContext), columns);
  }

  private static List<Object[]> toRows(final Iterable<Object[]> rows)
  {
    final List<Object[]> result = new ArrayList<>();
    rows.forEach(result::add);
    return result;
  }

  @Nullable
  private static Object[] findThreadRow(final List<Object[]> rows, final long threadId)
  {
    return rows.stream().filter(row -> Long.valueOf(threadId).equals(row[4])).findFirst().orElse(null);
  }

  private static long countStackFrames(final String stackTrace)
  {
    return stackTrace.lines().filter(line -> line.startsWith("\tat ")).count();
  }
}
