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

package org.apache.druid.frame.processor;

import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.FutureCallback;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import com.google.errorprone.annotations.concurrent.GuardedBy;
import it.unimi.dsi.fastutil.ints.IntSet;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.FrameType;
import org.apache.druid.frame.channel.BlockingQueueFrameChannel;
import org.apache.druid.frame.channel.ReadableFrameChannel;
import org.apache.druid.frame.channel.ReadableNilFrameChannel;
import org.apache.druid.frame.channel.WritableFrameChannel;
import org.apache.druid.frame.processor.manager.ProcessorAndCallback;
import org.apache.druid.frame.processor.manager.ProcessorManager;
import org.apache.druid.frame.processor.manager.ProcessorManagers;
import org.apache.druid.frame.processor.test.ChompingFrameProcessor;
import org.apache.druid.frame.processor.test.FailingFrameProcessor;
import org.apache.druid.frame.processor.test.SimpleReturningFrameProcessor;
import org.apache.druid.frame.processor.test.SleepyFrameProcessor;
import org.apache.druid.frame.testutil.FrameSequenceBuilder;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.guava.Sequences;
import org.apache.druid.segment.QueryableIndexCursorFactory;
import org.apache.druid.segment.TestIndex;
import org.hamcrest.CoreMatchers;
import org.hamcrest.MatcherAssert;
import org.hamcrest.Matchers;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

@ParameterizedClass

@MethodSource("constructorFeeder")
public class RunAllFullyWidgetTest extends FrameProcessorExecutorTest.BaseFrameProcessorExecutorTestSuite
{
  private final int lowerBouncerPoolSize;
  private final int higherBouncerPoolSize;
  private final int maxOutstandingProcessors;
  private final boolean delayed;
  private final AtomicLong closed = new AtomicLong();

  private Bouncer bouncer;

  @GuardedBy("this")
  private int concurrentHighWatermark = 0;

  @GuardedBy("this")
  private int concurrentNow = 0;

  public RunAllFullyWidgetTest(
      int numThreads,
      int lowerBouncerPoolSize,
      int higherBouncerPoolSize,
      int maxOutstandingProcessors,
      boolean delayed
  )
  {
    super(numThreads);
    this.lowerBouncerPoolSize = lowerBouncerPoolSize;
    this.higherBouncerPoolSize = higherBouncerPoolSize;
    this.maxOutstandingProcessors = maxOutstandingProcessors;
    this.delayed = delayed;
  }

  public static Collection<Object[]> constructorFeeder()
  {
    final List<Object[]> constructors = new ArrayList<>();

    for (int numThreads : new int[]{1, 3, 12}) {
      for (int lowerBouncerPoolSize : new int[]{1, 3, 12, Integer.MAX_VALUE}) {
        for (int higherBouncerPoolSize : new int[]{-1, 1, 3, 12, Integer.MAX_VALUE}) {
          for (int maxOutstandingProcessors : new int[]{1, 3, 12}) {
            for (boolean delayed : new boolean[]{false, true}) {
              constructors.add(
                  new Object[]{
                      numThreads,
                      lowerBouncerPoolSize,
                      higherBouncerPoolSize,
                      maxOutstandingProcessors,
                      delayed
                  }
              );
            }
          }
        }
      }
    }

    return constructors;
  }

  @BeforeEach
  @Override
  public void setUp() throws Exception
  {
    super.setUp();
    bouncer = new Bouncer(lowerBouncerPoolSize);
    if (higherBouncerPoolSize != -1) {
      bouncer = new Bouncer(higherBouncerPoolSize, bouncer);
    }

    synchronized (this) {
      concurrentNow = 0;
      concurrentHighWatermark = 0;
    }
  }

  @AfterEach
  @Override
  public void tearDown() throws Exception
  {
    super.tearDown(); // Stops exec, waits for termination

    synchronized (this) {
      Assertions.assertEquals(0, concurrentNow);
      MatcherAssert.assertThat(concurrentHighWatermark, Matchers.lessThanOrEqualTo(lowerBouncerPoolSize));
      if (higherBouncerPoolSize != -1) {
        MatcherAssert.assertThat(concurrentHighWatermark, Matchers.lessThanOrEqualTo(higherBouncerPoolSize));
      }
      MatcherAssert.assertThat(concurrentHighWatermark, Matchers.lessThanOrEqualTo(maxOutstandingProcessors));
    }

    Assertions.assertEquals(0, bouncer.getCurrentCount(), "Bouncer current running count");
    Assertions.assertEquals(
        higherBouncerPoolSize == -1 ? lowerBouncerPoolSize : Math.min(lowerBouncerPoolSize, higherBouncerPoolSize),
        bouncer.getMaxCount(),
        "Bouncer max pool size"
    );
    Assertions.assertEquals(1, closed.get(), "Encountered single close (from ensureClose)");
  }

  @Test
  public void test_runAllFully_emptyChannel() throws Exception
  {
    final ListenableFuture<String> future = exec.runAllFully(
        possiblyDelay(ensureClose(ProcessorManagers.none().withAccumulation("xyzzy", (s1, s2) -> s1 + s2))),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    Assertions.assertEquals("xyzzy", future.get());
  }

  @Test
  public void test_runAllFully_fiftyThousandProcessors() throws Exception
  {
    final int numProcessors = 100;

    // Doesn't matter what's in this frame.
    final Frame frame =
        Iterables.getOnlyElement(
            FrameSequenceBuilder.fromCursorFactory(new QueryableIndexCursorFactory(TestIndex.getMMappedTestIndex()))
                                .frameType(FrameType.latestRowBased())
                                .frames()
                                .toList()
        );

    final ProcessorManager<Long, Long> processors = ProcessorManagers.of(
        Iterables.transform(
            IntStream.range(0, numProcessors)::iterator,
            i -> {
              final BlockingQueueFrameChannel channel = BlockingQueueFrameChannel.minimal();

              try {
                channel.writable().write(frame);
                channel.writable().close();
              }
              catch (IOException e) {
                throw new RuntimeException(e);
              }

              return new ConcurrencyTrackingFrameProcessor<>(
                  new ChompingFrameProcessor(Collections.singletonList(channel.readable()))
              );
            }
        )
    ).withAccumulation(0L, Long::sum);

    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(ensureClose(processors)),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    Assertions.assertEquals(numProcessors, (long) future.get());
  }

  @Test
  public void test_runAllFully_failing()
  {
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(
            ensureClose(
                ProcessorManagers.of(
                    Iterables.transform(
                        IntStream.generate(() -> 0)::iterator /* Infinite stream */,
                        i ->
                            new ConcurrencyTrackingFrameProcessor<>(
                                new FailingFrameProcessor(
                                    ReadableNilFrameChannel.INSTANCE,
                                    BlockingQueueFrameChannel.minimal().writable(),
                                    0
                                )
                            )

                    )
                ).withAccumulation(0L, Long::sum)
            )
        ),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
    MatcherAssert.assertThat(e.getCause(), CoreMatchers.instanceOf(RuntimeException.class));
    MatcherAssert.assertThat(e.getCause().getCause(), CoreMatchers.instanceOf(RuntimeException.class));
    MatcherAssert.assertThat(
        e.getCause().getCause(),
        Matchers.hasProperty("message", CoreMatchers.equalTo("failure!"))
    );
  }

  @Test
  public void test_runAllFully_errorOnNext_cleansUpProcessorNotLaunched()
  {
    final CleanupCountingFrameProcessor<Long> notLaunched =
        new CleanupCountingFrameProcessor<>(new SimpleReturningFrameProcessor<>(1L));

    // The second call to next() throws after the first processor has been taken, but before it is launched.
    final ListenableFuture<Long> future = exec.runAllFully(
        ensureClose(new ScriptedProcessorManager<>(List.of(processorFuture(notLaunched)))),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
    MatcherAssert.assertThat(e.getCause(), Matchers.hasProperty("message", CoreMatchers.equalTo("error!")));
    Assertions.assertEquals(1, notLaunched.getCleanupCount());
    Assertions.assertFalse(notLaunched.hasRun());
  }

  @Test
  public void test_runAllFully_failing_cleansUpProcessorArrivingAfterFailure() throws Exception
  {
    final CleanupCountingFrameProcessor<Long> failing = new CleanupCountingFrameProcessor<>(
        new FailingFrameProcessor(ReadableNilFrameChannel.INSTANCE, BlockingQueueFrameChannel.minimal().writable(), 0)
    );
    final CleanupCountingFrameProcessor<Long> arrivesLate =
        new CleanupCountingFrameProcessor<>(new SimpleReturningFrameProcessor<>(1L));
    final SettableFuture<Optional<ProcessorAndCallback<Long>>> pendingNext = SettableFuture.create();

    final ListenableFuture<Long> future = exec.runAllFully(
        ensureClose(new ScriptedProcessorManager<>(List.of(processorFuture(failing), pendingNext))),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    Assertions.assertThrows(ExecutionException.class, future::get);
    Assertions.assertEquals(1, failing.getCleanupCount());
    Assertions.assertEquals(1, closed.get(), "Processor manager closed");

    // Resolve the pending next() only now, after the run has failed and the manager has been closed. Cleanup happens
    // synchronously, since the widget's callback uses a direct executor.
    pendingNext.set(Optional.of(new ProcessorAndCallback<>(arrivesLate, null)));
    Assertions.assertEquals(1, arrivesLate.getCleanupCount());
    Assertions.assertFalse(arrivesLate.hasRun());
  }

  @Test
  public void test_runAllFully_cancel_cleansUpProcessorArrivingAfterCancel()
  {
    final CleanupCountingFrameProcessor<Long> arrivesLate =
        new CleanupCountingFrameProcessor<>(new SimpleReturningFrameProcessor<>(1L));
    final SettableFuture<Optional<ProcessorAndCallback<Long>>> pendingNext = SettableFuture.create();

    final ListenableFuture<Long> future = exec.runAllFully(
        ensureClose(new ScriptedProcessorManager<>(List.of(pendingNext))),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    // Cancel while next() is pending. Cleanup happens synchronously, since the widget's cancellation listener uses
    // a direct executor.
    future.cancel(true);
    Assertions.assertEquals(1, closed.get(), "Processor manager closed");

    pendingNext.set(Optional.of(new ProcessorAndCallback<>(arrivesLate, null)));
    Assertions.assertEquals(1, arrivesLate.getCleanupCount());
    Assertions.assertFalse(arrivesLate.hasRun());
  }

  @Test
  public void test_runAllFully_errorAccumulateFn()
  {
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(
            ensureClose(
                ProcessorManagers.of(
                    Iterables.transform(
                        IntStream.range(0, 100)::iterator,
                        i -> new ChompingFrameProcessor(Collections.emptyList())
                    )
                ).withAccumulation(
                    0L,
                    (x, y) -> {
                      throw new ISE("error!");
                    }
                )
            )
        ),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
    MatcherAssert.assertThat(e.getCause(), CoreMatchers.instanceOf(IllegalStateException.class));
    MatcherAssert.assertThat(e.getCause(), Matchers.hasProperty("message", CoreMatchers.equalTo("error!")));
  }

  @Test
  public void test_runAllFully_errorChannelFirstElement()
  {
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(
            new ThrowOnNextProcessorManager<>(
                ensureClose(
                    ProcessorManagers.of(
                        Iterables.transform(
                            IntStream.generate(() -> 0)::iterator /* Infinite stream */,
                            i -> new ChompingFrameProcessor(Collections.emptyList())
                        )
                    ).withAccumulation(0L, Long::sum)
                ),
                0
            )
        ),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
    MatcherAssert.assertThat(e.getCause(), CoreMatchers.instanceOf(IllegalStateException.class));
    MatcherAssert.assertThat(e.getCause(), Matchers.hasProperty("message", CoreMatchers.equalTo("error!")));
  }

  @Test
  public void test_runAllFully_errorChannelSecondElement()
  {
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(
            new ThrowOnNextProcessorManager<>(
                ensureClose(
                    ProcessorManagers.of(
                        Iterables.transform(
                            IntStream.generate(() -> 0)::iterator /* Infinite stream */,
                            i -> new ChompingFrameProcessor(Collections.emptyList())
                        )
                    ).withAccumulation(0L, Long::sum)
                ),
                1
            )
        ),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
    MatcherAssert.assertThat(e.getCause(), CoreMatchers.instanceOf(IllegalStateException.class));
    MatcherAssert.assertThat(e.getCause(), Matchers.hasProperty("message", CoreMatchers.equalTo("error!")));
  }

  @Test
  public void test_runAllFully_errorChannelHundredthElement()
  {
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(
            new ThrowOnNextProcessorManager<>(
                ensureClose(
                    ProcessorManagers.of(
                        Iterables.transform(
                            IntStream.generate(() -> 0)::iterator /* Infinite stream */,
                            i -> new ChompingFrameProcessor(Collections.emptyList())
                        )
                    ).withAccumulation(0L, Long::sum)
                ),
                100
            )
        ),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
    MatcherAssert.assertThat(e.getCause(), CoreMatchers.instanceOf(IllegalStateException.class));
    MatcherAssert.assertThat(e.getCause(), Matchers.hasProperty("message", CoreMatchers.equalTo("error!")));
  }

  @Test
  public void test_runAllFully_errorChannelClose()
  {
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(
            new ThrowOnCloseProcessorManager<>(
                ensureClose(
                    ProcessorManagers.of(
                        Iterables.transform(
                            IntStream.range(0, 101)::iterator,
                            i -> new ChompingFrameProcessor(Collections.emptyList())
                        )
                    ).withAccumulation(0L, Long::sum)
                )
            )
        ),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
    MatcherAssert.assertThat(e.getCause(), CoreMatchers.instanceOf(IllegalStateException.class));
    MatcherAssert.assertThat(e.getCause(), Matchers.hasProperty("message", CoreMatchers.equalTo("error!")));
  }

  @Test
  public void test_runAllFully_errorChannelSecondElementAndClose()
  {
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(
            new ThrowOnCloseProcessorManager<>(
                new ThrowOnNextProcessorManager<>(
                    ensureClose(
                        ProcessorManagers.of(
                            Iterables.transform(
                                IntStream.range(0, 101)::iterator,
                                i -> new ChompingFrameProcessor(Collections.emptyList())
                            )
                        ).withAccumulation(0L, Long::sum)
                    ),
                    1
                )
            )
        ),
        maxOutstandingProcessors,
        bouncer,
        null
    );

    final ExecutionException e = Assertions.assertThrows(ExecutionException.class, future::get);
    MatcherAssert.assertThat(e.getCause(), CoreMatchers.instanceOf(IllegalStateException.class));
    MatcherAssert.assertThat(e.getCause(), Matchers.hasProperty("message", CoreMatchers.equalTo("error!")));
  }

  @Test
  @org.junit.jupiter.api.Timeout(value = 30_000L, unit = java.util.concurrent.TimeUnit.MILLISECONDS)
  @SuppressWarnings("BusyWait")
  public void test_runAllFully_futureCancel() throws InterruptedException
  {
    final int expectedRunningProcessors =
        Math.min(Math.min(bouncer.getMaxCount(), maxOutstandingProcessors), numThreads);

    final List<SleepyFrameProcessor> processors =
        IntStream.range(0, 10 * expectedRunningProcessors)
                 .mapToObj(i -> new SleepyFrameProcessor())
                 .collect(Collectors.toList());

    final String cancellationId = "xyzzy";
    exec.registerCancellationId(cancellationId);
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(
            ensureClose(
                ProcessorManagers.of(Sequences.simple(processors).map(ConcurrencyTrackingFrameProcessor::new))
                                 .withAccumulation(0L, Long::sum)
            )
        ),
        maxOutstandingProcessors,
        bouncer,
        cancellationId
    );

    for (int i = 0; i < expectedRunningProcessors; i++) {
      processors.get(i).awaitRun();
    }

    Assertions.assertTrue(future.cancel(true));
    Assertions.assertTrue(future.isCancelled());

    // We don't have a good way to wait for future cancellation to truly finish. Resort to a waiting-loop.
    while (exec.cancelableProcessorCount() > 0) {
      Thread.sleep(10);
    }

    Assertions.assertEquals(0, exec.cancelableProcessorCount());
  }

  @Test
  public void test_runAllFully_cancelWhileWaitingForFirstProcessor()
  {
    final String cancellationId = "xyzzy";
    exec.registerCancellationId(cancellationId);

    // This manager never returns a processor, so all runnables park with no processors outstanding.
    final ListenableFuture<Long> future = exec.runAllFully(
        possiblyDelay(ensureClose(new NeverResolvingProcessorManager())),
        maxOutstandingProcessors,
        bouncer,
        cancellationId
    );

    exec.cancel(cancellationId);

    Assertions.assertTrue(future.isCancelled());

    // The processor manager must be closed even though no processor was ever outstanding. (tearDown checks this
    // too, and additionally checks that it happens exactly once.)
    Assertions.assertEquals(1, closed.get(), "Processor manager closed");
  }

  /**
   * Wrap in {@link DelayedProcessorManager} if {@link #delayed} is set.
   */
  private <T, R> ProcessorManager<T, R> possiblyDelay(final ProcessorManager<T, R> processorManager)
  {
    return delayed ? new DelayedProcessorManager<>(processorManager) : processorManager;
  }

  /**
   * Ensure that the provided processor manager is closed once, and only once. Must be called once per test case.
   */
  private <T, R> ProcessorManager<T, R> ensureClose(final ProcessorManager<T, R> processorManager)
  {
    return new EnsureCloseProcessorManager<>(processorManager);
  }

  /**
   * FrameProcessor wrapper that updates {@link #concurrentNow}, {@link #concurrentHighWatermark} to enable
   * verification of concurrency controls.
   */
  private class ConcurrencyTrackingFrameProcessor<T> implements FrameProcessor<T>
  {
    // Acquire a pool item to ensure that Bouncer and maxOutstandingProcessors work properly.
    private final AtomicBoolean didRun = new AtomicBoolean(false);
    private final AtomicBoolean didCleanup = new AtomicBoolean(false);
    private final FrameProcessor<T> delegate;

    public ConcurrencyTrackingFrameProcessor(FrameProcessor<T> delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public List<ReadableFrameChannel> inputChannels()
    {
      return delegate.inputChannels();
    }

    @Override
    public List<WritableFrameChannel> outputChannels()
    {
      return delegate.outputChannels();
    }

    @Override
    public ReturnOrAwait<T> runIncrementally(IntSet readableInputs) throws InterruptedException, IOException
    {
      if (didRun.compareAndSet(false, true)) {
        synchronized (RunAllFullyWidgetTest.this) {
          concurrentNow++;

          if (concurrentHighWatermark < concurrentNow) {
            concurrentHighWatermark = concurrentNow;
          }
        }
      }

      return delegate.runIncrementally(readableInputs);
    }

    @Override
    public void cleanup() throws IOException
    {
      try {
        delegate.cleanup();
      }
      finally {
        synchronized (RunAllFullyWidgetTest.this) {
          if (didRun.get()) {
            if (didCleanup.compareAndSet(false, true)) {
              concurrentNow--;
            }
          }
        }
      }
    }
  }

  private class EnsureCloseProcessorManager<T, R> implements ProcessorManager<T, R>
  {
    private final ProcessorManager<T, R> delegate;

    public EnsureCloseProcessorManager(ProcessorManager<T, R> delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public ListenableFuture<Optional<ProcessorAndCallback<T>>> next()
    {
      return delegate.next();
    }

    @Override
    public R result()
    {
      return delegate.result();
    }

    @Override
    public void close()
    {
      closed.getAndIncrement();
      delegate.close();
    }
  }

  /**
   * Returns an already-resolved {@link ProcessorManager#next()} future for the given processor.
   */
  private static <T> ListenableFuture<Optional<ProcessorAndCallback<T>>> processorFuture(
      final FrameProcessor<T> processor
  )
  {
    return Futures.immediateFuture(Optional.of(new ProcessorAndCallback<>(processor, null)));
  }

  /**
   * Processor manager that returns a fixed list of futures from {@link #next()}, then throws. Unlike most managers, it
   * does not cancel pending futures on {@link #close()}, so tests control when they resolve.
   */
  private static class ScriptedProcessorManager<T> implements ProcessorManager<T, Long>
  {
    private final List<ListenableFuture<Optional<ProcessorAndCallback<T>>>> futures;
    private int i;

    public ScriptedProcessorManager(final List<ListenableFuture<Optional<ProcessorAndCallback<T>>>> futures)
    {
      this.futures = futures;
    }

    @Override
    public ListenableFuture<Optional<ProcessorAndCallback<T>>> next()
    {
      if (i < futures.size()) {
        return futures.get(i++);
      } else {
        throw new ISE("error!");
      }
    }

    @Override
    public Long result()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public void close()
    {
      // Do nothing: tests resolve pending futures themselves.
    }
  }

  /**
   * Processor wrapper that counts calls to {@link #cleanup()} and records whether it ever ran.
   */
  private static class CleanupCountingFrameProcessor<T> implements FrameProcessor<T>
  {
    private final FrameProcessor<T> delegate;
    private final AtomicInteger cleanupCount = new AtomicInteger();
    private final AtomicBoolean ran = new AtomicBoolean();

    public CleanupCountingFrameProcessor(final FrameProcessor<T> delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public List<ReadableFrameChannel> inputChannels()
    {
      return delegate.inputChannels();
    }

    @Override
    public List<WritableFrameChannel> outputChannels()
    {
      return delegate.outputChannels();
    }

    @Override
    public ReturnOrAwait<T> runIncrementally(final IntSet readableInputs) throws InterruptedException, IOException
    {
      ran.set(true);
      return delegate.runIncrementally(readableInputs);
    }

    @Override
    public void cleanup() throws IOException
    {
      cleanupCount.incrementAndGet();
      delegate.cleanup();
    }

    public int getCleanupCount()
    {
      return cleanupCount.get();
    }

    public boolean hasRun()
    {
      return ran.get();
    }
  }

  /**
   * Processor manager that throws an error on the Nth element.
   */
  private static class ThrowOnNextProcessorManager<T, R> implements ProcessorManager<T, R>
  {
    private final ProcessorManager<T, R> delegate;
    private int i;

    public ThrowOnNextProcessorManager(final ProcessorManager<T, R> delegate, final int i)
    {
      this.delegate = delegate;
      this.i = i;
    }

    @Override
    public ListenableFuture<Optional<ProcessorAndCallback<T>>> next()
    {
      if (i == 0) {
        throw new ISE("error!");
      } else {
        i--;
        return delegate.next();
      }
    }

    @Override
    public R result()
    {
      return delegate.result();
    }

    @Override
    public void close()
    {
      delegate.close();
    }
  }

  /**
   * Processor manager that throws an error on {@link #close()}.
   */
  private static class ThrowOnCloseProcessorManager<T, R> implements ProcessorManager<T, R>
  {
    private final ProcessorManager<T, R> delegate;

    public ThrowOnCloseProcessorManager(ProcessorManager<T, R> delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public ListenableFuture<Optional<ProcessorAndCallback<T>>> next()
    {
      return delegate.next();
    }

    @Override
    public R result()
    {
      return delegate.result();
    }

    @Override
    public void close()
    {
      delegate.close();
      throw new ISE("error!");
    }
  }

  /**
   * Processor manager whose {@link #next()} future never resolves, so callers park with no processors outstanding.
   */
  private static class NeverResolvingProcessorManager implements ProcessorManager<Object, Long>
  {
    private final SettableFuture<Optional<ProcessorAndCallback<Object>>> future = SettableFuture.create();

    @Override
    public ListenableFuture<Optional<ProcessorAndCallback<Object>>> next()
    {
      return future;
    }

    @Override
    public Long result()
    {
      throw new UnsupportedOperationException();
    }

    @Override
    public void close()
    {
      future.cancel(false);
    }
  }

  /**
   * Processor manager that effectively delays future resolution by deferring it through {@link #exec}.
   * Especially useful on single-threaded test cases. This helps us ensure that things work when channels don't have
   * processors immediately ready upon a call to {@link FrameProcessorExecutor#runAllFully}.
   */
  private class DelayedProcessorManager<T, R> implements ProcessorManager<T, R>
  {
    private final ProcessorManager<T, R> delegate;

    public DelayedProcessorManager(ProcessorManager<T, R> delegate)
    {
      this.delegate = delegate;
    }

    @Override
    public ListenableFuture<Optional<ProcessorAndCallback<T>>> next()
    {
      final ListenableFuture<Optional<ProcessorAndCallback<T>>> future = delegate.next();
      final SettableFuture<Optional<ProcessorAndCallback<T>>> retVal = SettableFuture.create();

      Futures.addCallback(
          future,
          new FutureCallback<>()
          {
            @Override
            public void onSuccess(Optional<ProcessorAndCallback<T>> result)
            {
              retVal.set(result);
            }

            @Override
            public void onFailure(Throwable t)
            {
              retVal.setException(t);
            }
          },
          exec.getExecutorService()
      );

      return retVal;
    }

    @Override
    public R result()
    {
      return delegate.result();
    }

    @Override
    public void close()
    {
      delegate.close();
    }
  }
}
