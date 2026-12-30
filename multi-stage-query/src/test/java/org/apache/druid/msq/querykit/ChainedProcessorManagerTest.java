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

package org.apache.druid.msq.querykit;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Iterables;
import com.google.common.util.concurrent.Futures;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.common.util.concurrent.SettableFuture;
import org.apache.druid.data.input.InputRow;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.frame.Frame;
import org.apache.druid.frame.channel.BlockingQueueFrameChannel;
import org.apache.druid.frame.channel.ReadableFrameChannel;
import org.apache.druid.frame.channel.WritableFrameChannel;
import org.apache.druid.frame.processor.Bouncer;
import org.apache.druid.frame.processor.FrameProcessor;
import org.apache.druid.frame.processor.FrameProcessorExecutorTest;
import org.apache.druid.frame.processor.FrameProcessors;
import org.apache.druid.frame.processor.manager.NilFrameProcessor;
import org.apache.druid.frame.processor.manager.ProcessorAndCallback;
import org.apache.druid.frame.processor.manager.ProcessorManager;
import org.apache.druid.frame.processor.manager.ProcessorManagers;
import org.apache.druid.frame.processor.test.SimpleReturningFrameProcessor;
import org.apache.druid.frame.processor.test.SingleChannelFrameProcessor;
import org.apache.druid.frame.processor.test.SingleRowWritingFrameProcessor;
import org.apache.druid.frame.processor.test.TestFrameProcessorUtils;
import org.apache.druid.frame.read.FrameReader;
import org.apache.druid.frame.segment.FrameCursor;
import org.apache.druid.segment.ColumnSelectorFactory;
import org.apache.druid.segment.ColumnValueSelector;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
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
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.stream.Collectors;
import java.util.stream.LongStream;

/**
 * Unit tests for {@link ChainedProcessorManager}.
 */

@ParameterizedClass
@MethodSource("constructorFeeder")
public class ChainedProcessorManagerTest extends FrameProcessorExecutorTest.BaseFrameProcessorExecutorTestSuite
{
  private Bouncer bouncer;
  private int maxOutstandingProcessors;

  private static final RowSignature ROW_SIGNATURE = RowSignature.builder()
                                                               .addTimeColumn()
                                                               .add("col", ColumnType.LONG)
                                                               .build();

  public ChainedProcessorManagerTest(int numThreads, int bouncerPoolSize, int maxOutstandingProcessors)
  {
    super(numThreads);
    this.bouncer = bouncerPoolSize == Integer.MAX_VALUE ? Bouncer.unlimited() : new Bouncer(bouncerPoolSize);
    this.maxOutstandingProcessors = maxOutstandingProcessors;
  }

  @BeforeEach
  @Override
  public void setUp() throws Exception
  {
    super.setUp();
  }

  @AfterEach
  @Override
  public void tearDown() throws Exception
  {
    super.tearDown();
  }

  public static Collection<Object[]> constructorFeeder()
  {
    final List<Object[]> constructors = new ArrayList<>();

    for (int numThreads : new int[]{1, 3, 12}) {
      for (int bouncerPoolSize : new int[]{1, 3, 12, Integer.MAX_VALUE}) {
        for (int maxOutstandingProcessors : new int[]{1, 3, 12}) {
          constructors.add(new Object[]{numThreads, bouncerPoolSize, maxOutstandingProcessors});
        }
      }
    }

    return constructors;
  }

  /**
   * Simple functional test of the chained processor manager.
   * The {@link ChainedProcessorManager#first} is a {@link SimpleReturningFrameProcessor} which returns the list of
   * values. The {@link ChainedProcessorManager#restFactory} is a function that creates a
   * {@link SingleRowWritingFrameProcessor} for each value.
   */
  @Test
  public void test_simple_chained_processor() throws ExecutionException, InterruptedException
  {
    final ImmutableList<Long> expectedValues = ImmutableList.of(1L, 2L, 3L);
    final BlockingQueueFrameChannel outputChannel = new BlockingQueueFrameChannel(3);
    final SimpleReturningFrameProcessor<List<Long>> firstProcessor = new SimpleReturningFrameProcessor<>(expectedValues);

    final ChainedProcessorManager<List<Long>, Long, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        ProcessorManagers.of(() -> firstProcessor),
        (values) -> createNextProcessors(outputChannel.writable(), values.stream().flatMap(List::stream).collect(Collectors.toList()))
    );

    exec.runAllFully(
        chainedProcessorManager,
        maxOutstandingProcessors,
        bouncer,
        null
    ).get();

    final HashSet<Long> actualValues = new HashSet<>();
    try (ReadableFrameChannel readable = outputChannel.readable()) {
      while (readable.canRead()) {
        actualValues.add(extractColumnValue(readable.readFrame(), 1));
      }
    }
    Assertions.assertEquals(new HashSet<>(expectedValues), actualValues);
  }

  /**
   * Test with multiple processors in {@link ChainedProcessorManager#first}.
   */
  @Test
  public void test_multiple_processor_manager() throws ExecutionException, InterruptedException
  {
    final ImmutableList<Long> valueSet1 = ImmutableList.of(1L, 2L, 3L);
    final ImmutableList<Long> valueSet2 = ImmutableList.of(4L, 5L, 6L);
    final BlockingQueueFrameChannel outputChannel = new BlockingQueueFrameChannel(20);

    final ChainedProcessorManager<List<Long>, Long, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        ProcessorManagers.of(
            ImmutableList.of(
                new SimpleReturningFrameProcessor<>(valueSet1),
                new SimpleReturningFrameProcessor<>(valueSet2)
            )
        ),
        (values) -> createNextProcessors(outputChannel.writable(), values.stream().flatMap(List::stream).collect(Collectors.toList()))
    );

    exec.runAllFully(
        chainedProcessorManager,
        maxOutstandingProcessors,
        bouncer,
        null
    ).get();

    final Set<Long> expectedValues = new HashSet<>();
    expectedValues.addAll(valueSet1);
    expectedValues.addAll(valueSet2);
    final HashSet<Long> actualValues = new HashSet<>();
    try (ReadableFrameChannel readable = outputChannel.readable()) {
      while (readable.canRead()) {
        actualValues.add(extractColumnValue(readable.readFrame(), 1));
      }
    }
    Assertions.assertEquals(expectedValues, actualValues);
  }

  @Test
  public void test_asynchronously_completing_processor_manager() throws Exception
  {
    final ImmutableList<Long> expectedValues = ImmutableList.of(1L, 2L, 3L);
    final BlockingQueueFrameChannel outputChannel = new BlockingQueueFrameChannel(3);

    final ChainedProcessorManager<List<Long>, Long, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        new CompleteAfterProcessorRunsProcessorManager<>(new SimpleReturningFrameProcessor<>(expectedValues)),
        (values) -> createNextProcessors(
            outputChannel.writable(),
            values.stream().flatMap(List::stream).collect(Collectors.toList())
        )
    );

    exec.runAllFully(
        chainedProcessorManager,
        maxOutstandingProcessors,
        bouncer,
        null
    ).get(1, TimeUnit.MINUTES);

    final HashSet<Long> actualValues = new HashSet<>();
    try (ReadableFrameChannel readable = outputChannel.readable()) {
      while (readable.canRead()) {
        actualValues.add(extractColumnValue(readable.readFrame(), 1));
      }
    }
    Assertions.assertEquals(new HashSet<>(expectedValues), actualValues);
  }

  @Test
  public void test_first_processor_manager_closed_after_exhaustion() throws ExecutionException, InterruptedException
  {
    final BlockingQueueFrameChannel outputChannel = new BlockingQueueFrameChannel(3);
    final ProcessorManager<List<Long>, Long> firstManager =
        ProcessorManagers.of(() -> new SimpleReturningFrameProcessor<>(ImmutableList.of(1L, 2L, 3L)));
    final AtomicBoolean firstClosed = new AtomicBoolean(false);

    final ChainedProcessorManager<List<Long>, Long, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        new ProcessorManager<List<Long>, Long>()
        {
          @Override
          public ListenableFuture<Optional<ProcessorAndCallback<List<Long>>>> next()
          {
            return firstManager.next();
          }

          @Override
          public Long result()
          {
            return firstManager.result();
          }

          @Override
          public void close()
          {
            firstClosed.set(true);
            firstManager.close();
          }
        },
        (values) -> createNextProcessors(outputChannel.writable(), values.stream().flatMap(List::stream).collect(Collectors.toList()))
    );

    exec.runAllFully(
        chainedProcessorManager,
        maxOutstandingProcessors,
        bouncer,
        null
    ).get();

    Assertions.assertTrue(firstClosed.get(), "first manager must be closed even after returning all its processors");
  }

  @Test
  public void test_close_cancels_pending_next_from_rest() throws Exception
  {
    final ChainedProcessorManager<List<Long>, Long, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        ProcessorManagers.of(() -> new SimpleReturningFrameProcessor<>(ImmutableList.of(1L, 2L, 3L))),
        values -> {
          throw new AssertionError("restFactory must not be called");
        }
    );

    final Optional<ProcessorAndCallback<Object>> firstProcessor = chainedProcessorManager.next().get();
    Assertions.assertTrue(firstProcessor.isPresent());

    // First manager is exhausted, but its processor has not completed, so this waits for restFuture.
    final ListenableFuture<Optional<ProcessorAndCallback<Object>>> nextFromRest = chainedProcessorManager.next();
    Assertions.assertFalse(nextFromRest.isDone());

    chainedProcessorManager.close();
    Assertions.assertTrue(nextFromRest.isCancelled());

    firstProcessor.get().processor().cleanup();
  }

  @Test
  public void test_close_before_first_exhausted_does_not_create_rest()
  {
    final SettableFuture<Optional<ProcessorAndCallback<Long>>> firstNext = SettableFuture.create();
    final AtomicBoolean restFactoryCalled = new AtomicBoolean(false);
    final ChainedProcessorManager<Long, Long, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        singleFutureProcessorManager(firstNext),
        values -> {
          restFactoryCalled.set(true);
          return ProcessorManagers.none();
        }
    );

    final ListenableFuture<Optional<ProcessorAndCallback<Object>>> next = chainedProcessorManager.next();
    chainedProcessorManager.close();
    firstNext.set(Optional.empty());

    Assertions.assertFalse(restFactoryCalled.get());
    Assertions.assertTrue(next.isCancelled());
  }

  @Test
  public void test_close_before_first_next_resolves_still_delivers_processor() throws Exception
  {
    final SettableFuture<Optional<ProcessorAndCallback<Long>>> firstNext = SettableFuture.create();
    final ChainedProcessorManager<Long, Long, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        singleFutureProcessorManager(firstNext),
        values -> {
          throw new AssertionError("restFactory must not be called");
        }
    );

    final ListenableFuture<Optional<ProcessorAndCallback<Object>>> next = chainedProcessorManager.next();
    chainedProcessorManager.close();

    // The caller owns a processor delivered after close(), so it must still arrive.
    final FrameProcessor<Long> processor = new SimpleReturningFrameProcessor<>(1L);
    firstNext.set(Optional.of(new ProcessorAndCallback<>(processor, null)));
    Assertions.assertSame(processor, next.get().orElseThrow().processor());

    processor.cleanup();
  }

  @Test
  public void test_cancel_pending_next_from_rest_does_not_leak_rest() throws Exception
  {
    final AtomicBoolean firstClosed = new AtomicBoolean(false);
    final AtomicBoolean restClosed = new AtomicBoolean(false);
    final ProcessorManager<List<Long>, Long> firstManager =
        ProcessorManagers.of(() -> new SimpleReturningFrameProcessor<>(ImmutableList.of(1L, 2L, 3L)));

    final ChainedProcessorManager<List<Long>, Object, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        new ProcessorManager<List<Long>, Long>()
        {
          @Override
          public ListenableFuture<Optional<ProcessorAndCallback<List<Long>>>> next()
          {
            return firstManager.next();
          }

          @Override
          public Long result()
          {
            return firstManager.result();
          }

          @Override
          public void close()
          {
            firstClosed.set(true);
            firstManager.close();
          }
        },
        values -> new ProcessorManager<>()
        {
          @Override
          public ListenableFuture<Optional<ProcessorAndCallback<Object>>> next()
          {
            return Futures.immediateFuture(Optional.empty());
          }

          @Override
          public Long result()
          {
            return 0L;
          }

          @Override
          public void close()
          {
            restClosed.set(true);
          }
        }
    );

    final Optional<ProcessorAndCallback<Object>> firstProcessor = chainedProcessorManager.next().get();
    Assertions.assertTrue(firstProcessor.isPresent());

    final ListenableFuture<Optional<ProcessorAndCallback<Object>>> nextFromRest = chainedProcessorManager.next();
    Assertions.assertFalse(nextFromRest.isDone());
    nextFromRest.cancel(true);

    // Completing the first processor creates the rest manager, which close() must still close.
    firstProcessor.get().onComplete(ImmutableList.of(1L, 2L, 3L));
    chainedProcessorManager.close();

    Assertions.assertTrue(firstClosed.get());
    Assertions.assertTrue(restClosed.get());

    firstProcessor.get().processor().cleanup();
  }

  @Test
  public void test_failing_processor_manager()
  {
    final ImmutableSet<Long> expectedValues = ImmutableSet.of();
    final BlockingQueueFrameChannel outputChannel = new BlockingQueueFrameChannel(20);

    final ChainedProcessorManager<List<Long>, Long, Long> chainedProcessorManager = new ChainedProcessorManager<>(
        ProcessorManagers.of(
            ImmutableList.of(
                new SimpleReturningFrameProcessor<>(ImmutableList.of(4L, 5L, 6L)),
                new NilFrameProcessor<>()
            )
        ),
        (values) -> createNextProcessors(
            new NonFailingWritableFrameChannel(outputChannel.writable()),
            values.stream().flatMap(List::stream).collect(Collectors.toList())
        )
    );

    final ListenableFuture<Long> future = exec.runAllFully(
        chainedProcessorManager,
        maxOutstandingProcessors,
        bouncer,
        null
    );

    Assertions.assertThrows(ExecutionException.class, future::get);

    final HashSet<Long> actualValues = new HashSet<>();
    try (ReadableFrameChannel readable = outputChannel.readable()) {
      while (readable.canRead()) {
        actualValues.add(extractColumnValue(readable.readFrame(), 1));
      }
    }
    Assertions.assertEquals(expectedValues, actualValues);
  }

  @Test
  public void test_chaining_processor_manager()
  {
    final Set<Long> values = LongStream.range(1, 10).boxed().collect(Collectors.toSet());
    runChainedExceptionTest(values, values, null);
  }

  @Test
  public void test_chaining_processor_manager_with_exception()
  {
    final Set<Long> values = LongStream.range(1, 10).boxed().collect(Collectors.toSet());

    for (long failingValue = 1; failingValue < 10; failingValue++) {
      final Set<Long> expectedValues = LongStream.range(1, failingValue).boxed().collect(Collectors.toSet());
      runChainedExceptionTest(values, expectedValues, failingValue);
    }
  }

  public void runChainedExceptionTest(Set<Long> values, Set<Long> expectedValues, Long failingValue)
  {
    final BlockingQueueFrameChannel outputChannel = new BlockingQueueFrameChannel(20);

    final ProcessorManager<List<Object>, Long> chainedProcessorManager =
        chainedProcessors(outputChannel.writable(), new ArrayList<>(values), failingValue);

    final ListenableFuture<Long> future = exec.runAllFully(
        chainedProcessorManager,
        maxOutstandingProcessors,
        bouncer,
        null
    );

    try {
      future.get();
    }
    catch (Exception ignored) {
    }

    final HashSet<Long> actualValues = new HashSet<>();
    try (ReadableFrameChannel readable = outputChannel.readable()) {
      while (readable.canRead()) {
        actualValues.add(extractColumnValue(readable.readFrame(), 1));
      }
    }
    Assertions.assertEquals(expectedValues, actualValues);
  }

  @SuppressWarnings("rawtypes")
  private Long extractColumnValue(Frame frame, int columnNo)
  {
    FrameReader frameReader = FrameReader.create(ROW_SIGNATURE);
    FrameCursor frameCursor = FrameProcessors.makeCursor(frame, frameReader);
    ColumnSelectorFactory columnSelectorFactory = frameCursor.getColumnSelectorFactory();
    ColumnValueSelector columnValueSelector = columnSelectorFactory.makeColumnValueSelector(ROW_SIGNATURE.getColumnName(columnNo));
    return columnValueSelector.getLong();
  }

  private ProcessorManager<Long, Long> createNextProcessors(WritableFrameChannel frameChannel, List<Long> values)
  {
    List<SingleRowWritingFrameProcessor> processors = new ArrayList<>();
    for (Long value : values) {
      processors.add(new SingleRowWritingFrameProcessor(frameChannel, makeInputRow(ROW_SIGNATURE.getColumnName(1), value)));
    }
    return ProcessorManagers.of(processors);
  }

  /**
   * Returns a manager whose {@link ProcessorManager#next()} returns the given future, so tests control when it resolves.
   */
  private static <T> ProcessorManager<T, Long> singleFutureProcessorManager(
      final ListenableFuture<Optional<ProcessorAndCallback<T>>> future
  )
  {
    return new ProcessorManager<>()
    {
      @Override
      public ListenableFuture<Optional<ProcessorAndCallback<T>>> next()
      {
        return future;
      }

      @Override
      public Long result()
      {
        return 0L;
      }

      @Override
      public void close()
      {
        // Do nothing: tests resolve the future themselves.
      }
    };
  }

  private static InputRow makeInputRow(Object... kv)
  {
    final Map<String, Object> event = TestHelper.makeMap(true, kv);
    return new MapBasedInputRow(0L, ImmutableList.copyOf(event.keySet()), event);
  }

  /**
   * Processor manager that returns a single processor, and only reports that it has no more processors once that
   * processor has completed.
   */
  private static class CompleteAfterProcessorRunsProcessorManager<T> implements ProcessorManager<T, Long>
  {
    private final FrameProcessor<T> processor;
    private final SettableFuture<Optional<ProcessorAndCallback<T>>> doneFuture = SettableFuture.create();
    private boolean returnedProcessor;

    public CompleteAfterProcessorRunsProcessorManager(final FrameProcessor<T> processor)
    {
      this.processor = processor;
    }

    @Override
    public ListenableFuture<Optional<ProcessorAndCallback<T>>> next()
    {
      if (returnedProcessor) {
        return doneFuture;
      }

      returnedProcessor = true;
      return Futures.immediateFuture(
          Optional.of(new ProcessorAndCallback<>(processor, ignored -> doneFuture.set(Optional.empty())))
      );
    }

    @Override
    public Long result()
    {
      return 0L;
    }

    @Override
    public void close()
    {
      doneFuture.cancel(false);
    }
  }

  public static class PrintFirstAndReturnRestFrameProcessor extends SingleChannelFrameProcessor<List<Long>>
  {
    private final List<Long> valuesList;
    private final Long failureValue;

    public PrintFirstAndReturnRestFrameProcessor(WritableFrameChannel outputChannel, List<Long> valuesList, Long failureValue)
    {
      super(null, new NonFailingWritableFrameChannel(outputChannel));
      this.valuesList = valuesList;
      this.failureValue = failureValue;
    }

    @Override
    public List<Long> doSimpleWork() throws IOException
    {
      Long firstValue = valuesList.get(0);
      if (Objects.equals(firstValue, failureValue)) {
        throw new RuntimeException();
      }
      InputRow inputRow = makeInputRow(ROW_SIGNATURE.getColumnName(1), firstValue);
      Iterables.getOnlyElement(outputChannels()).write(TestFrameProcessorUtils.toFrame(Collections.singletonList(inputRow)));
      if (valuesList.size() == 1) {
        return Collections.emptyList();
      }
      return valuesList.subList(1, valuesList.size());
    }
  }

  @SuppressWarnings({"unchecked", "rawtypes"})
  public static ProcessorManager<List<Object>, Long> chainedProcessors(
      WritableFrameChannel writableFrameChannel,
      List<Long> values,
      Long failureValue
  )
  {
    if (values.isEmpty()) {
      return ProcessorManagers.none();
    }
    ChainedProcessorManager<List<Long>, List<Long>, Long> processorManager = new ChainedProcessorManager<>(
        ProcessorManagers.of(() -> new PrintFirstAndReturnRestFrameProcessor(writableFrameChannel, values, failureValue)),
        returnedValues -> {
          List<Long> lists = ((List<List<Long>>) returnedValues).stream().flatMap(List::stream).collect(Collectors.toList());
          return (ProcessorManager) chainedProcessors(
              writableFrameChannel,
              lists,
              failureValue
          );
        }
    );
    return (ProcessorManager) processorManager;
  }
}
