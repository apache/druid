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

package org.apache.druid.server.coordination;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.segment.SegmentLazyLoadFailCallback;
import org.apache.druid.segment.loading.SegmentLoaderConfig;
import org.apache.druid.segment.loading.StorageLocationConfig;
import org.apache.druid.server.SegmentManager;
import org.apache.druid.server.http.SegmentLoadingMode;
import org.apache.druid.server.lookup.cache.LookupLoadingSpec;
import org.apache.druid.server.metrics.DefaultLoadSpecHolder;
import org.apache.druid.server.metrics.TestLoadSpecHolder;
import org.apache.druid.test.utils.TestSegmentCacheManager;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.io.IOException;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

import static org.apache.druid.segment.TestSegmentUtils.makeSegment;

public class SegmentCacheBootstrapperTest
{
  private static final int COUNT = 50;

  private TestDataSegmentAnnouncer segmentAnnouncer;
  private SegmentLoaderConfig segmentLoaderConfig;
  private TestCoordinatorClient coordinatorClient;
  private StubServiceEmitter serviceEmitter;

  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @BeforeEach
  public void setUp() throws IOException
  {
    final File segmentCacheDir = temporaryFolder.newFolder();

    segmentAnnouncer = new TestDataSegmentAnnouncer();
    segmentLoaderConfig = SegmentLoaderConfig.builder()
        .infoDir(segmentCacheDir)
        .numLoadingThreads(5)
        .announceIntervalMillis(50)
        .locations(new StorageLocationConfig(segmentCacheDir, null, null))
        .build();

    coordinatorClient = new TestCoordinatorClient();
    serviceEmitter = new StubServiceEmitter();
    EmittingLogger.registerEmitter(serviceEmitter);
  }


  @Test
  public void testStartStop() throws Exception
  {
    final Set<DataSegment> segments = new HashSet<>();
    for (int i = 0; i < COUNT; ++i) {
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-01")));
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-02")));
      segments.add(makeSegment("test" + i, "2", Intervals.of("P1d/2011-04-02")));
      segments.add(makeSegment("test_two" + i, "1", Intervals.of("P1d/2011-04-01")));
      segments.add(makeSegment("test_two" + i, "1", Intervals.of("P1d/2011-04-02")));
    }

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager(segments);
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager
    );
    final SegmentCacheBootstrapper bootstrapper = new SegmentCacheBootstrapper(
        handler,
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager,
        coordinatorClient,
        serviceEmitter,
        new DefaultLoadSpecHolder()
    );

    Assertions.assertTrue(segmentManager.getDataSourceCounts().isEmpty());
    bootstrapper.start();

    Assertions.assertFalse(segmentManager.getDataSourceCounts().isEmpty());

    for (int i = 0; i < COUNT; ++i) {
      Assertions.assertEquals(3L, segmentManager.getDataSourceCounts().get("test" + i).longValue());
      Assertions.assertEquals(2L, segmentManager.getDataSourceCounts().get("test_two" + i).longValue());
    }

    final ImmutableList<DataSegment> expectedBootstrapSegments = ImmutableList.copyOf(segments);

    assertUnsortedListsAreEqual(expectedBootstrapSegments, segmentAnnouncer.getObservedSegments());
    assertUnsortedListsAreEqual(expectedBootstrapSegments, cacheManager.getObservedBootstrapSegments());

    Assertions.assertEquals(ImmutableList.of(), cacheManager.getObservedSegments());

    bootstrapper.stop();

    Assertions.assertEquals(1, cacheManager.getObservedShutdownBootstrapCount().get());
  }

  @Test
  public void testLoadCachedSegments() throws Exception
  {
    final Set<DataSegment> segments = new HashSet<>();
    for (int i = 0; i < COUNT; ++i) {
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-01")));
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-02")));
      segments.add(makeSegment("test" + i, "2", Intervals.of("P1d/2011-04-02")));
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-03")));
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-04")));
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-05")));
      segments.add(makeSegment("test" + i, "2", Intervals.of("PT1h/2011-04-04T01")));
      segments.add(makeSegment("test" + i, "2", Intervals.of("PT1h/2011-04-04T02")));
      segments.add(makeSegment("test" + i, "2", Intervals.of("PT1h/2011-04-04T03")));
      segments.add(makeSegment("test" + i, "2", Intervals.of("PT1h/2011-04-04T05")));
      segments.add(makeSegment("test" + i, "2", Intervals.of("PT1h/2011-04-04T06")));
      segments.add(makeSegment("test_two" + i, "1", Intervals.of("P1d/2011-04-01")));
      segments.add(makeSegment("test_two" + i, "1", Intervals.of("P1d/2011-04-02")));
    }

    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager(segments);
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(segmentLoaderConfig, segmentAnnouncer, segmentManager);
    final SegmentCacheBootstrapper bootstrapper = new SegmentCacheBootstrapper(
        handler,
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager,
        coordinatorClient,
        serviceEmitter,
        new DefaultLoadSpecHolder()
    );

    Assertions.assertTrue(segmentManager.getDataSourceCounts().isEmpty());

    bootstrapper.start();

    Assertions.assertFalse(segmentManager.getDataSourceCounts().isEmpty());

    for (int i = 0; i < COUNT; ++i) {
      Assertions.assertEquals(11L, segmentManager.getDataSourceCounts().get("test" + i).longValue());
      Assertions.assertEquals(2L, segmentManager.getDataSourceCounts().get("test_two" + i).longValue());
    }

    final ImmutableList<DataSegment> expectedBootstrapSegments = ImmutableList.copyOf(segments);

    assertUnsortedListsAreEqual(expectedBootstrapSegments, segmentAnnouncer.getObservedSegments());
    assertUnsortedListsAreEqual(expectedBootstrapSegments, cacheManager.getObservedBootstrapSegments());

    Assertions.assertEquals(ImmutableList.of(), cacheManager.getObservedSegments());

    bootstrapper.stop();

    Assertions.assertEquals(1, cacheManager.getObservedShutdownBootstrapCount().get());
  }

  @Test
  public void testLoadBootstrapSegments() throws Exception
  {
    final Set<DataSegment> segments = new HashSet<>();
    for (int i = 0; i < COUNT; ++i) {
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-01")));
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-02")));
      segments.add(makeSegment("test_two" + i, "1", Intervals.of("P1d/2011-04-01")));
      segments.add(makeSegment("test_two" + i, "1", Intervals.of("P1d/2011-04-02")));
    }

    final TestCoordinatorClient coordinatorClient = new TestCoordinatorClient(segments);
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager
    );
    final SegmentCacheBootstrapper bootstrapper = new SegmentCacheBootstrapper(
        handler,
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager,
        coordinatorClient,
        serviceEmitter,
        new DefaultLoadSpecHolder()
    );

    Assertions.assertTrue(segmentManager.getDataSourceCounts().isEmpty());

    bootstrapper.start();

    Assertions.assertFalse(segmentManager.getDataSourceCounts().isEmpty());

    for (int i = 0; i < COUNT; ++i) {
      Assertions.assertEquals(2L, segmentManager.getDataSourceCounts().get("test" + i).longValue());
      Assertions.assertEquals(2L, segmentManager.getDataSourceCounts().get("test_two" + i).longValue());
    }

    final ImmutableList<DataSegment> expectedBootstrapSegments = ImmutableList.copyOf(segments);

    assertUnsortedListsAreEqual(expectedBootstrapSegments, segmentAnnouncer.getObservedSegments());
    assertUnsortedListsAreEqual(expectedBootstrapSegments, cacheManager.getObservedBootstrapSegments());

    serviceEmitter.verifyValue("segment/bootstrap/count", expectedBootstrapSegments.size());
    serviceEmitter.verifyEmitted("segment/bootstrap/time", 1);

    bootstrapper.stop();
  }

  @Test
  public void testLoadNoBootstrapSegments() throws Exception
  {
    final Set<DataSegment> segments = new HashSet<>();
    for (int i = 0; i < COUNT; ++i) {
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-01")));
      segments.add(makeSegment("test" + i, "1", Intervals.of("P1d/2011-04-02")));
      segments.add(makeSegment("test_two" + i, "1", Intervals.of("P1d/2011-04-01")));
      segments.add(makeSegment("test_two" + i, "1", Intervals.of("P1d/2011-04-02")));
    }

    final TestCoordinatorClient coordinatorClient = new TestCoordinatorClient(segments);
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager
    );
    final SegmentCacheBootstrapper bootstrapper = new SegmentCacheBootstrapper(
        handler,
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager,
        coordinatorClient,
        serviceEmitter,
        new TestLoadSpecHolder(LookupLoadingSpec.ALL, BroadcastDatasourceLoadingSpec.NONE)
    );

    Assertions.assertTrue(segmentManager.getDataSourceCounts().isEmpty());

    bootstrapper.start();

    Assertions.assertTrue(segmentManager.getDataSourceCounts().isEmpty());

    final ImmutableList<DataSegment> expectedBootstrapSegments = ImmutableList.of();

    Assertions.assertEquals(expectedBootstrapSegments, segmentAnnouncer.getObservedSegments());

    Assertions.assertEquals(expectedBootstrapSegments, cacheManager.getObservedBootstrapSegments());

    bootstrapper.stop();
  }

  @Test
  public void testLoadOnlyRequiredBootstrapSegments() throws Exception
  {
    final Set<DataSegment> segments = new HashSet<>();
    final DataSegment ds1Segment1 = makeSegment("test1", "1", Intervals.of("P1D/2011-04-01"));
    final DataSegment ds1Segment2 = makeSegment("test1", "1", Intervals.of("P1D/2012-04-01"));
    final DataSegment ds2Segment1 = makeSegment("test2", "1", Intervals.of("P1d/2011-04-01"));
    final DataSegment ds2Segment2 = makeSegment("test2", "1", Intervals.of("P1d/2012-04-01"));
    segments.add(ds1Segment1);
    segments.add(ds1Segment2);
    segments.add(ds2Segment1);
    segments.add(ds2Segment2);

    final TestCoordinatorClient coordinatorClient = new TestCoordinatorClient(segments);
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager
    );
    final SegmentCacheBootstrapper bootstrapper = new SegmentCacheBootstrapper(
        handler,
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager,
        coordinatorClient,
        serviceEmitter,
        new TestLoadSpecHolder(LookupLoadingSpec.NONE, BroadcastDatasourceLoadingSpec.loadOnly(Set.of("test1")))
    );

    Assertions.assertTrue(segmentManager.getDataSourceCounts().isEmpty());

    bootstrapper.start();

    Assertions.assertFalse(segmentManager.getDataSourceCounts().isEmpty());
    Assertions.assertEquals(ImmutableSet.of("test1"), segmentManager.getDataSourceNames());

    final ImmutableList<DataSegment> expectedBootstrapSegments = ImmutableList.of(ds1Segment2, ds1Segment1);

    assertUnsortedListsAreEqual(expectedBootstrapSegments, segmentAnnouncer.getObservedSegments());
    assertUnsortedListsAreEqual(expectedBootstrapSegments, cacheManager.getObservedBootstrapSegments());

    serviceEmitter.verifyValue("segment/bootstrap/count", expectedBootstrapSegments.size());
    serviceEmitter.verifyEmitted("segment/bootstrap/time", 1);

    bootstrapper.stop();
  }

  @Test
  public void testLazyLoadFailCallbackRemovesTheSegmentItIsFor() throws Exception
  {
    final DataSegment bootstrapped = makeSegment("test", "1", Intervals.of("P1d/2011-04-01"));
    final DataSegment loadedLater = makeSegment("test", "2", Intervals.of("P1d/2011-04-01"));
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager(Set.of(bootstrapped));
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager
    );
    final SegmentCacheBootstrapper bootstrapper = new SegmentCacheBootstrapper(
        handler,
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager,
        coordinatorClient,
        serviceEmitter,
        new DefaultLoadSpecHolder()
    );
    bootstrapper.start();
    handler.addSegment(loadedLater, DataSegmentChangeCallback.NOOP, SegmentLoadingMode.NORMAL);
    assertUnsortedListsAreEqual(List.of(bootstrapped, loadedLater), segmentAnnouncer.getObservedSegments());

    final SegmentLazyLoadFailCallback callback = cacheManager.getObservedLazyLoadFailCallback(bootstrapped.getId());

    // made into a callback for another segment, it removes that segment and leaves its own one alone
    callback.forSegment(loadedLater).execute();
    Assertions.assertEquals(List.of(bootstrapped), segmentAnnouncer.getObservedSegments());
    Assertions.assertEquals(Set.of(loadedLater.getId()), cacheManager.getObservedSegmentsRemovedFromCache());

    callback.execute();
    Assertions.assertEquals(List.of(), segmentAnnouncer.getObservedSegments());
    Assertions.assertEquals(
        Set.of(bootstrapped.getId(), loadedLater.getId()),
        cacheManager.getObservedSegmentsRemovedFromCache()
    );

    bootstrapper.stop();
  }

  @Test
  public void testLoadBootstrapSegmentsWhenExceptionThrown() throws Exception
  {
    final TestSegmentCacheManager cacheManager = new TestSegmentCacheManager();
    final SegmentManager segmentManager = new SegmentManager(cacheManager);
    final SegmentLoadDropHandler handler = new SegmentLoadDropHandler(
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager
    );
    final SegmentCacheBootstrapper bootstrapper = new SegmentCacheBootstrapper(
        handler,
        segmentLoaderConfig,
        segmentAnnouncer,
        segmentManager,
        coordinatorClient,
        serviceEmitter,
        new DefaultLoadSpecHolder()
    );

    Assertions.assertTrue(segmentManager.getDataSourceCounts().isEmpty());

    bootstrapper.start();

    Assertions.assertTrue(segmentManager.getDataSourceCounts().isEmpty());

    Assertions.assertEquals(ImmutableList.of(), segmentAnnouncer.getObservedSegments());
    Assertions.assertEquals(ImmutableList.of(), cacheManager.getObservedBootstrapSegments());
    serviceEmitter.verifyValue("segment/bootstrap/count", 0);
    serviceEmitter.verifyEmitted("segment/bootstrap/time", 1);

    bootstrapper.stop();
  }

  /**
   * Given two lists, assert they are equivalent and contain the same set of entries irrespecive of entry ordering
   * @param expected The expected result list
   * @param actual The actual result list
   * @param <T> Object type stored in the list parameters
   */
  private static <T> void assertUnsortedListsAreEqual(List<T> expected, List<T> actual)
  {
    Assertions.assertEquals(expected.size(), actual.size());
    Assertions.assertEquals(Set.copyOf(expected), Set.copyOf(actual));
  }

}
