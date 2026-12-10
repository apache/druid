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

package org.apache.druid.segment;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.common.primitives.Ints;
import org.apache.commons.io.FileUtils;
import org.apache.druid.data.input.MapBasedInputRow;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.testing.TemporaryFolderExtension;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NumberedShardSpec;
import org.joda.time.Interval;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import java.io.File;
import java.io.IOException;
import java.util.List;

/**
 */
public class SegmentUtilsTest
{
  @RegisterExtension
  public final TemporaryFolderExtension temporaryFolder = TemporaryFolderExtension.testCaseScoped();

  @Test
  public void testVersionBin() throws Exception
  {
    FileUtils.writeByteArrayToFile(temporaryFolder.newFile("version.bin"), Ints.toByteArray(9));
    Assertions.assertEquals(9, SegmentUtils.getVersionFromDir(temporaryFolder.getRoot()));
  }

  @Test
  public void testIndexDrd() throws Exception
  {
    FileUtils.writeByteArrayToFile(temporaryFolder.newFile("index.drd"), new byte[]{(byte) 0x8});
    Assertions.assertEquals(8, SegmentUtils.getVersionFromDir(temporaryFolder.getRoot()));
  }

  @Test
  public void testException() throws Exception
  {
    Assertions.assertThrows(IOException.class, () -> SegmentUtils.getVersionFromDir(temporaryFolder.getRoot()));
  }

  @Test
  public void testSupportsExternalCompression()
  {
    Assertions.assertTrue(SegmentUtils.supportsExternalCompression(IndexIO.V8_VERSION));
    Assertions.assertTrue(SegmentUtils.supportsExternalCompression(IndexIO.V9_VERSION));
    Assertions.assertFalse(SegmentUtils.supportsExternalCompression(IndexIO.V10_VERSION));
  }

  @Test
  public void testSupportsExternalCompressionFromDir() throws Exception
  {
    final File v9Dir = temporaryFolder.newFolder();
    FileUtils.writeByteArrayToFile(new File(v9Dir, "version.bin"), Ints.toByteArray(IndexIO.V9_VERSION));
    Assertions.assertTrue(SegmentUtils.supportsExternalCompression(SegmentUtils.getVersionFromDir(v9Dir)));

    // a real V10 segment rather than a hand-made file, so this follows whatever layout IndexMergerV10 writes
    final File v10Dir = IndexBuilder.create()
                                    .useV10()
                                    .tmpDir(temporaryFolder.newFolder())
                                    .rows(ImmutableList.of(
                                        new MapBasedInputRow(
                                            DateTimes.of("2020-01-01"),
                                            ImmutableList.of("dim"),
                                            ImmutableMap.of("dim", "a")
                                        )
                                    ))
                                    .buildMMappedIndexFile();
    Assertions.assertFalse(SegmentUtils.supportsExternalCompression(SegmentUtils.getVersionFromDir(v10Dir)));
  }

  @Test
  public void testGroupSegmentsByInterval()
  {
    final List<DataSegment> segments = ImmutableList.of(
        newSegment(Intervals.of("2020-01-01/P1D"), 0),
        newSegment(Intervals.of("2020-01-02/P1D"), 0),
        newSegment(Intervals.of("2020-01-01/P1D"), 1),
        newSegment(Intervals.of("2020-01-03/P1D"), 0),
        newSegment(Intervals.of("2020-01-02/P1D"), 1),
        newSegment(Intervals.of("2020-01-02/P1D"), 2)
    );
    Assertions.assertEquals(
        ImmutableMap.of(
            Intervals.of("2020-01-01/P1D"),
            ImmutableList.of(
                newSegment(Intervals.of("2020-01-01/P1D"), 0),
                newSegment(Intervals.of("2020-01-01/P1D"), 1)
            ),
            Intervals.of("2020-01-02/P1D"),
            ImmutableList.of(
                newSegment(Intervals.of("2020-01-02/P1D"), 0),
                newSegment(Intervals.of("2020-01-02/P1D"), 1),
                newSegment(Intervals.of("2020-01-02/P1D"), 2)
            ),
            Intervals.of("2020-01-03/P1D"),
            ImmutableList.of(newSegment(Intervals.of("2020-01-03/P1D"), 0))
        ),
        SegmentUtils.groupSegmentsByInterval(segments)
    );
  }

  private static DataSegment newSegment(Interval interval, int partitionId)
  {
    return DataSegment.builder(SegmentId.of("datasource", interval, "version", partitionId))
                      .dimensions(ImmutableList.of("dim"))
                      .metrics(ImmutableList.of("met"))
                      .shardSpec(new NumberedShardSpec(partitionId, 0))
                      .binaryVersion(9)
                      .size(10L)
                      .build();
  }
}
