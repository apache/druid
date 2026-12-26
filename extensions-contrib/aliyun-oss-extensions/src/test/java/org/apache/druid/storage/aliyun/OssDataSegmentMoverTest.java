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

package org.apache.druid.storage.aliyun;

import com.aliyun.oss.OSSClient;
import com.aliyun.oss.OSSException;
import com.aliyun.oss.common.auth.DefaultCredentialProvider;
import com.aliyun.oss.model.CopyObjectRequest;
import com.aliyun.oss.model.CopyObjectResult;
import com.aliyun.oss.model.ListObjectsRequest;
import com.aliyun.oss.model.OSSObjectSummary;
import com.aliyun.oss.model.ObjectListing;
import com.aliyun.oss.model.PutObjectResult;
import com.aliyun.oss.model.StorageClass;
import com.aliyun.oss.model.VoidResult;
import com.google.common.base.Suppliers;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.MapUtils;
import org.apache.druid.segment.loading.SegmentLoadingException;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.timeline.SegmentId;
import org.apache.druid.timeline.partition.NoneShardSpec;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.util.HashMap;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertThrows;

public class OssDataSegmentMoverTest
{
  private static final DataSegment SOURCE_SEGMENT = DataSegment.builder(SegmentId.of("test", Intervals.of("2013-01-01/2013-01-02"), "1", 0))
                                                               .loadSpec(ImmutableMap.of(
                                                                       "key",
                                                                       "baseKey/test/2013-01-01T00:00:00.000Z_2013-01-02T00:00:00.000Z/1/0/index.zip",
                                                                       "bucket",
                                                                       "main"
                                                                   ))
                                                               .dimensions(ImmutableList.of("dim1", "dim1"))
                                                               .metrics(ImmutableList.of("metric1", "metric2"))
                                                               .shardSpec(NoneShardSpec.instance())
                                                               .binaryVersion(0)
                                                               .size(1)
                                                               .build();

  @Test
  public void testMove() throws Exception
  {
    MockClient mockClient = new MockClient();
    OssDataSegmentMover mover = new OssDataSegmentMover(Suppliers.ofInstance(mockClient), new OssStorageConfig());

    mockClient.putObject(
        "main",
        "baseKey/test/2013-01-01T00:00:00.000Z_2013-01-02T00:00:00.000Z/1/0/index.zip"
    );

    DataSegment movedSegment = mover.move(
        SOURCE_SEGMENT,
        ImmutableMap.of("baseKey", "targetBaseKey", "bucket", "archive")
    );

    Map<String, Object> targetLoadSpec = movedSegment.getLoadSpec();
    Assertions.assertEquals(
        "targetBaseKey/test/2013-01-01T00:00:00.000Z_2013-01-02T00:00:00.000Z/1/0/index.zip",
        MapUtils.getString(targetLoadSpec, "key")
    );
    Assertions.assertEquals("archive", MapUtils.getString(targetLoadSpec, "bucket"));
    Assertions.assertTrue(mockClient.didMove());
  }

  @Test
  public void testMoveNoop() throws Exception
  {
    MockClient mockOssClient = new MockClient();
    OssDataSegmentMover mover = new OssDataSegmentMover(Suppliers.ofInstance(mockOssClient), new OssStorageConfig());

    mockOssClient.putObject(
        "archive",
        "targetBaseKey/test/2013-01-01T00:00:00.000Z_2013-01-02T00:00:00.000Z/1/0/index.zip"
    );

    DataSegment movedSegment = mover.move(
        SOURCE_SEGMENT,
        ImmutableMap.of("baseKey", "targetBaseKey", "bucket", "archive")
    );

    Map<String, Object> targetLoadSpec = movedSegment.getLoadSpec();

    Assertions.assertEquals(
        "targetBaseKey/test/2013-01-01T00:00:00.000Z_2013-01-02T00:00:00.000Z/1/0/index.zip",
        MapUtils.getString(targetLoadSpec, "key")
    );
    Assertions.assertEquals("archive", MapUtils.getString(targetLoadSpec, "bucket"));
    Assertions.assertFalse(mockOssClient.didMove());
  }

  @Test
  public void testMoveException()
  {
    assertThrows(SegmentLoadingException.class, () -> {
      MockClient mockClient = new MockClient();
      OssDataSegmentMover mover = new OssDataSegmentMover(Suppliers.ofInstance(mockClient), new OssStorageConfig());

      mover.move(
          SOURCE_SEGMENT,
          ImmutableMap.of("baseKey", "targetBaseKey", "bucket", "archive")
      );
    });
  }

  @Test
  public void testIgnoresGoneButAlreadyMoved() throws Exception
  {
    MockClient mockOssClient = new MockClient();
    OssDataSegmentMover mover = new OssDataSegmentMover(Suppliers.ofInstance(mockOssClient), new OssStorageConfig());
    mover.move(DataSegment.builder(SegmentId.of("test", Intervals.of("2013-01-01/2013-01-02"), "1", 0))
                          .loadSpec(ImmutableMap.of(
                                  "key",
                                  "baseKey/test/2013-01-01T00:00:00.000Z_2013-01-02T00:00:00.000Z/1/0/index.zip",
                                  "bucket",
                                  "DOES NOT EXIST"
                              ))
                          .dimensions(ImmutableList.of("dim1", "dim1"))
                          .metrics(ImmutableList.of("metric1", "metric2"))
                          .shardSpec(NoneShardSpec.instance())
                          .binaryVersion(0)
                          .size(1)
                          .build(), ImmutableMap.of("bucket", "DOES NOT EXIST", "baseKey", "baseKey"));
  }

  @Test
  public void testFailsToMoveMissing()
  {
    assertThrows(SegmentLoadingException.class, () -> {
      MockClient client = new MockClient();
      OssDataSegmentMover mover = new OssDataSegmentMover(Suppliers.ofInstance(client), new OssStorageConfig());
      mover.move(DataSegment.builder(SegmentId.of("test", Intervals.of("2013-01-01/2013-01-02"), "1", 0))
                            .loadSpec(ImmutableMap.of(
                                    "key",
                                    "baseKey/test/2013-01-01T00:00:00.000Z_2013-01-02T00:00:00.000Z/1/0/index.zip",
                                    "bucket",
                                    "DOES NOT EXIST"
                                ))
                            .dimensions(ImmutableList.of("dim1", "dim1"))
                            .metrics(ImmutableList.of("metric1", "metric2"))
                            .shardSpec(NoneShardSpec.instance())
                            .binaryVersion(0)
                            .size(1)
                            .build(), ImmutableMap.of("bucket", "DOES NOT EXIST", "baseKey", "baseKey2"));
    });
  }

  private static class MockClient extends OSSClient
  {
    Map<String, Set<String>> storage = new HashMap<>();
    boolean copied = false;
    boolean deletedOld = false;

    private MockClient()
    {
      super("endpoint", new DefaultCredentialProvider("accessKeyId", "keySecret"), null);
    }

    public boolean didMove()
    {
      return copied && deletedOld;
    }

    @Override
    public boolean doesObjectExist(String bucketName, String objectKey)
    {
      Set<String> objects = storage.get(bucketName);
      return (objects != null && objects.contains(objectKey));
    }

    @Override
    public ObjectListing listObjects(ListObjectsRequest listObjectsV2Request)
    {
      final String bucketName = listObjectsV2Request.getBucketName();
      final String objectKey = listObjectsV2Request.getPrefix();
      if (doesObjectExist(bucketName, objectKey)) {
        final OSSObjectSummary objectSummary = new OSSObjectSummary();
        objectSummary.setBucketName(bucketName);
        objectSummary.setKey(objectKey);
        objectSummary.setStorageClass(StorageClass.Standard.name());

        final ObjectListing result = new ObjectListing();
        result.setBucketName(bucketName);
        result.setPrefix(objectKey);
        //result.setKeyCount(1);
        result.getObjectSummaries().add(objectSummary);
        result.setTruncated(true);
        return result;
      } else {
        return new ObjectListing();
      }
    }

    @Override
    public CopyObjectResult copyObject(CopyObjectRequest copyObjectRequest)
    {
      final String sourceBucketName = copyObjectRequest.getSourceBucketName();
      final String sourceObjectKey = copyObjectRequest.getSourceKey();
      final String destinationBucketName = copyObjectRequest.getDestinationBucketName();
      final String destinationObjectKey = copyObjectRequest.getDestinationKey();
      copied = true;
      if (doesObjectExist(sourceBucketName, sourceObjectKey)) {
        storage.computeIfAbsent(destinationBucketName, k -> new HashSet<>())
               .add(destinationObjectKey);
        return new CopyObjectResult();
      } else {
        final OSSException exception = new OSSException(
            "OssDataSegmentMoverTest",
            "NoSuchKey",
            null,
            null,
            null,
            null,
            null
        );
        throw exception;
      }
    }

    @Override
    public VoidResult deleteObject(String bucket, String objectKey)
    {
      deletedOld = true;
      storage.get(bucket).remove(objectKey);
      return new VoidResult();
    }

    public PutObjectResult putObject(String bucketName, String key)
    {
      return putObject(bucketName, key, (File) null);
    }

    @Override
    public PutObjectResult putObject(String bucketName, String key, File file)
    {
      storage.computeIfAbsent(bucketName, bName -> new HashSet<>()).add(key);
      return new PutObjectResult();
    }
  }
}
