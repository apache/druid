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

package org.apache.druid.discovery;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.segment.TestHelper;
import org.apache.druid.server.coordination.ServerType;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 */
public class DataNodeServiceTest
{
  private final ObjectMapper mapper = TestHelper.makeJsonMapper();

  @Test
  public void testSerde() throws Exception
  {
    DruidService expected = new DataNodeService(
        "tier",
        100,
        50L,
        ServerType.HISTORICAL,
        1
    );

    DruidService actual = mapper.readValue(
        mapper.writeValueAsString(expected),
        DruidService.class
    );

    Assertions.assertEquals(expected, actual);
  }

  @Test
  public void testSerdeWithDeepStoragePathCacheEntries() throws Exception
  {
    final DataNodeService expected = new DataNodeService("tier", 100, 50L, ServerType.HISTORICAL, 1, true, true);

    final DruidService actual = mapper.readValue(mapper.writeValueAsString(expected), DruidService.class);

    Assertions.assertEquals(expected, actual);
    Assertions.assertTrue(((DataNodeService) actual).isDeepStoragePathCacheEntries());
    Assertions.assertNotEquals(new DataNodeService("tier", 100, 50L, ServerType.HISTORICAL, 1), actual);
  }

  @Test
  public void testDeepStoragePathCacheEntriesIsLeftOutOfJsonWhenFalse() throws Exception
  {
    final DataNodeService service = new DataNodeService("tier", 100, 50L, ServerType.HISTORICAL, 1);

    Assertions.assertFalse(service.isDeepStoragePathCacheEntries());
    Assertions.assertFalse(mapper.writeValueAsString(service).contains("deepStoragePathCacheEntries"));
  }

  @Test
  public void testNodeThatDoesNotAnnounceDeepStoragePathCacheEntriesDoesNotHaveThem() throws Exception
  {
    final DruidService actual = mapper.readValue(
        "{\"type\":\"dataNodeService\",\"tier\":\"tier\",\"maxSize\":100,\"storageSize\":50,"
        + "\"serverType\":\"historical\",\"priority\":1}",
        DruidService.class
    );

    Assertions.assertEquals(new DataNodeService("tier", 100, 50L, ServerType.HISTORICAL, 1), actual);
    Assertions.assertFalse(((DataNodeService) actual).isDeepStoragePathCacheEntries());
  }
}
