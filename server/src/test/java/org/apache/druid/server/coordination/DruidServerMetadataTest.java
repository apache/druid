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

import com.fasterxml.jackson.databind.ObjectMapper;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.segment.TestHelper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class DruidServerMetadataTest
{
  private final ObjectMapper mapper = TestHelper.makeJsonMapper();

  @Test
  public void testSerdeWithDeepStoragePathCacheEntries() throws Exception
  {
    final DruidServerMetadata expected =
        new DruidServerMetadata("name", "host:8083", null, 100, 50L, ServerType.HISTORICAL, "tier", 1, true);
    final DruidServerMetadata actual =
        mapper.readValue(mapper.writeValueAsString(expected), DruidServerMetadata.class);

    Assertions.assertEquals(expected, actual);
    Assertions.assertTrue(actual.isDeepStoragePathCacheEntries());
  }

  @Test
  public void testDeepStoragePathCacheEntriesIsLeftOutOfJsonWhenFalse() throws Exception
  {
    final DruidServerMetadata metadata =
        new DruidServerMetadata("name", "host:8083", null, 100, 50L, ServerType.HISTORICAL, "tier", 1);

    Assertions.assertFalse(metadata.isDeepStoragePathCacheEntries());
    Assertions.assertFalse(mapper.writeValueAsString(metadata).contains("deepStoragePathCacheEntries"));
    Assertions.assertEquals(metadata, mapper.readValue(mapper.writeValueAsString(metadata), DruidServerMetadata.class));
  }

  @Test
  public void testServersThatDifferInDeepStoragePathCacheEntriesAreNotEqual()
  {
    Assertions.assertNotEquals(
        new DruidServerMetadata("name", "host:8083", null, 100, 50L, ServerType.HISTORICAL, "tier", 1, true),
        new DruidServerMetadata("name", "host:8083", null, 100, 50L, ServerType.HISTORICAL, "tier", 1, false)
    );
  }

  @Test
  public void testEqualsAndHash()
  {
    EqualsVerifier.forClass(DruidServerMetadata.class).usingGetClass().verify();
  }
}
