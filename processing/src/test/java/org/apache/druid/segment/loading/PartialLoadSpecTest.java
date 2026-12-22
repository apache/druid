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

package org.apache.druid.segment.loading;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

public class PartialLoadSpecTest
{
  private static final Map<String, Object> DEEP_STORAGE = Map.of("type", "s3_zip", "bucket", "b", "key", "k");

  @Test
  public void testUnwrapToDeepStorageLoadSpecReturnsLoadSpecThatIsNotWrapped()
  {
    Assertions.assertSame(DEEP_STORAGE, PartialLoadSpec.unwrapToDeepStorageLoadSpec(DEEP_STORAGE));
  }

  @Test
  public void testUnwrapToDeepStorageLoadSpecTakesOffEveryWrapper()
  {
    final Map<String, Object> wrapped = wrap(DEEP_STORAGE, "fingerprint1");
    Assertions.assertSame(DEEP_STORAGE, PartialLoadSpec.unwrapToDeepStorageLoadSpec(wrapped));
    Assertions.assertSame(
        DEEP_STORAGE,
        PartialLoadSpec.unwrapToDeepStorageLoadSpec(wrap(wrapped, "fingerprint2"))
    );
  }

  @Test
  public void testUnwrapToDeepStorageLoadSpecIsTheSameWhateverTheWrapper()
  {
    Assertions.assertEquals(
        PartialLoadSpec.unwrapToDeepStorageLoadSpec(wrap(DEEP_STORAGE, "fingerprint1")),
        PartialLoadSpec.unwrapToDeepStorageLoadSpec(wrap(new HashMap<>(DEEP_STORAGE), "fingerprint2"))
    );
  }

  @Test
  public void testUnwrapToDeepStorageLoadSpecOfNothingIsNull()
  {
    Assertions.assertNull(PartialLoadSpec.unwrapToDeepStorageLoadSpec(null));
    Assertions.assertNull(PartialLoadSpec.unwrapToDeepStorageLoadSpec(Map.of()));
  }

  @Test
  public void testUnwrapToDeepStorageLoadSpecOfTombstoneIsNull()
  {
    final Map<String, Object> tombstone = new HashMap<>();
    tombstone.put("type", "tombstone");
    tombstone.put("path", null);
    Assertions.assertNull(PartialLoadSpec.unwrapToDeepStorageLoadSpec(tombstone));
    Assertions.assertNull(PartialLoadSpec.unwrapToDeepStorageLoadSpec(wrap(tombstone, "fingerprint")));
  }

  @Test
  public void testUnwrapToDeepStorageLoadSpecOfTypeAloneIsNull()
  {
    final Map<String, Object> typeAlone = Map.of("type", "s3_zip");
    Assertions.assertNull(PartialLoadSpec.unwrapToDeepStorageLoadSpec(typeAlone));
    Assertions.assertNull(PartialLoadSpec.unwrapToDeepStorageLoadSpec(wrap(typeAlone, "fingerprint")));
  }

  @Test
  public void testUnwrapToDeepStorageLoadSpecLeavesMalformedWrapperAlone()
  {
    // has the type of a wrapper, but neither a fingerprint nor anything wrapped
    final Map<String, Object> malformed = Map.of("type", "partialProjection", "projections", "p");
    Assertions.assertSame(malformed, PartialLoadSpec.unwrapToDeepStorageLoadSpec(malformed));
  }

  private static Map<String, Object> wrap(Map<String, Object> delegate, String fingerprint)
  {
    return Map.of(
        PartialLoadSpec.TYPE_FIELD, PartialLoadSpec.TYPE_PREFIX + "Projection",
        PartialLoadSpec.FINGERPRINT_FIELD, fingerprint,
        PartialLoadSpec.DELEGATE_FIELD, delegate
    );
  }
}
