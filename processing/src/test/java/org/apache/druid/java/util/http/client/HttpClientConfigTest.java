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

package org.apache.druid.java.util.http.client;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.time.Duration;

public class HttpClientConfigTest
{
  @Test
  public void testDefaultTimeouts()
  {
    final HttpClientConfig config = HttpClientConfig.builder().build();

    Assertions.assertNull(config.getReadTimeout());
    Assertions.assertNull(config.getSslHandshakeTimeout());
    Assertions.assertEquals(Duration.ofSeconds(10), config.getConnectTimeout());
    Assertions.assertEquals(Duration.ofMinutes(4), config.getUnusedConnectionTimeoutDuration());
  }

  @Test
  public void testCustomTimeouts()
  {
    final HttpClientConfig config = HttpClientConfig.builder()
                                                   .withReadTimeout(Duration.ofSeconds(30))
                                                   .withConnectTimeout(Duration.ofMillis(500))
                                                   .withUnusedConnectionTimeoutDuration(Duration.ofMinutes(2))
                                                   .withSslHandshakeTimeout(Duration.ofSeconds(5))
                                                   .build();

    Assertions.assertEquals(Duration.ofSeconds(30), config.getReadTimeout());
    Assertions.assertEquals(Duration.ofMillis(500), config.getConnectTimeout());
    Assertions.assertEquals(Duration.ofMinutes(2), config.getUnusedConnectionTimeoutDuration());
    Assertions.assertEquals(Duration.ofSeconds(5), config.getSslHandshakeTimeout());
  }

  @Test
  public void testNullConnectTimeoutUsesDefault()
  {
    final HttpClientConfig config = HttpClientConfig.builder()
                                                   .withConnectTimeout(Duration.ofSeconds(5))
                                                   .withConnectTimeout(null)
                                                   .build();

    Assertions.assertEquals(Duration.ofSeconds(10), config.getConnectTimeout());
  }

  @Test
  public void testZeroTimeouts()
  {
    final HttpClientConfig config = HttpClientConfig.builder()
                                                   .withReadTimeout(Duration.ZERO)
                                                   .withConnectTimeout(Duration.ZERO)
                                                   .build();

    Assertions.assertEquals(Duration.ZERO, config.getReadTimeout());
    Assertions.assertEquals(Duration.ZERO, config.getConnectTimeout());
  }
}
