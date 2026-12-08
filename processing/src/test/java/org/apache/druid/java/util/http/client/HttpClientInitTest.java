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

import java.io.IOException;

public class HttpClientInitTest
{
  private static final String KEY_STORE_PATH = HttpClientInitTest.class.getClassLoader()
                                                                     .getResource("keystore.jks")
                                                                     .getFile();

  @Test
  public void testIncorrectTrustStorePasswordPreservesCause()
  {
    final RuntimeException thrown = Assertions.assertThrowsExactly(
        RuntimeException.class,
        () -> HttpClientInit.sslContextWithTrustedKeyStore(KEY_STORE_PATH, "incorrect-password")
    );

    Assertions.assertInstanceOf(IOException.class, thrown.getCause());
  }

  @Test
  public void testNullTrustStorePasswordRemainsUnchecked()
  {
    Assertions.assertThrowsExactly(
        NullPointerException.class,
        () -> HttpClientInit.sslContextWithTrustedKeyStore(KEY_STORE_PATH, null)
    );
  }

  @Test
  public void testDefaultAcceptEncoding()
  {
    Assertions.assertEquals("zstd, gzip;q=0.5", HttpClientInit.defaultAcceptEncoding(true));
    // Netty cannot decode zstd without the native library, so the client does not ask for it.
    Assertions.assertEquals("gzip", HttpClientInit.defaultAcceptEncoding(false));
  }
}
