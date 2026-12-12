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

package org.apache.druid.server.security;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullAndEmptySource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Optional;

public class AccessTest
{
  @Test
  public void testDeniedWithEmptyPolicy()
  {
    final Access denied = Access.DENIED;
    // The deprecated boolean constructor supplies these values to the three-argument constructor.
    final Access expected = new Access(false, "", Optional.empty());

    Assertions.assertFalse(denied.isAllowed());
    Assertions.assertTrue(denied.getPolicy().isEmpty());
    Assertions.assertEquals(Access.DEFAULT_ERROR_MESSAGE, denied.getMessage());
    Assertions.assertEquals(expected, denied);
    Assertions.assertEquals(expected.hashCode(), denied.hashCode());
    Assertions.assertEquals(expected.toString(), denied.toString());
  }

  @ParameterizedTest
  @NullAndEmptySource
  @ValueSource(strings = "Missing permission")
  public void testDenyWithEmptyPolicy(final String message)
  {
    final Access denied = Access.deny(message);
    final String expectedMessage = message == null || message.isEmpty()
                                   ? Access.DEFAULT_ERROR_MESSAGE
                                   : Access.DEFAULT_ERROR_MESSAGE + ", " + message;

    Assertions.assertFalse(denied.isAllowed());
    Assertions.assertTrue(denied.getPolicy().isEmpty());
    Assertions.assertEquals(expectedMessage, denied.getMessage());
  }
}
