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

package org.apache.druid.sql;

import com.google.common.collect.ImmutableList;
import org.apache.druid.common.exception.AllowedRegexErrorResponseTransformStrategy;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.common.exception.NoErrorResponseTransformStrategy;
import org.apache.druid.common.exception.PersonaBasedErrorTransformStrategy;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class AbstractStatementTest
{
  private static final String DETAILED =
      "Unauthorized, role has no input source grant: user[u] has no READ permission on resource type[EXTERNAL] "
      + "name[EXTERNAL] in authorizer[basic]. Ask your administrator to grant this permission to you or your roles.";
  private static final String AUTHORIZER_MESSAGE = "Unauthorized, role has no input source grant";

  @Test
  public void testSanitizeForbiddenMessage_noStrategyKeepsDetail()
  {
    Assertions.assertEquals(DETAILED, sanitize(NoErrorResponseTransformStrategy.INSTANCE));
  }

  @Test
  public void testSanitizeForbiddenMessage_emptyAllowlistHidesUserResourceAndAuthorizer()
  {
    Assertions.assertEquals("Unauthorized", sanitize(new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of())));
  }

  @Test
  public void testSanitizeForbiddenMessage_matchingAllowlistKeepsDetail()
  {
    Assertions.assertEquals(
        DETAILED,
        sanitize(new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of("Unauthorized.*")))
    );
  }

  @Test
  public void testSanitizeForbiddenMessage_allowlistRejectingDetailFallsBackToAuthorizerMessage()
  {
    // The authorizer's own reason was shown before the detail was added; keep showing it when the allowlist permits.
    Assertions.assertEquals(
        AUTHORIZER_MESSAGE,
        sanitize(new AllowedRegexErrorResponseTransformStrategy(ImmutableList.of("Unauthorized, role has no input source grant")))
    );
  }

  @Test
  public void testSanitizeForbiddenMessage_personaKeepsUserError()
  {
    Assertions.assertEquals(DETAILED, sanitize(PersonaBasedErrorTransformStrategy.INSTANCE));
  }

  @Test
  public void testSanitizeForbiddenMessage_strategyWithoutMessageTransformDoesNotThrow()
  {
    // Like persona, an extension strategy may only implement maybeTransform and throw from the message function.
    final ErrorResponseTransformStrategy druidExceptionOnly = () -> {
      throw new UnsupportedOperationException();
    };
    Assertions.assertEquals(DETAILED, sanitize(druidExceptionOnly));
  }

  private static String sanitize(ErrorResponseTransformStrategy strategy)
  {
    return AbstractStatement.sanitizeForbiddenMessage(strategy, DETAILED, AUTHORIZER_MESSAGE);
  }
}
