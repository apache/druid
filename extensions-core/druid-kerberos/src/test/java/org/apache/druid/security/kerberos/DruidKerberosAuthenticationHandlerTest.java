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

package org.apache.druid.security.kerberos;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import javax.security.auth.Subject;
import java.io.IOException;
import java.security.PrivilegedActionException;
import java.util.concurrent.CompletionException;

public class DruidKerberosAuthenticationHandlerTest
{
  @Test
  public void testCallAsBindsSubjectAndRestoresPreviousSubject() throws Exception
  {
    final Subject previous = Subject.current();
    final Subject subject = new Subject();

    Assertions.assertSame(subject, DruidKerberosAuthenticationHandler.callAs(subject, Subject::current));
    Assertions.assertSame(previous, Subject.current());
  }

  @Test
  public void testCallAsWrapsCheckedException()
  {
    final IOException failure = new IOException("test");
    final PrivilegedActionException exception = Assertions.assertThrows(
        PrivilegedActionException.class,
        () -> DruidKerberosAuthenticationHandler.callAs(new Subject(), () -> {
          throw failure;
        })
    );
    Assertions.assertSame(failure, exception.getException());
  }

  @Test
  public void testCallAsPropagatesRuntimeException()
  {
    final IllegalStateException failure = new IllegalStateException("test");
    final IllegalStateException exception = Assertions.assertThrows(
        IllegalStateException.class,
        () -> DruidKerberosAuthenticationHandler.callAs(new Subject(), () -> {
          throw failure;
        })
    );
    Assertions.assertSame(failure, exception);
  }

  @Test
  public void testCallAsPreservesCompletionExceptionThrownByAction()
  {
    final CompletionException failure = new CompletionException(new IOException("test"));
    final CompletionException exception = Assertions.assertThrows(
        CompletionException.class,
        () -> DruidKerberosAuthenticationHandler.callAs(new Subject(), () -> {
          throw failure;
        })
    );
    Assertions.assertSame(failure, exception);
  }

  @Test
  public void testCallAsPropagatesError()
  {
    final AssertionError failure = new AssertionError("test");
    final AssertionError exception = Assertions.assertThrows(
        AssertionError.class,
        () -> DruidKerberosAuthenticationHandler.callAs(new Subject(), () -> {
          throw failure;
        })
    );
    Assertions.assertSame(failure, exception);
  }
}
