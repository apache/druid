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

package org.apache.druid.java.util.emitter;

import org.apache.druid.java.util.common.Cleaners;
import org.apache.druid.java.util.emitter.core.Emitter;
import org.apache.druid.java.util.emitter.core.Event;
import org.apache.druid.java.util.emitter.service.AlertBuilder;
import org.apache.druid.java.util.emitter.service.AlertEvent;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.testing.junit.LoggerCaptureExtension;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.lang.ref.Reference;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

public class EmittingLoggerTest
{
  @RegisterExtension
  public final LoggerCaptureExtension logs = new LoggerCaptureExtension(EmittingLoggerTest.class);

  private final EmittingLogger logger = new EmittingLogger(EmittingLoggerTest.class);
  private final Emitter emitter = Mockito.mock(Emitter.class);
  private final ServiceEmitter serviceEmitter = new ServiceEmitter("test", "localhost", emitter);
  private final AtomicReference<Runnable> cleanup = new AtomicReference<>();
  private MockedStatic<Cleaners> cleaners;

  @BeforeEach
  public void setUp()
  {
    serviceEmitter.start();
    cleaners = Mockito.mockStatic(Cleaners.class);
    cleaners.when(() -> Cleaners.register(Mockito.any(), Mockito.any(Runnable.class))).thenAnswer(invocation -> {
      final Runnable action = invocation.getArgument(1);
      cleanup.set(action);
      return (Cleaners.Cleanable) action::run;
    });
  }

  @AfterEach
  public void tearDown()
  {
    cleaners.close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testForgottenAlertOnlyLogsWarning(final boolean isError)
  {
    final AlertBuilder alert = logger.new LoggingAlertBuilder(null, "Request failed at 50%", serviceEmitter, isError);
    alert.addData("host", "example.com").severity(AlertEvent.Severity.COMPONENT_FAILURE);

    try {
      cleanup.get().run();
      cleanup.get().run();

      Mockito.verify(emitter, Mockito.never()).emit(Mockito.any(Event.class));
      Assertions.assertEquals(1, logs.getLogEvents().size());
      Assertions.assertEquals(
          "Alert was not emitted: Request failed at 50%",
          logs.getLogEvents().get(0).getMessage().getFormattedMessage()
      );
    }
    finally {
      Reference.reachabilityFence(alert);
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testExplicitEmissionPreservesAlertAndDisablesFallback(final boolean isError)
  {
    final AlertBuilder alert = logger.new LoggingAlertBuilder(
        new IllegalStateException("failure"), "Request failed", serviceEmitter, isError
    );
    alert.addData("host", "example.com")
         .addData(Map.of("attempt", 2))
         .severity(AlertEvent.Severity.COMPONENT_FAILURE);

    alert.emit();
    alert.emit();
    cleanup.get().run();

    final ArgumentCaptor<AlertEvent> events = ArgumentCaptor.forClass(AlertEvent.class);
    Mockito.verify(emitter, Mockito.times(2)).emit(events.capture());
    for (final AlertEvent event : events.getAllValues()) {
      Assertions.assertEquals("Request failed", event.getDescription());
      Assertions.assertEquals(AlertEvent.Severity.COMPONENT_FAILURE, event.getSeverity());
      Assertions.assertEquals("example.com", event.getDataMap().get("host"));
      Assertions.assertEquals(2, event.getDataMap().get("attempt"));
      Assertions.assertEquals("failure", event.getDataMap().get(AlertBuilder.EXCEPTION_MESSAGE_KEY));
    }
    Assertions.assertEquals(2, logs.getLogEvents().size());
    Assertions.assertTrue(
        logs.getLogEvents().stream().noneMatch(
            event -> event.getMessage().getFormattedMessage().startsWith("Alert was not emitted:")
        )
    );
  }

  @Test
  public void testEmitterFailureDoesNotTriggerFallback()
  {
    final AlertBuilder alert = logger.new LoggingAlertBuilder(null, "Request failed", serviceEmitter, true);
    final IllegalStateException failure = new IllegalStateException("emitter failed");
    Mockito.doThrow(failure).when(emitter).emit(Mockito.any(Event.class));

    Assertions.assertSame(failure, Assertions.assertThrows(IllegalStateException.class, alert::emit));
    cleanup.get().run();

    Mockito.verify(emitter).emit(Mockito.any(Event.class));
    Assertions.assertEquals(1, logs.getLogEvents().size());
    Assertions.assertFalse(
        logs.getLogEvents().get(0).getMessage().getFormattedMessage().startsWith("Alert was not emitted:")
    );
  }
}
