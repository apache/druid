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
import org.apache.druid.java.util.emitter.service.AlertBuilder;
import org.apache.druid.java.util.emitter.service.AlertEvent;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceEventBuilder;
import org.apache.druid.java.util.metrics.StubServiceEmitter;
import org.apache.druid.testing.junit.LoggerCaptureExtension;
import org.apache.logging.log4j.Level;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.MockedStatic;
import org.mockito.Mockito;

import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

public class EmittingLoggerTest
{
  @RegisterExtension
  public final LoggerCaptureExtension logs = new LoggerCaptureExtension(EmittingLoggerTest.class);

  private final StubServiceEmitter emitter = StubServiceEmitter.createStarted();
  private final EmittingLogger logger = new EmittingLogger(EmittingLoggerTest.class);

  @BeforeEach
  public void setUp()
  {
    EmittingLogger.registerEmitter(emitter);
  }

  @AfterEach
  public void tearDown()
  {
    emitter.close();
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void testCleanerEmitsForgottenAlertWithLatestDataAndSeverity(final boolean isError)
  {
    final AtomicReference<Runnable> cleanup = new AtomicReference<>();
    try (final MockedStatic<Cleaners> cleaners = captureCleanup(cleanup)) {
      final IllegalStateException failure = new IllegalStateException("test");
      final AlertBuilder alert = logger.makeAlert(failure, isError, "failed %s (100%%)", "operation");
      alert.addData("first", 1).addData(Map.of("second", 2)).severity(AlertEvent.Severity.SERVICE_FAILURE);

      cleanup.get().run();
      cleanup.get().run();

      Assertions.assertEquals(1, emitter.getAlerts().size());
      final AlertEvent event = emitter.getAlerts().getFirst();
      Assertions.assertEquals("failed operation (100%)", event.getDescription());
      Assertions.assertEquals(AlertEvent.Severity.SERVICE_FAILURE, event.getSeverity());
      Assertions.assertEquals(EmittingLoggerTest.class.getName(), event.getDataMap().get("class"));
      Assertions.assertEquals(1, event.getDataMap().get("first"));
      Assertions.assertEquals(2, event.getDataMap().get("second"));
      Assertions.assertEquals(failure.getClass().getName(), event.getDataMap().get(AlertBuilder.EXCEPTION_TYPE_KEY));
      Assertions.assertEquals("test", event.getDataMap().get(AlertBuilder.EXCEPTION_MESSAGE_KEY));
      Assertions.assertNotNull(event.getDataMap().get(AlertBuilder.EXCEPTION_STACK_TRACE_KEY));
      Assertions.assertEquals(1, logs.getLogEvents().size());
      Assertions.assertEquals(isError ? Level.ERROR : Level.WARN, logs.getLogEvents().getFirst().getLevel());
      Assertions.assertSame(failure, logs.getLogEvents().getFirst().getThrown());
      final String message = logs.getLogEvents().getFirst().getMessage().getFormattedMessage();
      Assertions.assertTrue(message.startsWith("Alert not emitted, emitting."));
      Assertions.assertFalse(message.contains(AlertBuilder.EXCEPTION_STACK_TRACE_KEY));
    }
  }

  @Test
  public void testExplicitEmissionDisablesCleanerFallback()
  {
    final AtomicReference<Runnable> cleanup = new AtomicReference<>();
    try (final MockedStatic<Cleaners> cleaners = captureCleanup(cleanup)) {
      final AlertBuilder alert = logger.makeWarningAlert("warning");
      alert.emit();
      cleanup.get().run();

      Assertions.assertEquals(1, emitter.getAlerts().size());
      Assertions.assertEquals("warning", emitter.getAlerts().getFirst().getDescription());
      Assertions.assertEquals(1, logs.getLogEvents().size());
      Assertions.assertEquals(Level.WARN, logs.getLogEvents().getFirst().getLevel());
      Assertions.assertFalse(
          logs.getLogEvents().getFirst().getMessage().getFormattedMessage().startsWith("Alert not emitted")
      );
    }
  }

  @Test
  public void testRepeatedExplicitEmissionsRemainSupported()
  {
    final AtomicReference<Runnable> cleanup = new AtomicReference<>();
    try (final MockedStatic<Cleaners> cleaners = captureCleanup(cleanup)) {
      final AlertBuilder alert = logger.makeAlert("repeat");
      alert.emit();
      alert.severity(AlertEvent.Severity.ANOMALY).emit();
      cleanup.get().run();

      Assertions.assertEquals(2, emitter.getAlerts().size());
      Assertions.assertEquals(AlertEvent.Severity.DEFAULT, emitter.getAlerts().getFirst().getSeverity());
      Assertions.assertEquals(AlertEvent.Severity.ANOMALY, emitter.getAlerts().getLast().getSeverity());
      Assertions.assertEquals(2, logs.getLogEvents().size());
    }
  }

  @Test
  public void testEmitterFailureDoesNotTriggerCleanerRetry()
  {
    final AtomicReference<Runnable> cleanup = new AtomicReference<>();
    try (final MockedStatic<Cleaners> cleaners = captureCleanup(cleanup)) {
      final ServiceEmitter failingEmitter = Mockito.mock(ServiceEmitter.class);
      final IllegalStateException failure = new IllegalStateException("emit failed");
      Mockito.doThrow(failure).when(failingEmitter).emit(Mockito.any(ServiceEventBuilder.class));
      EmittingLogger.registerEmitter(failingEmitter);
      final AlertBuilder alert = logger.makeAlert("failure");

      Assertions.assertSame(failure, Assertions.assertThrows(IllegalStateException.class, alert::emit));
      cleanup.get().run();

      Mockito.verify(failingEmitter).emit(Mockito.any(ServiceEventBuilder.class));
      Assertions.assertEquals(1, logs.getLogEvents().size());
    }
  }

  private static MockedStatic<Cleaners> captureCleanup(final AtomicReference<Runnable> cleanup)
  {
    final MockedStatic<Cleaners> cleaners = Mockito.mockStatic(Cleaners.class);
    cleaners.when(() -> Cleaners.register(Mockito.any(), Mockito.any(Runnable.class))).thenAnswer(invocation -> {
      final Runnable action = invocation.getArgument(1);
      cleanup.set(action);
      return (Cleaners.Cleanable) action::run;
    });
    return cleaners;
  }
}
