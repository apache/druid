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

package org.apache.druid.sql.calcite;

import com.google.common.base.Throwables;
import org.apache.druid.error.DruidException;
import org.junit.jupiter.api.extension.ExtensionContext;
import org.junit.jupiter.api.extension.InvocationInterceptor;
import org.junit.jupiter.api.extension.ReflectiveInvocationContext;
import org.opentest4j.IncompleteExecutionException;
import org.opentest4j.TestAbortedException;

import javax.annotation.Nullable;

import java.lang.annotation.ElementType;
import java.lang.annotation.Retention;
import java.lang.annotation.RetentionPolicy;
import java.lang.annotation.Target;
import java.lang.reflect.Method;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Can be used to mark tests which are not-yet supported for some reason.
 *
 * In case a testcase marked with this annotation fails - it means that the
 * testcase no longer fails with the annotated expectation. This means that a
 * code change affected this test either.
 *
 * Each reason must belong to a {@link Scope}; for which the
 * {@link NotYetSupportedProcessor} be enable to be supressed.
 *
 * <ol>
 * <li>it suddenly passes: yay, assuming it makes sense that it suddenly passes,
 * remove the annotation and move on</li>
 * <li>it suddenly fails with a different error: validate that the new error is
 * expected and either fix to continue failing with the old error or update the
 * expected error.</li>
 * </ol>
 *
 * During usage; the annotation process have to be added to registered with the
 * testclass. Ensure that it's loaded as the most outer-rule by using the right
 * ExtendWith order - or by specifying Order: <code>
 *   &#64;Order(0)
 *   &#64;RegisterExtension
 *   public TestRule notYetSupportedRule = new NotYetSupportedProcessor(Scope.DECOUPLED);
 *
 *   &#64;NotYetSupported(NOT_ENOUGH_RULES)
 *   &#64;Test
 *   public void testA() {
 *   }
 * </code>
 *
 */
@Retention(RetentionPolicy.RUNTIME)
@Target({ElementType.METHOD})
public @interface NotYetSupported
{
  Modes[] value();

  enum Scope
  {
    WINDOWING,
    DECOUPLED,
    DECOUPLED_DART,
    BINDABLE,
  }

  enum Modes
  {
    // @formatter:off
    DISTINCT_AGGREGATE_NOT_SUPPORTED(Scope.WINDOWING, DruidException.class, "DISTINCT is not supported"),
    NULLS_FIRST_LAST(Scope.WINDOWING, DruidException.class, "NULLS (FIRST|LAST)"),
    BIGINT_TO_DATE(Scope.WINDOWING, DruidException.class, "BIGINT to type (DATE|TIME)"),
    AGGREGATION_NOT_SUPPORT_TYPE(Scope.WINDOWING, DruidException.class, "Aggregation \\[(MIN|MAX)\\] does not support type \\[STRING\\]"),
    ALLDATA_CSV(Scope.WINDOWING, DruidException.class, "allData.csv"),
    BIGINT_TIME_COMPARE(Scope.WINDOWING, DruidException.class, "Cannot apply '.' to arguments of type"),
    // CREATE starts a catalog DDL statement, so the parser now gets as far as the object being created before
    // failing, rather than rejecting the CREATE keyword outright.
    VIEWS_NOT_SUPPORTED(Scope.WINDOWING, DruidException.class, "Received an unexpected token \\[VIEW\\]"),
    RESULT_MISMATCH(Scope.WINDOWING, AssertionError.class, "(assertResulEquals|AssertionError: column content mismatch)"),
    LONG_CASTING(Scope.WINDOWING, AssertionError.class, "expected: java.lang.Long"),
    UNSUPPORTED_NULL_ORDERING(Scope.WINDOWING, DruidException.class, "(A|DE)SCENDING ordering with NULLS (LAST|FIRST)"),

    EXPRESSION_NOT_GROUPED(Scope.BINDABLE, DruidException.class, "Expression '[a-z]+' is not being grouped"),

    NOT_ENOUGH_RULES(Scope.DECOUPLED, DruidException.class, "There are not enough rules to produce a node"),
    SORT_REMOVE_TROUBLE(Scope.DECOUPLED, AssertionError.class, ""),
    UNNEST_INLINED(Scope.DECOUPLED, Exception.class, "Missing conversion is Uncollect"),
    UNNEST_RESULT_MISMATCH(Scope.DECOUPLED, AssertionError.class, "(Result count mismatch|column content mismatch)"),
    UNION_QUERY_OVER_UNION_DATASOURCE(Scope.DECOUPLED, NullPointerException.class, "Number of remaining responses"),
    UNION_TIME_ORDERED_LIMIT(Scope.DECOUPLED, Exception.class, "Time-ordering on scan queries is only supported for queries with segment specs"),
    UNION_INPUT_WITH_UNPROJECTED_SORT_COLUMN(Scope.DECOUPLED, ArrayIndexOutOfBoundsException.class, "Index 1 out of bounds"),
    TIME_ORDERED_SCALAR_SUBQUERY(Scope.DECOUPLED, Exception.class, "Time-ordering on scan queries is only supported for queries with segment specs"),
    WINDOW_ON_TABLE(Scope.DECOUPLED, DruidException.class, "Cannot convert query parts into an actual query"),

    DD_RESTRICTED_DATASOURCE_SUPPORT(Scope.DECOUPLED_DART, DruidException.class, "ForbiddenException: Unauthorized"),
    DD_RESTRICTED_DATASOURCE_SUPPORT2(Scope.DECOUPLED_DART, AssertionError.class, "Unauthorized"),
    DD_INCORRECT_RESULTS_EMPTY_STRING(Scope.DECOUPLED_DART, AssertionError.class, "column content mismatch at"),
    NO_INFORMATION_SCHEMA_SUPPORT(Scope.DECOUPLED_DART, DruidException.class, "INFORMATION_SCHEMA"),
    DD_NULL_COLUMN_ORDER(Scope.DECOUPLED_DART, DruidException.class, "sort: \\[\\] -> \\[1\\]"),
    DD_UNION(Scope.DECOUPLED_DART, DruidException.class, "DruidUnion.DRUID_LOGICAL"),
    DD_WINDOW(Scope.DECOUPLED_DART, DruidException.class, "DruidWindow.DRUID_LOGICAL"),
    DD_UNNEST_RESULT_MISMATCH(Scope.DECOUPLED_DART, AssertionError.class, "(Result count mismatch|column content mismatch)"),
    DD_UNNEST_INLINED(Scope.DECOUPLED_DART, Exception.class, "Missing conversion is Uncollect"),
    DD_JOIN_CONDITION_NORMALIZATION(Scope.DECOUPLED_DART, DruidException.class, "Cannot handle equality"),
    DD_RESULT_MISMATCH_FLOAT_DOUBLE(Scope.DECOUPLED_DART, AssertionError.class, "column content mismatch");
    // @formatter:on

    public Scope scope;
    public Class<? extends Throwable> throwableClass;
    public String regex;

    Modes(Scope scope, Class<? extends Throwable> cl, String regex)
    {
      this.scope = scope;
      this.throwableClass = cl;
      this.regex = regex;
    }

    Modes(Class<? extends Throwable> cl, String regex)
    {
      this(Scope.DECOUPLED, cl, regex);
    }

    Pattern getPattern()
    {
      return Pattern.compile(regex, Pattern.MULTILINE | Pattern.DOTALL);
    }

    @Override
    public String toString()
    {
      return name() + "{" + regex + "}";
    }
  }

  /**
   * Processes {@link NotYetSupported} annotations.
   *
   * Ensures that test cases disabled with that annotation can still not pass.
   * If the error is as expected; the testcase is marked as "ignored".
   */
  class NotYetSupportedProcessor implements InvocationInterceptor
  {
    private final Scope scope;

    public NotYetSupportedProcessor(Scope scope)
    {
      this.scope = scope;
    }

    @Override
    public void interceptTestMethod(Invocation<Void> invocation,
        ReflectiveInvocationContext<Method> invocationContext,
        ExtensionContext extensionContext) throws Throwable
    {
      Method method = extensionContext.getTestMethod().get();
      NotYetSupported annotation = method.getAnnotation(NotYetSupported.class);
      Modes ignoreMode = getModeForScope(annotation);


      if (ignoreMode == null) {
        invocation.proceed();
        return;
      }
      {
        {
          Throwable e = null;
          try {
            invocation.proceed();
          }
          catch (Throwable t) {
            e = t;
          }
          // If the base test case is supposed to be ignored already, just skip
          // the further evaluation
          if (e instanceof TestAbortedException) {
            throw e;
          }
          if (e instanceof IncompleteExecutionException) {
            throw (IncompleteExecutionException) e;
          }
          Throwable finalE = e;
          assertThrows(
              ignoreMode.throwableClass,
              () -> {
                if (finalE != null) {
                  throw finalE;
                }
              },
              "Expected that this testcase will fail - it might got fixed; or failure have changed?"
          );

          String trace = Throwables.getStackTraceAsString(e);
          Matcher m = ignoreMode.getPattern().matcher(trace);

          if (!m.find()) {
            throw new AssertionError("Exception stacktrace doesn't match regex: " + ignoreMode.regex, e);
          }
          throw new TestAbortedException("Test is not-yet supported; ignored with:" + annotation);
        }
      }
    }

    private Modes getModeForScope(@Nullable NotYetSupported annotation)
    {
      if (annotation == null) {
        return null;
      }
      for (Modes mode : annotation.value()) {
        if (mode.scope == scope) {
          return mode;
        }

      }
      return null;
    }

    @Override
    public void interceptTestTemplateMethod(Invocation<Void> invocation,
        ReflectiveInvocationContext<Method> invocationContext,
        ExtensionContext extensionContext) throws Throwable
    {
      interceptTestMethod(invocation, invocationContext, extensionContext);
    }
  }
}
