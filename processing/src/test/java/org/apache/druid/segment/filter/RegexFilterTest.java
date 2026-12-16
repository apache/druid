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

package org.apache.druid.segment.filter;

import com.google.common.base.Function;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.Pair;
import org.apache.druid.js.JavaScriptConfig;
import org.apache.druid.query.extraction.ExtractionFn;
import org.apache.druid.query.extraction.JavaScriptExtractionFn;
import org.apache.druid.query.filter.Filter;
import org.apache.druid.query.filter.NotDimFilter;
import org.apache.druid.query.filter.RegexDimFilter;
import org.apache.druid.segment.CursorFactory;
import org.apache.druid.segment.IndexBuilder;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedClass;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.Closeable;
import java.util.stream.Stream;

@ParameterizedClass
@MethodSource("constructors")
public class RegexFilterTest extends BaseFilterTest
{
  public static Stream<Object[]> constructors()
  {
    return BaseFilterTest.makeConstructors().stream();
  }


  public RegexFilterTest(
      String testName,
      IndexBuilder indexBuilder,
      Function<IndexBuilder, Pair<CursorFactory, Closeable>> finisher,
      boolean cnf,
      boolean optimize
  )
  {
    super(testName, DEFAULT_ROWS, indexBuilder, finisher, cnf, optimize);
  }

  @AfterAll
  public static void tearDown() throws Exception
  {
    BaseFilterTest.tearDown(RegexFilterTest.class.getName());
  }

  @Test
  public void testSingleValueStringColumnWithoutNulls()
  {
    assertFilterMatches(new RegexDimFilter("dim0", ".*", null), ImmutableList.of("0", "1", "2", "3", "4", "5"));
    assertFilterMatches(new RegexDimFilter("dim0", "0", null), ImmutableList.of("0"));
    assertFilterMatches(new RegexDimFilter("dim0", "5", null), ImmutableList.of("5"));
  }

  @Test
  public void testSingleValueStringColumnWithNulls()
  {
    assertFilterMatches(new RegexDimFilter("dim1", ".*", null), ImmutableList.of("0", "1", "2", "3", "4", "5"));
    assertFilterMatches(new RegexDimFilter("dim1", "10", null), ImmutableList.of("1"));
    assertFilterMatches(new RegexDimFilter("dim1", "2", null), ImmutableList.of("2"));
    assertFilterMatches(new RegexDimFilter("dim1", "1", null), ImmutableList.of("1", "3"));
    assertFilterMatches(new RegexDimFilter("dim1", ".*def", null), ImmutableList.of("4"));
    assertFilterMatches(new RegexDimFilter("dim1", "abc", null), ImmutableList.of("5"));
    assertFilterMatches(new RegexDimFilter("dim1", "ab.*", null), ImmutableList.of("4", "5"));
  }

  @Test
  public void testExactPatterns()
  {
    assertFilterMatches(new RegexDimFilter("dim1", "^abc\\z", null), ImmutableList.of("5"));
    assertFilterMatches(new RegexDimFilter("dim1", "\\A1\\z", null), ImmutableList.of("3"));
    assertFilterMatches(new RegexDimFilter("dim1", "^\\z", null), ImmutableList.of("0"));
    assertFilterMatches(new RegexDimFilter("dim1", "^\\Qabc\\E\\z", null), ImmutableList.of("5"));
    assertFilterMatches(new RegexDimFilter("dim1", "^ab\\z", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim1", "^zzz\\z", null), ImmutableList.of());
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("dim1", "^abc\\z", null)),
        ImmutableList.of("0", "1", "2", "3", "4")
    );
  }

  @Test
  public void testPrefixPatterns()
  {
    assertFilterMatches(new RegexDimFilter("dim1", "^ab", null), ImmutableList.of("4", "5"));
    assertFilterMatches(new RegexDimFilter("dim1", "^ab.*", null), ImmutableList.of("4", "5"));
    assertFilterMatches(new RegexDimFilter("dim1", "^abc?", null), ImmutableList.of("4", "5"));
    assertFilterMatches(new RegexDimFilter("dim1", "^1", null), ImmutableList.of("1", "3"));
    assertFilterMatches(new RegexDimFilter("dim1", "^zz", null), ImmutableList.of());
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("dim1", "^ab", null)),
        ImmutableList.of("0", "1", "2", "3")
    );
  }

  @Test
  public void testPrefixWithCheckPatterns()
  {
    assertFilterMatches(new RegexDimFilter("dim1", "^ab.*c\\z", null), ImmutableList.of("5"));
    assertFilterMatches(new RegexDimFilter("dim1", "^a.*f\\z", null), ImmutableList.of("4"));
    assertFilterMatches(new RegexDimFilter("dim1", "^abc$", null), ImmutableList.of("5"));
    assertFilterMatches(new RegexDimFilter("dim1", "^ab$", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim1", "^1\\d", null), ImmutableList.of("1"));
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("dim1", "^ab.*c\\z", null)),
        ImmutableList.of("0", "1", "2", "3", "4")
    );
  }

  @Test
  public void testContainsPatterns()
  {
    assertFilterMatches(new RegexDimFilter("dim1", "b", null), ImmutableList.of("4", "5"));
    assertFilterMatches(new RegexDimFilter("dim1", ".*de.*", null), ImmutableList.of("4"));
    assertFilterMatches(new RegexDimFilter("dim1", "0", null), ImmutableList.of("1"));
    assertFilterMatches(new RegexDimFilter("dim1", "zz", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim1", ".*", null), ImmutableList.of("0", "1", "2", "3", "4", "5"));
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("dim1", ".*b.*", null)),
        ImmutableList.of("0", "1", "2", "3")
    );
  }

  @Test
  public void testRequiredLiteralPatterns()
  {
    assertFilterMatches(new RegexDimFilter("dim1", "a.*c", null), ImmutableList.of("5"));
    assertFilterMatches(new RegexDimFilter("dim1", "b.*f", null), ImmutableList.of("4"));
    assertFilterMatches(new RegexDimFilter("dim1", "(?:ab)+c", null), ImmutableList.of("5"));
    assertFilterMatches(new RegexDimFilter("dim1", "1\\d", null), ImmutableList.of("1"));
    assertFilterMatches(new RegexDimFilter("dim1", "(?>.*?b)d", null), ImmutableList.of("4"));
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("dim1", "a.*c", null)),
        ImmutableList.of("0", "1", "2", "3", "4")
    );
  }

  @Test
  public void testRequiredLiteralPatternsMultiValue()
  {
    if (isAutoSchema()) {
      return;
    }
    assertFilterMatches(new RegexDimFilter("dim2", "(?:a)", null), ImmutableList.of("0", "3"));
    assertFilterMatches(new RegexDimFilter("dim2", "(a|b)", null), ImmutableList.of("0", "3"));
  }

  @Test
  public void testNestedStringField()
  {
    // nested.s0 values by row: "", "a", "b", null, "c", "a"
    Assumptions.assumeTrue(canTestArrayColumns());
    assertFilterMatches(new RegexDimFilter("nested.s0", "^a\\z", null), ImmutableList.of("1", "5"));
    assertFilterMatches(new RegexDimFilter("nested.s0", "^\\z", null), ImmutableList.of("0"));
    assertFilterMatches(new RegexDimFilter("nested.s0", "^a", null), ImmutableList.of("1", "5"));
    assertFilterMatches(new RegexDimFilter("nested.s0", "^a$", null), ImmutableList.of("1", "5"));
    assertFilterMatches(new RegexDimFilter("nested.s0", "b", null), ImmutableList.of("2"));
    assertFilterMatches(new RegexDimFilter("nested.s0", "(?:c)", null), ImmutableList.of("4"));
    assertFilterMatches(new RegexDimFilter("nested.s0", "[ab]", null), ImmutableList.of("1", "2", "5"));
    assertFilterMatches(new RegexDimFilter("nested.s0", "zz", null), ImmutableList.of());
    // not in the dictionary
    assertFilterMatches(new RegexDimFilter("nested.s0", "^aa\\z", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("nested.s0", "^bb", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("nested.s0", "^d", null), ImmutableList.of());
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("nested.s0", "^a\\z", null)),
        ImmutableList.of("0", "2", "4")
    );
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("nested.s0", "^a", null)),
        ImmutableList.of("0", "2", "4")
    );
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("nested.s0", "b", null)),
        ImmutableList.of("0", "1", "4", "5")
    );
  }

  @Test
  public void testPrefixPatternsMultiValue()
  {
    if (isAutoSchema()) {
      return;
    }
    assertFilterMatches(new RegexDimFilter("dim2", "^a.*", null), ImmutableList.of("0", "3"));
    assertFilterMatches(new RegexDimFilter("dim2", "^c", null), ImmutableList.of("4"));
  }

  @Test
  public void testExactPatternsMultiValue()
  {
    if (isAutoSchema()) {
      return;
    }
    assertFilterMatches(new RegexDimFilter("dim2", "^a\\z", null), ImmutableList.of("0", "3"));
    assertFilterMatches(new RegexDimFilter("dim2", "^c\\z", null), ImmutableList.of("4"));
    assertFilterMatches(new RegexDimFilter("dim2", "^d\\z", null), ImmutableList.of());
  }

  @Test
  public void testNotPatternsMultiValueWithNulls()
  {
    if (isAutoSchema()) {
      return;
    }
    // rows with no dim2 values are unknown, so they match neither the filter nor its negation
    for (String regex : new String[]{"^a\\z", "^a", "a", "(?:a)+", "(a|b)"}) {
      assertFilterMatches(new NotDimFilter(new RegexDimFilter("dim2", regex, null)), ImmutableList.of("2", "4"));
    }
    for (String regex : new String[]{"^c\\z", "^c", "c", "c\\z"}) {
      assertFilterMatches(new NotDimFilter(new RegexDimFilter("dim2", regex, null)), ImmutableList.of("0", "2", "3"));
    }
    // each value is matched on its own, so a row holding "a" and "b" does not match ^a.*b
    assertFilterMatches(
        new NotDimFilter(new RegexDimFilter("dim2", "^a.*b\\z", null)),
        ImmutableList.of("0", "2", "3", "4")
    );
  }

  @Test
  public void testMultiValueStringColumn()
  {
    if (isAutoSchema()) {
      return;
    }
    assertFilterMatches(new RegexDimFilter("dim2", ".*", null), ImmutableList.of("0", "2", "3", "4"));
    assertFilterMatches(new RegexDimFilter("dim2", "a", null), ImmutableList.of("0", "3"));
    assertFilterMatches(new RegexDimFilter("dim2", "b", null), ImmutableList.of("0"));
    assertFilterMatches(new RegexDimFilter("dim2", "c", null), ImmutableList.of("4"));
    assertFilterMatches(new RegexDimFilter("dim2", "d", null), ImmutableList.of());
  }

  @Test
  public void testMissingColumnSpecifiedInDimensionList()
  {
    assertFilterMatches(new RegexDimFilter("dim3", "", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim3", "a", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim3", "b", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim3", "c", null), ImmutableList.of());
  }

  @Test
  public void testMissingColumnNotSpecifiedInDimensionList()
  {
    assertFilterMatches(new RegexDimFilter("dim4", "", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim4", "a", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim4", "b", null), ImmutableList.of());
    assertFilterMatches(new RegexDimFilter("dim4", "c", null), ImmutableList.of());
  }

  @Test
  public void testRegexWithExtractionFn()
  {
    String nullJsFn = "function(str) { if (str === null) { return 'NOT_NULL_ANYMORE'; } else { return str;} }";
    ExtractionFn changeNullFn = new JavaScriptExtractionFn(nullJsFn, false, JavaScriptConfig.getEnabledInstance());

    assertFilterMatches(new RegexDimFilter("dim1", ".*ANYMORE", changeNullFn), ImmutableList.of());
    assertFilterMatchesSkipArrays(new RegexDimFilter("dim2", ".*ANYMORE", changeNullFn), ImmutableList.of("1", "5"));
    assertFilterMatches(new RegexDimFilter("dim1", "ab.*", changeNullFn), ImmutableList.of("4", "5"));

    assertFilterMatchesSkipArrays(new RegexDimFilter("dim2", "a.*", changeNullFn), ImmutableList.of("0", "3"));

    assertFilterMatches(new RegexDimFilter("dim3", ".*ANYMORE", changeNullFn), ImmutableList.of("0", "1", "2", "3", "4", "5"));
    assertFilterMatches(new RegexDimFilter("dim3", "a.*", changeNullFn), ImmutableList.of());

    assertFilterMatches(new RegexDimFilter("dim4", ".*ANYMORE", changeNullFn), ImmutableList.of("0", "1", "2", "3", "4", "5"));
    assertFilterMatches(new RegexDimFilter("dim4", "a.*", changeNullFn), ImmutableList.of());
  }

  @Test
  public void testEqualsContract()
  {
    EqualsVerifier.forClass(RegexFilter.class)
                  .withNonnullFields("pattern")
                  .withIgnoredFields("predicateFactory")
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void testEqualsContractForPatternDruidPredicateFactory()
  {
    EqualsVerifier.forClass(RegexFilter.PatternDruidPredicateFactory.class)
                  .withNonnullFields("pattern")
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void testRequiredColumnRewrite()
  {
    Filter filter = new RegexDimFilter("dim0", ".*", null).toFilter();
    Filter filter2 = new RegexDimFilter("dim1", ".*", null).toFilter();

    Assertions.assertTrue(filter.supportsRequiredColumnRewrite());
    Assertions.assertTrue(filter2.supportsRequiredColumnRewrite());

    Filter rewrittenFilter = filter.rewriteRequiredColumns(ImmutableMap.of("dim0", "dim1"));
    Assertions.assertEquals(filter2, rewrittenFilter);

    IAE ex = Assertions.assertThrows(
        IAE.class,
        () -> filter.rewriteRequiredColumns(ImmutableMap.of("invalidName", "dim1"))
    );
    Assertions.assertTrue(ex.getMessage().contains("Received a non-applicable rewrite: {invalidName=dim1}, filter's dimension: dim0"));
  }
}
