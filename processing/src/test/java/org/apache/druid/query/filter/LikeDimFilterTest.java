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

package org.apache.druid.query.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.common.collect.ImmutableRangeSet;
import com.google.common.collect.Range;
import com.google.common.collect.Sets;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.error.DruidException;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.extraction.SubstringDimExtractionFn;
import org.apache.druid.segment.column.ColumnIndexSupplier;
import org.apache.druid.segment.index.BitmapColumnIndex;
import org.apache.druid.segment.index.semantic.LexicographicalRangeIndexes;
import org.apache.druid.segment.index.semantic.RegexMatchIndexes;
import org.apache.druid.segment.index.semantic.StringValueSetIndexes;
import org.apache.druid.testing.InitializedNullHandlingTest;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.ExtendWith;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;
import org.mockito.junit.jupiter.MockitoExtension;
import org.mockito.junit.jupiter.MockitoSettings;
import org.mockito.quality.Strictness;

import java.io.IOException;
import java.util.Arrays;
import java.util.List;

@ExtendWith(MockitoExtension.class)
@MockitoSettings(strictness = Strictness.STRICT_STUBS)
public class LikeDimFilterTest extends InitializedNullHandlingTest
{
  @Test
  public void testSerde() throws IOException
  {
    final ObjectMapper objectMapper = new DefaultObjectMapper();
    final DimFilter filter = new LikeDimFilter("foo", "bar%", "@", new SubstringDimExtractionFn(1, 2));
    final DimFilter filter2 = objectMapper.readValue(objectMapper.writeValueAsString(filter), DimFilter.class);
    Assertions.assertEquals(filter, filter2);
  }

  @Test
  public void testGetCacheKey()
  {
    final DimFilter filter = new LikeDimFilter("foo", "bar%", "@", new SubstringDimExtractionFn(1, 2));
    final DimFilter filter2 = new LikeDimFilter("foo", "bar%", "@", new SubstringDimExtractionFn(1, 2));
    final DimFilter filter3 = new LikeDimFilter("foo", "bar%", null, new SubstringDimExtractionFn(1, 2));
    Assertions.assertArrayEquals(filter.getCacheKey(), filter2.getCacheKey());
    Assertions.assertFalse(Arrays.equals(filter.getCacheKey(), filter3.getCacheKey()));
  }

  @Test
  public void testEqualsAndHashCode()
  {
    final DimFilter filter = new LikeDimFilter("foo", "bar%", "@", new SubstringDimExtractionFn(1, 2));
    final DimFilter filter2 = new LikeDimFilter("foo", "bar%", "@", new SubstringDimExtractionFn(1, 2));
    final DimFilter filter3 = new LikeDimFilter("foo", "bar%", null, new SubstringDimExtractionFn(1, 2));
    Assertions.assertEquals(filter, filter2);
    Assertions.assertNotEquals(filter, filter3);
    Assertions.assertEquals(filter.hashCode(), filter2.hashCode());
    Assertions.assertNotEquals(filter.hashCode(), filter3.hashCode());
  }

  @Test
  public void testGetRequiredColumns()
  {
    final DimFilter filter = new LikeDimFilter("foo", "bar%", "@", new SubstringDimExtractionFn(1, 2));
    Assertions.assertEquals(filter.getRequiredColumns(), Sets.newHashSet("foo"));
  }

  @Test
  public void testEqualsContractForExtractionFnDruidPredicateFactory()
  {
    EqualsVerifier.forClass(LikeDimFilter.LikeMatcher.PatternDruidPredicateFactory.class)
                  .withNonnullFields("pattern")
                  .usingGetClass()
                  .verify();
  }

  @Test
  public void test_LikeMatcher_equals()
  {
    EqualsVerifier.forClass(LikeDimFilter.LikeMatcher.class)
                  .usingGetClass()
                  .withNonnullFields("suffixMatch", "prefix", "pattern")
                  .withIgnoredFields("likePattern", "parts")
                  .verify();
  }

  @Test
  public void testPrefixMatchUsesRegexMatchIndex()
  {
    final Filter likeFilter = new LikeDimFilter("dim0", "f%", null, null, null).toFilter();

    final ColumnIndexSelector indexSelector = Mockito.mock(ColumnIndexSelector.class);
    final ColumnIndexSupplier indexSupplier = Mockito.mock(ColumnIndexSupplier.class);
    final RegexMatchIndexes regexIndexes = Mockito.mock(RegexMatchIndexes.class);
    final BitmapColumnIndex bitmapColumnIndex = Mockito.mock(BitmapColumnIndex.class);

    Mockito.when(indexSelector.getIndexSupplier("dim0")).thenReturn(indexSupplier);
    Mockito.when(indexSupplier.as(RegexMatchIndexes.class)).thenReturn(regexIndexes);
    Mockito.when(
        regexIndexes.forPattern(
            ArgumentMatchers.argThat(p -> p.matcher("foo").find() && !p.matcher("xfoo").find()),
            ArgumentMatchers.notNull()
        )
    ).thenReturn(bitmapColumnIndex);

    final BitmapColumnIndex retVal = likeFilter.getBitmapColumnIndex(indexSelector);
    Assertions.assertSame(bitmapColumnIndex, retVal, "likeFilter returns the intended bitmapColumnIndex");
  }

  @Test
  public void testPrefixMatchUsesRangeIndexWithoutRegexMatchIndexes()
  {
    final Filter likeFilter = new LikeDimFilter("dim0", "f%", null, null, null).toFilter();

    final ColumnIndexSelector indexSelector = Mockito.mock(ColumnIndexSelector.class);
    final ColumnIndexSupplier indexSupplier = Mockito.mock(ColumnIndexSupplier.class);
    final LexicographicalRangeIndexes rangeIndex = Mockito.mock(LexicographicalRangeIndexes.class);
    final BitmapColumnIndex bitmapColumnIndex = Mockito.mock(BitmapColumnIndex.class);

    Mockito.when(indexSelector.getIndexSupplier("dim0")).thenReturn(indexSupplier);
    Mockito.when(indexSupplier.as(RegexMatchIndexes.class)).thenReturn(null);
    Mockito.when(indexSupplier.as(LexicographicalRangeIndexes.class)).thenReturn(rangeIndex);
    Mockito.when(
        // Verify that likeFilter uses forRange without a matcher predicate; it's unnecessary and slows things down
        rangeIndex.forRange("f", false, "f" + Character.MAX_VALUE, false)
    ).thenReturn(bitmapColumnIndex);

    final BitmapColumnIndex retVal = likeFilter.getBitmapColumnIndex(indexSelector);
    Assertions.assertSame(bitmapColumnIndex, retVal, "likeFilter returns the intended bitmapColumnIndex");
  }

  @Test
  public void testExactMatchUsesValueIndex()
  {
    // An implementation test.
    // This test confirms that "like" filters with exact matchers use index lookups.

    final Filter likeFilter = new LikeDimFilter("dim0", "f", null, null, null).toFilter();

    final ColumnIndexSelector indexSelector = Mockito.mock(ColumnIndexSelector.class);
    final ColumnIndexSupplier indexSupplier = Mockito.mock(ColumnIndexSupplier.class);
    final StringValueSetIndexes valueIndex = Mockito.mock(StringValueSetIndexes.class);
    final BitmapColumnIndex bitmapColumnIndex = Mockito.mock(BitmapColumnIndex.class);

    Mockito.when(indexSelector.getIndexSupplier("dim0")).thenReturn(indexSupplier);
    Mockito.when(indexSupplier.as(StringValueSetIndexes.class)).thenReturn(valueIndex);
    Mockito.when(valueIndex.forValue("f")).thenReturn(bitmapColumnIndex);

    final BitmapColumnIndex retVal = likeFilter.getBitmapColumnIndex(indexSelector);
    Assertions.assertSame(bitmapColumnIndex, retVal, "likeFilter returns the intended bitmapColumnIndex");
  }

  @Test
  public void testPatternCompilation()
  {
    assertCompilation("", ":^\\z");
    assertCompilation("a", "a:^a\\z");
    assertCompilation("abc", "abc:^abc\\z");
    assertCompilation("a%", "a:^a");
    assertCompilation("%a", ":a\\z");
    assertCompilation("%a%", ":a");
    assertCompilation("%_a", ":.a\\z");
    assertCompilation("_%a", ":^..*a\\z");
    assertCompilation("_%_a", ":^..*.a\\z");
    assertCompilation("abc%", "abc:^abc");
    assertCompilation("a%b", "a:^a.*b\\z");
    assertCompilation("abc%x", "abc:^abc.*x\\z");
    assertCompilation("abc%xyz", "abc:^abc.*xyz\\z");
    assertCompilation("____", ":^....\\z");
    assertCompilation("%%%%", ":");
    assertCompilation("%a%b%", ":^(?>.*?a)(?>.*?b)");
    assertCompilation("%a%b", ":^(?>.*?a).*b\\z");
    assertCompilation("a%b%c", "a:^a(?>.*?b).*c\\z");
    assertCompilation("%_%_%%__", ":^(?>.*?.)(?>.*?.).*..\\z");
    assertCompilation("%_%a_%bc%_d_", ":^(?>.*?.)(?>.*?a.)(?>.*?bc).*.d.\\z");
    assertCompilation("%1 _ 5%6", ":^(?>.*?1 . 5).*6\\z");
    assertCompilation("é%", "é:^\\x{e9}");
    assertCompilation("%😀%", ":\\x{1f600}");
    assertCompilation(
        "\\%_%a_\\%b\\\\c\\___%_%_d_w%x_y_z",
        "%:^\\x{25}.(?>.*?a.\\x{25}b\\x{5c}c_..)(?>.*?.)(?>.*?.d.w).*x.y.z\\z"
    );
  }

  @Test
  public void testPatternSupplementaryCharacters()
  {
    assertMatch("%😀%", "a😀b", DruidPredicateMatch.TRUE);
    assertMatch("😀%", "😀b", DruidPredicateMatch.TRUE);
    assertMatch("_", "😀", DruidPredicateMatch.TRUE);
    assertMatch("a_c", "a😀c", DruidPredicateMatch.TRUE);
    assertMatch("%😀", "a😁", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternAgreesWithMatches()
  {
    final List<String> patterns = Arrays.asList(
        "", "%", "%%", "a", "a%", "%a", "%a%", "a%b", "a%b%c", "%a%b", "%a%b%", "a%%b", "_", "_%", "%_", "a_%_b",
        "%a_b%", "ab%ab%ab", "%aa%aa", "\\%%\\_", "é%😀", "%😀_"
    );
    final List<String> values = Arrays.asList(
        "", "a", "b", "ab", "abc", "acb", "aab", "abab", "ababab", "aaaa", "a\nb", "ab\n", "\nab", "a\r\nb",
        "%_", "x%_y", "é😀", "éx😀", "a😀b"
    );
    for (final String likePattern : patterns) {
      final LikeDimFilter.LikeMatcher matcher = LikeDimFilter.LikeMatcher.from(likePattern, '\\');
      for (final String value : values) {
        Assertions.assertEquals(
            DruidPredicateMatch.of(matcher.getPattern().matcher(value).find()),
            matcher.matches(value),
            likePattern + " matches " + value
        );
      }
    }
  }

  @Test
  @Timeout(10)
  public void testPatternDoesNotBacktrackCatastrophically()
  {
    final String value = StringUtils.repeat("a", 100_000);
    assertMatch("%a%b", value, DruidPredicateMatch.FALSE);
    assertMatch("%a%a%a%b%", value, DruidPredicateMatch.FALSE);
    assertMatch("a%a%b", value, DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternEmpty()
  {
    assertMatch("", null, DruidPredicateMatch.UNKNOWN);
    assertMatch("", "", DruidPredicateMatch.TRUE);
    assertMatch("", "a", DruidPredicateMatch.FALSE);
    assertMatch("", "This is a test!", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternExactMatch()
  {
    assertMatch("a\nb", "a\nb", DruidPredicateMatch.TRUE);
    assertMatch("a\nb", "a\nc", DruidPredicateMatch.FALSE);
    assertMatch("This is a test", "This is a test", DruidPredicateMatch.TRUE);
    assertMatch("This is a test", "this is a test", DruidPredicateMatch.FALSE);
    assertMatch("This is a test", "This is a tes", DruidPredicateMatch.FALSE);
    assertMatch("This is a test", "his is a test", DruidPredicateMatch.FALSE);
    assertMatch("This \\%is a\\_test", "This %is a_test", DruidPredicateMatch.TRUE);
    assertMatch("This \\%is a\\_test", "This \\%is a_test", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternTrickySuffixes()
  {
    assertMatch("%xyz", "abcxyzxyz", DruidPredicateMatch.TRUE);
    assertMatch("ab%bc", "abc", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternOnlySpecial()
  {
    assertMatch("%", null, DruidPredicateMatch.UNKNOWN);
    assertMatch("%", "", DruidPredicateMatch.TRUE);
    assertMatch("%", "abcxyzxyz", DruidPredicateMatch.TRUE);
    assertMatch("_", null, DruidPredicateMatch.UNKNOWN);
    assertMatch("_", "", DruidPredicateMatch.FALSE);
    assertMatch("_", "a", DruidPredicateMatch.TRUE);
    assertMatch("_", "ab", DruidPredicateMatch.FALSE);
    assertMatch("____", "abc", DruidPredicateMatch.FALSE);
    assertMatch("____", "abcd", DruidPredicateMatch.TRUE);
    assertMatch("____", "abcde", DruidPredicateMatch.FALSE);
    assertMatch("%____", "abcde", DruidPredicateMatch.TRUE);
    assertMatch("%____", "abcd", DruidPredicateMatch.TRUE);
    assertMatch("%____", "abc", DruidPredicateMatch.FALSE);
    assertMatch("__%_%%_", "abc", DruidPredicateMatch.FALSE);
    assertMatch("__%_%%_", "abcd", DruidPredicateMatch.TRUE);
    assertMatch("__%_%%_", "abcdxyz", DruidPredicateMatch.TRUE);
    assertMatch("%__%_%%_%", "abc", DruidPredicateMatch.FALSE);
    assertMatch("%__%_%%_%", "abcd", DruidPredicateMatch.TRUE);
    assertMatch("%__%_%%_%", "abcdxyz", DruidPredicateMatch.TRUE);
  }

  @Test
  public void testPatternTrailingWildcard()
  {
    assertMatch("ab%", "abc", DruidPredicateMatch.TRUE);
    assertMatch("ab%", "ab", DruidPredicateMatch.TRUE);
    assertMatch("ab%", "a", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternLeadingWildcard()
  {
    assertMatch("%yz", "xyz", DruidPredicateMatch.TRUE);
    assertMatch("%yz", "yz", DruidPredicateMatch.TRUE);
    assertMatch("%yz", "z", DruidPredicateMatch.FALSE);
    assertMatch("%yz", "wxyz", DruidPredicateMatch.TRUE);
    assertMatch("%yz", "xyza", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternTrailingAny()
  {
    assertMatch("ab_", "abc", DruidPredicateMatch.TRUE);
    assertMatch("ab_", "ab", DruidPredicateMatch.FALSE);
    assertMatch("ab_", "abcd", DruidPredicateMatch.FALSE);
    assertMatch("ab_", "xabc", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternLeadingAny()
  {
    assertMatch("_yz", "xyz", DruidPredicateMatch.TRUE);
    assertMatch("_yz", "yz", DruidPredicateMatch.FALSE);
    assertMatch("_yz", "wxyz", DruidPredicateMatch.FALSE);
    assertMatch("_yz", "xyza", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternLeadingAndTrailing()
  {
    assertMatch("_jkl_", "jkl", DruidPredicateMatch.FALSE);
    assertMatch("_jkl_", "ijklm", DruidPredicateMatch.TRUE);
    assertMatch("_jkl_", "ijklmn", DruidPredicateMatch.FALSE);
    assertMatch("_jkl_", "hijklm", DruidPredicateMatch.FALSE);
    assertMatch("%jkl%", "jkl", DruidPredicateMatch.TRUE);
    assertMatch("%jkl%", "ijklm", DruidPredicateMatch.TRUE);
    assertMatch("%jkl%", "ijklmn", DruidPredicateMatch.TRUE);
    assertMatch("%jkl%", "hijklm", DruidPredicateMatch.TRUE);
    assertMatch("_jkl%", "jkl", DruidPredicateMatch.FALSE);
    assertMatch("_jkl%", "ijklm", DruidPredicateMatch.TRUE);
    assertMatch("_jkl%", "ijklmn", DruidPredicateMatch.TRUE);
    assertMatch("_jkl%", "hijklm", DruidPredicateMatch.FALSE);
    assertMatch("_jkl%", "hijklmn", DruidPredicateMatch.FALSE);
    assertMatch("%jkl_", "jkl", DruidPredicateMatch.FALSE);
    assertMatch("%jkl_", "ijklm", DruidPredicateMatch.TRUE);
    assertMatch("%jkl_", "ijklmn", DruidPredicateMatch.FALSE);
    assertMatch("%jkl_", "hijklm", DruidPredicateMatch.TRUE);
    assertMatch("%jkl_", "hijklmn", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternSuffixWithManyParts()
  {
    assertMatch("%ba_", "foo bar", DruidPredicateMatch.TRUE);
    assertMatch("%ba_", "foo bar daz", DruidPredicateMatch.FALSE);
    assertMatch("%ba_%", "foo bar baz", DruidPredicateMatch.TRUE);
    assertMatch("a%b_d_", "abcde", DruidPredicateMatch.TRUE);
    assertMatch("a%b_d_", "abcdexyzbcde", DruidPredicateMatch.TRUE);
    assertMatch("%b_d_", "abcde", DruidPredicateMatch.TRUE);
    assertMatch("%b_d_", "abcdexyzbcde", DruidPredicateMatch.TRUE);
    assertMatch("%b_d_", "abcdexyzbcdef", DruidPredicateMatch.FALSE);
    assertMatch("%b_d_", "abcdexyzbcd", DruidPredicateMatch.FALSE);
    assertMatch("%z%_b_d_", "abcdexyzabcde", DruidPredicateMatch.TRUE);
    assertMatch("%z%_b_d_", "abcdexyzbcde", DruidPredicateMatch.FALSE);
    assertMatch("%z%_b_d_", "abcdexybcde", DruidPredicateMatch.FALSE);
    assertMatch("%z%_b_d_", "abcdexbcde", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternNoWildcards()
  {
    assertMatch("a_c_e_", "abcdef", DruidPredicateMatch.TRUE);
    assertMatch("a_c_e_", "abcde", DruidPredicateMatch.FALSE);
    assertMatch("x_c_e_", "abcdef", DruidPredicateMatch.FALSE);
    assertMatch("xa_c_e_", "abcdef", DruidPredicateMatch.FALSE);
    assertMatch("a_c_e_x", "abcde", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternFindsCorrectMiddleMatch()
  {
    assertMatch("%km%z", "akmz", DruidPredicateMatch.TRUE);
    assertMatch("%km%z", "akkmz", DruidPredicateMatch.TRUE);
    assertMatch("%xy%yz", "xyz", DruidPredicateMatch.FALSE);
    assertMatch("%xy%yz", "xyyz", DruidPredicateMatch.TRUE);
    assertMatch("%1 _ 5%6", "1 2 3 1 4 5 6", DruidPredicateMatch.TRUE);
    assertMatch("1 _ 5%6", "1 2 3 1 4 5 6", DruidPredicateMatch.FALSE);
  }

  @Test
  public void testPatternEndAnchorDoesNotMatchTrailingLineTerminator()
  {
    for (final String terminator : Arrays.asList("\n", "\r", "\r\n", "\u0085", "\u2028", "\u2029")) {
      final DruidPredicateMatch oneCharacter = DruidPredicateMatch.of(terminator.length() == 1);
      assertMatch("abc", "abc" + terminator, DruidPredicateMatch.FALSE);
      assertMatch("%abc", "xabc" + terminator, DruidPredicateMatch.FALSE);
      assertMatch("a%c", "abc" + terminator, DruidPredicateMatch.FALSE);
      assertMatch("", terminator, DruidPredicateMatch.FALSE);
      assertMatch("abc_", "abc" + terminator, oneCharacter);
      assertMatch("abc%", "abc" + terminator, DruidPredicateMatch.TRUE);
    }
    assertMatch("%b%", "a\nb\nc", DruidPredicateMatch.TRUE);
    assertMatch("a%c", "a\nb\nc", DruidPredicateMatch.TRUE);
  }

  @Test
  public void testGetDimensionRangeSet_literalPattern()
  {
    final LikeDimFilter filter = new LikeDimFilter("foo", "bar", null, null);
    Assertions.assertEquals(
        ImmutableRangeSet.of(Range.singleton("bar")),
        filter.getDimensionRangeSet("foo")
    );
  }

  @Test
  public void testGetDimensionRangeSet_prefixPattern()
  {
    final LikeDimFilter filter = new LikeDimFilter("foo", "bar%", null, null);
    Assertions.assertEquals(
        ImmutableRangeSet.of(Range.closedOpen("bar", "bas")),
        filter.getDimensionRangeSet("foo")
    );
  }

  @Test
  public void testGetDimensionRangeSet_midPatternWildcard_returnsNull()
  {
    final LikeDimFilter filter = new LikeDimFilter("foo", "bar%baz", null, null);
    Assertions.assertNull(filter.getDimensionRangeSet("foo"));
  }

  @Test
  public void testGetDimensionRangeSet_suffixPattern_returnsNull()
  {
    final LikeDimFilter filter = new LikeDimFilter("foo", "%bar", null, null);
    Assertions.assertNull(filter.getDimensionRangeSet("foo"));
  }

  @Test
  public void testGetDimensionRangeSet_singleWildcard_returnsAll()
  {
    final LikeDimFilter filter = new LikeDimFilter("foo", "%", null, null);
    Assertions.assertEquals(
        ImmutableRangeSet.of(Range.all()),
        filter.getDimensionRangeSet("foo")
    );
  }

  @Test
  public void testGetDimensionRangeSet_otherDimension_returnsNull()
  {
    final LikeDimFilter filter = new LikeDimFilter("foo", "bar%", null, null);
    Assertions.assertNull(filter.getDimensionRangeSet("other"));
  }

  @Test
  public void testGetDimensionRangeSet_withExtractionFn_returnsNull()
  {
    final LikeDimFilter filter = new LikeDimFilter("foo", "bar%", null, new SubstringDimExtractionFn(0, 3));
    Assertions.assertNull(filter.getDimensionRangeSet("foo"));
  }

  @Test
  public void testPrefixRange_singleLowercaseChar()
  {
    Assertions.assertEquals(Range.closedOpen("foo", "fop"), LikeDimFilter.prefixRange("foo"));
  }

  @Test
  public void testPrefixRange_uppercaseCarryStaysWithinAscii()
  {
    Assertions.assertEquals(Range.closedOpen("foZ", "fo["), LikeDimFilter.prefixRange("foZ"));
  }

  @Test
  public void testPrefixRange_trailingMaxValue_carriesPastIt()
  {
    Assertions.assertEquals(
        Range.closedOpen("foo￿", "fop"),
        LikeDimFilter.prefixRange("foo￿")
    );
  }

  @Test
  public void testPrefixRange_allMaxValue_fallsBackToAtLeast()
  {
    Assertions.assertEquals(Range.atLeast("￿￿"), LikeDimFilter.prefixRange("￿￿"));
  }

  @Test
  public void testPrefixRange_empty_throws()
  {
    Assertions.assertThrows(DruidException.class, () -> LikeDimFilter.prefixRange(""));
  }

  @Test
  public void testPrefixRange_enclosesAllPrefixedStrings()
  {
    final Range<String> range = LikeDimFilter.prefixRange("foo");
    Assertions.assertTrue(range.contains("foo"));
    Assertions.assertTrue(range.contains("foo0"));
    Assertions.assertTrue(range.contains("foobar"));
    Assertions.assertTrue(range.contains("foozzz"));
    Assertions.assertFalse(range.contains("fo"));
    Assertions.assertFalse(range.contains("fop"));
    Assertions.assertFalse(range.contains("fox"));
  }

  @Test
  public void testLexicographicSuccessor_basic()
  {
    Assertions.assertEquals("fop", LikeDimFilter.lexicographicSuccessor("foo"));
  }

  @Test
  public void testLexicographicSuccessor_empty_returnsNullChar()
  {
    Assertions.assertEquals("\u0000", LikeDimFilter.lexicographicSuccessor(""));
  }

  @Test
  public void testLexicographicSuccessor_singleMaxValue_returnsNull()
  {
    Assertions.assertNull(LikeDimFilter.lexicographicSuccessor("￿"));
  }

  @Test
  public void testLexicographicSuccessor_trailingMaxValues_truncatedAndCarried()
  {
    Assertions.assertEquals("fop", LikeDimFilter.lexicographicSuccessor("foo￿￿"));
  }

  private void assertCompilation(String pattern, String expected)
  {
    LikeDimFilter.LikeMatcher matcher = LikeDimFilter.LikeMatcher.from(pattern, '\\');
    Assertions.assertEquals(pattern + " => " + expected, matcher.describeCompilation());
  }

  private void assertMatch(String pattern, String value, DruidPredicateMatch expected)
  {
    LikeDimFilter.LikeMatcher matcher = LikeDimFilter.LikeMatcher.from(pattern, '\\');
    Assertions.assertEquals(expected, matcher.matches(value), matcher + " matches " + value);
  }
}
