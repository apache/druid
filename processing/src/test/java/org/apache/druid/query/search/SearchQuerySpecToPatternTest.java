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

package org.apache.druid.query.search;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/**
 * Every {@link SearchQuerySpec} that overrides {@link SearchQuerySpec#toPattern()} needs an equivalence check here.
 */
public class SearchQuerySpecToPatternTest
{
  /**
   * Strings with unusual case mappings (multi-character folds, characters that case-map into ASCII, title case, final
   * sigma, dotted and dotless i, supplementary characters with case), plus regex metacharacters and a line break.
   */
  private static final List<String> STRINGS = Arrays.asList(
      "",
      "a",
      "A",
      "abc",
      "ABC",
      "aBc",
      "xabcx",
      "ß",
      "SS",
      "ss",
      "ẞ",
      "K",
      "k",
      "\u212A",
      "ſ",
      "s",
      "S",
      "İ",
      "ı",
      "i",
      "I",
      "Σ",
      "σ",
      "ς",
      "Ǆ",
      "ǅ",
      "ǆ",
      "ﬀ",
      "ff",
      "é",
      "É",
      "𐐀",
      "𐐨",
      "😀",
      "a.b",
      "a+b",
      "^a$",
      "\\Q\\E",
      "line\nbreak"
  );

  @Test
  public void testContainsCaseSensitive()
  {
    final List<String> mismatches = new ArrayList<>();
    for (final String needle : STRINGS) {
      for (final String value : STRINGS) {
        for (final String haystack : Arrays.asList(value, "x" + value + "y", value + value)) {
          checkEquivalent(new ContainsSearchQuerySpec(needle, true), haystack, mismatches);
        }
      }
    }
    Assertions.assertEquals(List.of(), mismatches);
  }

  @Test
  public void testContainsCaseInsensitive()
  {
    final List<String> mismatches = new ArrayList<>();
    for (final String needle : STRINGS) {
      for (final String value : STRINGS) {
        for (final String haystack : Arrays.asList(value, "x" + value + "y", value + value)) {
          checkEquivalent(new ContainsSearchQuerySpec(needle, false), haystack, mismatches);
        }
      }
    }
    Assertions.assertEquals(List.of(), mismatches);
  }

  @Test
  public void testContainsCaseInsensitiveEveryCodePoint()
  {
    final List<String> mismatches = new ArrayList<>();
    for (int c = 0; c <= Character.MAX_CODE_POINT; c++) {
      if (c >= Character.MIN_SURROGATE && c <= Character.MAX_SURROGATE) {
        continue;
      }
      final String s = new String(Character.toChars(c));
      for (final int mapped : new int[]{
          Character.toUpperCase(c),
          Character.toLowerCase(c),
          Character.toTitleCase(c),
          Character.toLowerCase(Character.toUpperCase(c)),
          Character.toUpperCase(Character.toLowerCase(c))
      }) {
        final String other = new String(Character.toChars(mapped));
        checkEquivalent(new ContainsSearchQuerySpec(s, false), other, mismatches);
        if (mapped != c) {
          checkEquivalent(new ContainsSearchQuerySpec(other, false), s, mismatches);
        }
      }
    }
    Assertions.assertEquals(List.of(), mismatches);
  }

  @Test
  public void testInsensitiveContains()
  {
    Assertions.assertEquals(
        new ContainsSearchQuerySpec("aBc", false).toPattern().flags(),
        new InsensitiveContainsSearchQuerySpec("aBc").toPattern().flags()
    );
  }

  @Test
  public void testNullValue()
  {
    Assertions.assertNull(new ContainsSearchQuerySpec(null, true).toPattern());
    Assertions.assertNull(new ContainsSearchQuerySpec(null, false).toPattern());
  }

  @Test
  public void testUnpairedSurrogateValue()
  {
    // accept matches half of a surrogate pair, which no pattern does
    for (final String needle : Arrays.asList("\uD83D", "\uDE00", "a\uD83D", "\uDE00\uD83D")) {
      Assertions.assertNull(new ContainsSearchQuerySpec(needle, true).toPattern(), needle);
      Assertions.assertNull(new ContainsSearchQuerySpec(needle, false).toPattern(), needle);
    }
    Assertions.assertTrue(new ContainsSearchQuerySpec("\uD83D", true).accept("😀"));
    Assertions.assertNotNull(new ContainsSearchQuerySpec("😀", true).toPattern());
  }

  @Test
  public void testRegex()
  {
    final RegexSearchQuerySpec spec = new RegexSearchQuerySpec("^a.c");
    Assertions.assertEquals("^a.c", spec.toPattern().pattern());
    for (final String value : Arrays.asList("abc", "aXcd", "xabc", "ac", "a\nc")) {
      Assertions.assertEquals(spec.accept(value), spec.toPattern().matcher(value).find(), value);
    }
  }

  @Test
  public void testUnsupportedSpecs()
  {
    Assertions.assertNull(new FragmentSearchQuerySpec(Arrays.asList("a", "b")).toPattern());
    Assertions.assertNull(new AllSearchQuerySpec().toPattern());
  }

  private static void checkEquivalent(ContainsSearchQuerySpec spec, String value, List<String> mismatches)
  {
    final boolean accepted = spec.accept(value);
    final boolean found = spec.toPattern().matcher(value).find();
    if (accepted != found) {
      mismatches.add(
          "needle[" + escape(spec.getValue()) + "] caseSensitive[" + spec.isCaseSensitive() + "] value[" + escape(value)
          + "] accept=" + accepted + " find=" + found
      );
    }
  }

  private static String escape(String s)
  {
    final StringBuilder sb = new StringBuilder();
    s.codePoints().forEach(cp -> {
      if (cp >= 0x20 && cp < 0x7f) {
        sb.appendCodePoint(cp);
      } else {
        sb.append("U+").append(Integer.toHexString(cp));
      }
    });
    return sb.toString();
  }
}
