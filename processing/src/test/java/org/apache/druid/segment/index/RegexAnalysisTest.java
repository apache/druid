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

package org.apache.druid.segment.index;

import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.regex.Pattern;

public class RegexAnalysisTest
{
  @Test
  public void testExactLiteral()
  {
    assertExact("abc", "^abc\\z");
    assertExact("abc", "\\Aabc\\z");
    assertExact("", "^\\z");
    assertExact("x.y", "^x\\.y\\z");
    assertExact("x+y", "^\\Qx+y\\E\\z");
    assertExact("abc\n", "^abc\\n\\z");
    assertExact("\t", "^\\t\\z");
    assertExact("é", "^\\u00e9\\z");
    assertExact("é", "^\\xe9\\z");
    assertExact("abc😀", "^abc😀\\z");
    assertExact("日本", "^日本\\z");
    assertExact("a-b,c", "^a-b,c\\z");
    assertExact("a", "^a{1}\\z");
    assertExact("a", "^a{1,1}\\z");
    assertExact("a", "^\\x{61}\\z");
    assertExact("\uD83D\uDE00", "^\\x{1F600}\\z");
    assertExact("\u00e9", "^\\x{0000e9}\\z");
  }

  @Test
  public void testExactLiteralFlags()
  {
    assertExact("abc", Pattern.compile("^abc\\z", Pattern.DOTALL));
    assertExact("abc", Pattern.compile("^abc\\z", Pattern.UNIX_LINES));
    assertExact("abc", Pattern.compile("^abc\\z", Pattern.UNICODE_CHARACTER_CLASS));
    assertExact("abc", Pattern.compile("^abc\\z", Pattern.UNICODE_CASE));
    assertNotExact(Pattern.compile("^abc\\z", Pattern.CASE_INSENSITIVE));
    assertNotExact(Pattern.compile("^abc\\z", Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE));
    assertNotExact(Pattern.compile("^abc\\z", Pattern.MULTILINE));
    assertNotExact(Pattern.compile("^abc\\z", Pattern.COMMENTS));
    assertNotExact(Pattern.compile("^abc\\z", Pattern.CANON_EQ));
    assertNotExact(Pattern.compile("^abc\\z", Pattern.LITERAL));
  }

  @Test
  public void testNotExactLiteral()
  {
    // $ also matches before a trailing newline
    assertNotExact("^abc$");
    assertNotExact("^abc\\Z");
    // unanchored
    assertNotExact("abc");
    assertNotExact("^abc");
    assertNotExact("abc\\z");
    // quantifiers
    assertNotExact("^ab?c\\z");
    assertNotExact("^abc*\\z");
    assertNotExact("^a{1,2}\\z");
    assertNotExact("^\\Qab\\E*\\z");
    assertNotExact("^a*+\\z");
    assertNotExact("^a*?\\z");
    // non-literal constructs
    assertNotExact("^a.c\\z");
    assertNotExact("^a\\dc\\z");
    assertNotExact("^a[b]c\\z");
    assertNotExact("^(abc)\\z");
    assertNotExact("^(?i)abc\\z");
    assertNotExact("^a|b\\z");
    assertNotExact("^a\\bc\\z");
    assertNotExact("^\\0141\\z");
    assertNotExact("^\\x{D83D}\\z");
    assertNotExact("^\\x{DC00}\\z");
    assertNotExact("^\\uD83D\\uDE00\\z");
    assertNotExact("^\uD83D\\z");
    assertNotExact("^\\Q\uD83D\\E\\z");
    assertNotExact("^a^b\\z");
    assertNotExact("^a\\z\\z");
  }

  @Test
  public void testPrefix()
  {
    assertPrefix("abc", true, "^abc");
    assertPrefix("abc", true, "\\Aabc");
    assertPrefix("abc", true, "^abc.*");
    assertPrefix("abc", true, "^abc.*?");
    assertPrefix("abc", true, "^abcd?");
    assertPrefix("abc", true, "^abc.*x?");
    assertPrefix("/api/v2/", true, "^/api/v2/.*");
    assertPrefix("x.y", true, "^x\\.y");
    assertPrefix("日", true, "^日");
    assertPrefix("abc", true, Pattern.compile("^abc.*", Pattern.DOTALL));

    // more of the pattern must still be checked
    assertPrefix("abc", false, "^abc$");
    assertPrefix("abc", false, "^abc.");
    assertPrefix("abc", false, "^abc.+");
    assertPrefix("abc", false, "^abc.*\\.json\\z");
    assertPrefix("a", false, "^ab+c");
    assertPrefix("ab", false, "^abc*d");
    assertPrefix("ab", false, "^ab\\d");
  }

  @Test
  public void testNoPrefix()
  {
    assertNoPrefix("abc");
    assertNoPrefix(".*abc");
    assertNoPrefix("^");
    assertNoPrefix("^.*abc");
    assertNoPrefix("^a?bc");
    assertNoPrefix("^a*");
    assertNoPrefix("^[a]bc");
    assertNoPrefix("^(abc)");
    assertNoPrefix(Pattern.compile("^abc", Pattern.CASE_INSENSITIVE));
    assertNoPrefix(Pattern.compile("^abc", Pattern.MULTILINE));
  }

  @Test
  public void testContains()
  {
    assertContains("abc", "abc");
    assertContains("abc", ".*abc.*");
    assertContains("abc", ".*abc");
    assertContains("abc", "abc.*?");
    assertContains("abc", "x?abc");
    assertContains("abc", ".*?abc.*");
    assertContains("", ".*");
    assertContains("", "");
    assertContains("x.y", "x\\.y");
    assertContains("timeout", ".*timeout.*");
    assertContains("😀", ".*😀");
    assertContains("abc", Pattern.compile(".*abc.*", Pattern.DOTALL));
    assertContains("a+b", Pattern.compile("a+b", Pattern.LITERAL));
    assertContains("^a.*$", Pattern.compile("^a.*$", Pattern.LITERAL));
    assertContains("a+b", Pattern.compile("a+b", Pattern.LITERAL | Pattern.DOTALL));
    assertContains("", Pattern.compile("", Pattern.LITERAL));
    assertRequired(Collections.emptyList(), Pattern.compile("", Pattern.LITERAL));
    assertRequired(Collections.singletonList("a+b"), Pattern.compile("a+b", Pattern.LITERAL));
  }

  @Test
  public void testNotContains()
  {
    // anchored
    assertNotContains("^.*abc");
    assertNotContains("abc$");
    assertNotContains("abc\\z");
    assertNotContains("^abc");
    assertNotContains("^abc\\z");
    // more than a single literal run
    assertNotContains("a.c");
    assertNotContains(".+abc");
    assertNotContains("abc.*def");
    assertNotContains("ab+c");
    assertNotContains("a|b");
    assertNotContains("a\\dc");
    // flags
    assertNotContains(Pattern.compile("abc", Pattern.CASE_INSENSITIVE));
    assertNotContains(Pattern.compile("abc", Pattern.LITERAL | Pattern.CASE_INSENSITIVE));
    assertNotContains(Pattern.compile("a\uD83D", Pattern.LITERAL));
  }

  @Test
  public void testContainsIgnoreCase()
  {
    final int flags = Pattern.LITERAL | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE;
    for (Pattern pattern : new Pattern[]{
        Pattern.compile("aBc", flags),
        Pattern.compile("aBc", flags | Pattern.DOTALL),
        Pattern.compile("aBc", Pattern.LITERAL | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CHARACTER_CLASS)
    }) {
      final RegexAnalysis analysis = RegexAnalysis.analyze(pattern);
      Assertions.assertEquals("aBc", analysis.getContainsIgnoreCaseMatch(), pattern.toString());
      Assertions.assertNull(analysis.getContainsMatch());
      Assertions.assertNull(analysis.getExactMatch());
      Assertions.assertNull(analysis.getRequiredPrefix());
      Assertions.assertEquals(Collections.emptyList(), analysis.getRequiredLiterals());
    }
    Assertions.assertEquals("", RegexAnalysis.analyze(Pattern.compile("", flags)).getContainsIgnoreCaseMatch());
    Assertions.assertEquals("é😀", RegexAnalysis.analyze(Pattern.compile("é😀", flags)).getContainsIgnoreCaseMatch());
  }

  @Test
  public void testNotContainsIgnoreCase()
  {
    for (Pattern pattern : new Pattern[]{
        Pattern.compile("abc"),
        Pattern.compile("abc", Pattern.LITERAL),
        Pattern.compile("abc", Pattern.LITERAL | Pattern.CASE_INSENSITIVE),
        Pattern.compile("abc", Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE),
        Pattern.compile("(?iu)abc"),
        Pattern.compile("abc", Pattern.LITERAL | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE | Pattern.COMMENTS),
        Pattern.compile("a\uD83D", Pattern.LITERAL | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE)
    }) {
      Assertions.assertNull(RegexAnalysis.analyze(pattern).getContainsIgnoreCaseMatch(), pattern.toString());
    }
  }

  @Test
  public void testParseGroups()
  {
    final RegexAnalysis.Atom a = RegexAnalysis.Atom.of(RegexAnalysis.AtomKind.LITERAL, 'a');
    final RegexAnalysis.Atom b = RegexAnalysis.Atom.of(RegexAnalysis.AtomKind.LITERAL, 'b');
    final RegexAnalysis.Atom c = RegexAnalysis.Atom.of(RegexAnalysis.AtomKind.LITERAL, 'c');
    Assertions.assertEquals(
        Arrays.asList(
            RegexAnalysis.Atom.group(Collections.singletonList(Arrays.asList(a, b)))
                              .withRepeat(1, RegexAnalysis.Parser.UNBOUNDED),
            c
        ),
        RegexAnalysis.Parser.parse("(?:ab)+c")
    );
    Assertions.assertEquals(
        Collections.singletonList(
            RegexAnalysis.Atom.group(Arrays.asList(Collections.singletonList(a), Collections.singletonList(b)))
        ),
        RegexAnalysis.Parser.parse("(a|b)")
    );
    Assertions.assertEquals(
        Collections.singletonList(RegexAnalysis.Atom.group(Collections.singletonList(Collections.emptyList()))),
        RegexAnalysis.Parser.parse("(?>)")
    );
    Assertions.assertNull(RegexAnalysis.Parser.parse("(a"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("a)"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("a|b"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("a(?=b)"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("a(?!b)"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("(?<=a)b"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("(?<name>a)"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("(?i)a"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("(?s:a)"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("(a)\\1"));
  }

  @Test
  public void testParseBracedHex()
  {
    Assertions.assertEquals(
        Collections.singletonList(RegexAnalysis.Atom.of(RegexAnalysis.AtomKind.LITERAL, 0x1F600)),
        RegexAnalysis.Parser.parse("\\x{1F600}")
    );
    // values Pattern itself would reject
    Assertions.assertNull(RegexAnalysis.Parser.parse("\\x{110000}"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("\\x{FFFFFFFF}"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("\\x{123456789}"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("\\x{}"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("\\x{12"));
    Assertions.assertNull(RegexAnalysis.Parser.parse("\\x{1G}"));
  }

  @Test
  public void testLikePatterns()
  {
    // regexes as produced by LikeDimFilter.LikeMatcher
    assertPrefix("abc", true, Pattern.compile("^abc", Pattern.DOTALL));
    assertPrefix("é", true, Pattern.compile("^\\x{e9}", Pattern.DOTALL));
    assertContains("abc", Pattern.compile("abc", Pattern.DOTALL));
    assertContains("😀", Pattern.compile("\\x{1f600}", Pattern.DOTALL));
    assertContains("", Pattern.compile("", Pattern.DOTALL));
    assertPrefix("a", false, Pattern.compile("^a(?>.*?b).*c\\z", Pattern.DOTALL));
    assertRequired(Arrays.asList("b", "c"), Pattern.compile("^a(?>.*?b).*c\\z", Pattern.DOTALL));
    assertRequired(Arrays.asList("a", "b"), Pattern.compile("^(?>.*?a)(?>.*?b)", Pattern.DOTALL));
    assertRequired(Collections.singletonList("abc"), Pattern.compile("abc\\z", Pattern.DOTALL));
  }

  @Test
  public void testRequiredLiterals()
  {
    assertRequired(Arrays.asList("timeout/", ".json"), "timeout/\\d+\\.json");
    assertRequired(Arrays.asList("conn", "refused"), "conn.*refused");
    assertRequired(Arrays.asList("ab", "c"), "ab+c");
    assertRequired(Arrays.asList("a", "c"), "ab?c");
    assertRequired(Arrays.asList("abc", "x"), "(?:abc)+x");
    assertRequired(Arrays.asList("foo", "bar"), "(?>.*?foo)bar");
    assertRequired(Arrays.asList("abc", "x"), "abc(?:x)");
    assertRequired(Collections.singletonList("c"), "(a|b)c");
    assertRequired(Collections.singletonList("d"), "(abc)?d");
    assertRequired(Collections.singletonList("d"), "(abc)*d");
    assertRequired(Arrays.asList("a", "c"), "a.c");
    assertRequired(Collections.emptyList(), "[a-z]+");
    assertRequired(Collections.emptyList(), "\\d+");
    assertRequired(Collections.emptyList(), "a|b");
    assertRequired(Collections.emptyList(), "a(?=b)");
    assertRequired(Collections.emptyList(), Pattern.compile("conn.*refused", Pattern.CASE_INSENSITIVE));
  }

  @Test
  public void testCharacterClassesAreSingleCharacters()
  {
    assertRequired(Arrays.asList("PUT /index.html HTTP/1.", "\" 404"), "PUT /index\\.html HTTP/1\\.[01]\" 404");
    assertRequired(Arrays.asList("a", "e"), "a[bcd]e");
    assertRequired(Arrays.asList("a", "e"), "a[^bcd]e");
    assertRequired(Arrays.asList("a", "e"), "a[b[cd]]e");
    assertRequired(Arrays.asList("a", "e"), "a[a-z&&[^x]]e");
    assertRequired(Arrays.asList("a", "e"), "a[\\]]e");
    assertRequired(Arrays.asList("a", "e"), "a[\\[]e");
    assertRequired(Arrays.asList("a", "e"), "a[\\p{L}]e");
    assertRequired(Arrays.asList("a", "e"), "a[(|)]e");
    assertRequired(Arrays.asList("a", "e"), "a[0-9]{2,3}e");
    assertRequired(Collections.singletonList("e"), "a?[x]*e");
    assertPrefix("abc", false, "^abc[0-9]+x");
    assertContains("abc", "[xy]*abc[z]?");
    assertNotContains("[xy]abc");
    assertNotExact("^a[b]c\\z");
    assertRequired(Collections.emptyList(), "a[\\Qx\\E]e");
  }

  @Test
  public void testControlEscapeInCharacterClassIsUnsupported()
  {
    // \c] and \c[ are control characters, so the bracket does not open or close a class
    assertNotContains("[\\c]?abc[\\c[x]]?");
    assertRequired(Collections.emptyList(), "[\\c]?abc[\\c[x]]?");
    assertRequired(Collections.emptyList(), "[\\c]abc[\\c[x]]");
    assertNoPrefix("^abc[\\c]?def[\\c[x]]?");
    assertRequired(Collections.emptyList(), "^abc[\\c]?def[\\c[x]]?");
    assertRequired(Collections.emptyList(), "a[\\cA]e");
  }

  @Test
  public void testRequiredLiteralsExcludePrefix()
  {
    final RegexAnalysis analysis = RegexAnalysis.analyze(Pattern.compile("^first(?>.*?mid).*last\\z", Pattern.DOTALL));
    Assertions.assertEquals("first", analysis.getRequiredPrefix());
    Assertions.assertNull(analysis.getPrefixMatch());
    Assertions.assertNull(analysis.getContainsMatch());
    Assertions.assertEquals(Arrays.asList("mid", "last"), analysis.getRequiredLiterals());
  }

  @Test
  public void testOptionalGroupsDoNotPreventEquivalence()
  {
    assertPrefix("abc", true, "^abc(?:x|y)?");
    assertPrefix("abc", true, "^abc(?>xyz)*");
    assertPrefix("abc", false, "^abc(?:x)");
    assertContains("abc", "abc(?:x)?");
    assertContains("abc", "(?:x|y)*abc");
    assertNotContains("abc(?:x)");
    assertNotContains("(abc)");
  }

  @Test
  public void testExactMatchIsAlsoRequiredPrefix()
  {
    final RegexAnalysis analysis = RegexAnalysis.analyze(Pattern.compile("^abc\\z"));
    Assertions.assertEquals("abc", analysis.getExactMatch());
    Assertions.assertEquals("abc", analysis.getRequiredPrefix());
    Assertions.assertNull(analysis.getPrefixMatch());
  }

  @Test
  public void testParserQuotedQuantifierAppliesToLastChar()
  {
    Assertions.assertEquals(
        Arrays.asList(
            RegexAnalysis.Atom.of(RegexAnalysis.AtomKind.LITERAL, 'a'),
            RegexAnalysis.Atom.of(RegexAnalysis.AtomKind.LITERAL, 'b')
                                .withRepeat(0, RegexAnalysis.Parser.UNBOUNDED)
        ),
        RegexAnalysis.Parser.parse("\\Qab\\E*")
    );
  }

  @Test
  public void testQuantifierAfterEmptyQuote()
  {
    // Java removes \Q\E before parsing, so the quantifier applies to the already-quantified a{1}
    Assertions.assertNull(RegexAnalysis.Parser.parse("ba{1}\\Q\\E?"));
    assertNotContains("b{1}\\Q\\E?");
    assertNotContains("ba{1}\\Q\\E?");
    assertNotContains("ba{1}\\Q\\E{0}");
    assertNoPrefix("^ba{1}\\Q\\E?");
  }

  private static void assertExact(String expected, String regex)
  {
    assertExact(expected, Pattern.compile(regex));
  }

  private static void assertExact(String expected, Pattern pattern)
  {
    Assertions.assertEquals(expected, RegexAnalysis.analyze(pattern).getExactMatch(), pattern.toString());
  }

  private static void assertPrefix(String expectedPrefix, boolean expectedPrefixOnly, String regex)
  {
    assertPrefix(expectedPrefix, expectedPrefixOnly, Pattern.compile(regex));
  }

  private static void assertPrefix(String expectedPrefix, boolean expectedPrefixOnly, Pattern pattern)
  {
    final RegexAnalysis analysis = RegexAnalysis.analyze(pattern);
    Assertions.assertNull(analysis.getExactMatch(), pattern.toString());
    Assertions.assertEquals(expectedPrefix, analysis.getRequiredPrefix(), pattern.toString());
    Assertions.assertEquals(expectedPrefixOnly ? expectedPrefix : null, analysis.getPrefixMatch(), pattern.toString());
  }

  private static void assertNoPrefix(String regex)
  {
    assertNoPrefix(Pattern.compile(regex));
  }

  private static void assertNoPrefix(Pattern pattern)
  {
    final RegexAnalysis analysis = RegexAnalysis.analyze(pattern);
    Assertions.assertNull(analysis.getRequiredPrefix(), pattern.toString());
    Assertions.assertNull(analysis.getPrefixMatch(), pattern.toString());
  }

  private static void assertRequired(List<String> expected, String regex)
  {
    assertRequired(expected, Pattern.compile(regex));
  }

  private static void assertRequired(List<String> expected, Pattern pattern)
  {
    Assertions.assertEquals(expected, RegexAnalysis.analyze(pattern).getRequiredLiterals(), pattern.toString());
  }

  private static void assertContains(String expected, String regex)
  {
    assertContains(expected, Pattern.compile(regex));
  }

  private static void assertContains(String expected, Pattern pattern)
  {
    Assertions.assertEquals(expected, RegexAnalysis.analyze(pattern).getContainsMatch(), pattern.toString());
  }

  private static void assertNotContains(String regex)
  {
    assertNotContains(Pattern.compile(regex));
  }

  private static void assertNotContains(Pattern pattern)
  {
    Assertions.assertNull(RegexAnalysis.analyze(pattern).getContainsMatch(), pattern.toString());
  }

  private static void assertNotExact(String regex)
  {
    assertNotExact(Pattern.compile(regex));
  }

  private static void assertNotExact(Pattern pattern)
  {
    Assertions.assertNull(RegexAnalysis.analyze(pattern).getExactMatch(), pattern.toString());
  }
}
