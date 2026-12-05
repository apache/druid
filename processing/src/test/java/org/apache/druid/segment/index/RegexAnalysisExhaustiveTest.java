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

import org.apache.druid.java.util.common.StringUtils;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Assumptions;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Set;
import java.util.regex.Pattern;
import java.util.regex.PatternSyntaxException;

/**
 * Checks every claim {@link RegexAnalysis} makes against {@link java.util.regex.Matcher#find()}, for every pattern
 * built from a small set of tokens up to a fixed length, over every string up to a fixed length from a small
 * alphabet. Small-scope exhaustive testing finds parser bugs that hand-picked cases miss. It also checks the overlaps
 * between facts that {@link RegexAnalysis} documents.
 *
 * The test covers only patterns its tokens can build. Every construct the analysis accepts needs tokens here,
 * including fragments that split the construct wherever Java's grammar allows.
 *
 * The fast tier runs by default. The extended tier runs with {@code -Ddruid.regexAnalysis.exhaustive=true}, and
 * {@code -Ddruid.regexAnalysis.exhaustive.maxTokens} sets its pattern length (default 4; each step multiplies the run
 * time by about 38).
 */
public class RegexAnalysisExhaustiveTest
{
  private static final int MAX_FAILURES = 20;

  private static final List<String> FAST_TOKENS = List.of(
      "a", "b", ".", "\\.", "\\n", "^", "$", "\\z",
      "*", "+", "?", "{1}", "{1,2}",
      "(", "(?:", "(?>", ")", "|",
      "[ab]", "[^a]", "\\Qa.\\E", "\\Q\\E"
  );

  /**
   * Includes fragments such as {@code [\c]}, whose class ends where a later token closes it, so the analysis must find
   * the same class boundaries as {@link Pattern}.
   */
  private static final List<String> EXTENDED_TOKENS = List.of(
      "a", "b", ".", "\\.", "\\n", "\n", "^", "$", "\\z", "\\A",
      "*", "+", "?", "{1,2}", "{0}", "{2}",
      "(", "(?:", "(?>", "(?=", ")", "|",
      "[ab]", "[^a]", "[a[b]]", "[a&&[^b]]", "[\\]]", "\\w", "\\x61", "\\x{62}", "\\u002e",
      "\\Qa.\\E", "\\Q*", "\\E", "\\ca", "[\\c]", "[\\c[b]]", "😀"
  );

  @Test
  public void testFast()
  {
    run(FAST_TOKENS, 4, "ab.\n", 3, new int[]{0, Pattern.DOTALL});
  }

  @Test
  public void testExtended()
  {
    Assumptions.assumeTrue(Boolean.getBoolean("druid.regexAnalysis.exhaustive"));
    run(
        EXTENDED_TOKENS,
        Integer.getInteger("druid.regexAnalysis.exhaustive.maxTokens", 4),
        "ab.\n",
        4,
        new int[]{0, Pattern.DOTALL, Pattern.MULTILINE, Pattern.CASE_INSENSITIVE, Pattern.UNIX_LINES}
    );
  }

  private static void run(
      final List<String> tokens,
      final int maxTokens,
      final String alphabet,
      final int maxStringLength,
      final int[] flagSets
  )
  {
    final List<String> strings = allStrings(alphabet, maxStringLength);
    final List<String> failures = new ArrayList<>();
    final int[] checked = new int[2];
    enumerate(tokens, maxTokens, new StringBuilder(), 0, regex -> {
      for (final int flags : flagSets) {
        if (failures.size() >= MAX_FAILURES) {
          return;
        }
        final Pattern pattern;
        try {
          pattern = Pattern.compile(regex, flags);
        }
        catch (PatternSyntaxException e) {
          return;
        }
        checked[0]++;
        if (check(pattern, strings, failures)) {
          checked[1]++;
        }
      }
    });
    final String summary = "compiled " + checked[0] + " patterns, " + checked[1] + " with claims";
    Assertions.assertEquals(List.of(), failures, summary);
    // guards against a harness change that silently stops exercising the analysis
    Assertions.assertTrue(checked[1] > 1000, summary);
  }

  private interface PatternConsumer
  {
    void accept(String regex);
  }

  private static void enumerate(
      final List<String> tokens,
      final int maxTokens,
      final StringBuilder prefix,
      final int depth,
      final PatternConsumer consumer
  )
  {
    consumer.accept(prefix.toString());
    if (depth == maxTokens) {
      return;
    }
    for (final String token : tokens) {
      final int length = prefix.length();
      prefix.append(token);
      enumerate(tokens, maxTokens, prefix, depth + 1, consumer);
      prefix.setLength(length);
    }
  }

  /**
   * Returns whether the analysis made any claim about the pattern.
   */
  private static boolean check(final Pattern pattern, final List<String> baseStrings, final List<String> failures)
  {
    final RegexAnalysis analysis = RegexAnalysis.analyze(pattern);
    final String exact = analysis.getExactMatch();
    final String prefixMatch = analysis.getPrefixMatch();
    final String contains = analysis.getContainsMatch();
    final String prefix = analysis.getRequiredPrefix();
    final List<String> required = analysis.getRequiredLiterals();
    if (exact == null && prefix == null && contains == null && required.isEmpty()) {
      return false;
    }
    checkOverlaps(pattern, analysis, failures);

    final Set<String> strings = new LinkedHashSet<>(baseStrings);
    for (final String literal : new String[]{exact, prefix, contains}) {
      addAround(strings, literal);
    }
    for (final String literal : required) {
      addAround(strings, literal);
    }
    if (required.size() > 1) {
      addAround(strings, String.join("", required));
      addAround(strings, (prefix == null ? "" : prefix) + String.join("a", required));
    }

    for (final String s : strings) {
      final boolean found = pattern.matcher(s).find();
      if (exact != null && found != s.equals(exact)) {
        fail(failures, pattern, s, found, "exact[" + exact + "]");
      }
      if (prefix != null && found && !s.startsWith(prefix)) {
        fail(failures, pattern, s, found, "prefix[" + prefix + "]");
      }
      if (prefixMatch != null && !found && s.startsWith(prefixMatch)) {
        fail(failures, pattern, s, found, "prefixMatch[" + prefixMatch + "]");
      }
      if (contains != null && found != s.contains(contains)) {
        fail(failures, pattern, s, found, "contains[" + contains + "]");
      }
      if (found) {
        for (final String literal : required) {
          if (!s.contains(literal)) {
            fail(failures, pattern, s, found, "required" + required);
          }
        }
      }
    }
    return true;
  }

  /**
   * Checks the overlaps between facts that {@link RegexAnalysis} documents, which hold regardless of the input.
   */
  private static void checkOverlaps(final Pattern pattern, final RegexAnalysis analysis, final List<String> failures)
  {
    final String exact = analysis.getExactMatch();
    final String prefixMatch = analysis.getPrefixMatch();
    final String contains = analysis.getContainsMatch();
    final String prefix = analysis.getRequiredPrefix();
    final List<String> required = analysis.getRequiredLiterals();
    final List<String> problems = new ArrayList<>();
    if (exact != null && !exact.equals(prefix)) {
      problems.add("exact match is not the required prefix");
    }
    if (prefixMatch != null && !prefixMatch.equals(prefix)) {
      problems.add("prefix match is not the required prefix");
    }
    if (contains != null && !contains.isEmpty() && !required.contains(contains)) {
      problems.add("contains match is not a required literal");
    }
    if (required.contains("")) {
      problems.add("empty required literal");
    }
    for (final String problem : problems) {
      if (failures.size() < MAX_FAILURES) {
        failures.add("pattern[" + escape(pattern.pattern()) + "] flags[" + pattern.flags() + "] " + problem);
      }
    }
  }

  private static void addAround(final Set<String> strings, final String literal)
  {
    if (literal == null) {
      return;
    }
    for (final String before : new String[]{"", "a", "b", "\n", "ab"}) {
      for (final String after : new String[]{"", "a", "b", "\n", "ba"}) {
        strings.add(before + literal + after);
      }
    }
    strings.add(literal + literal);
    if (!literal.isEmpty()) {
      strings.add(literal.substring(1));
      strings.add(literal.substring(0, literal.length() - 1));
    }
  }

  private static void fail(
      final List<String> failures,
      final Pattern pattern,
      final String s,
      final boolean found,
      final String claim
  )
  {
    if (failures.size() < MAX_FAILURES) {
      failures.add(
          "pattern[" + escape(pattern.pattern()) + "] flags[" + pattern.flags() + "] claim " + escape(claim)
          + " but find(\"" + escape(s) + "\")=" + found
      );
    }
  }

  private static String escape(final String s)
  {
    return StringUtils.replace(s, "\n", "\\n");
  }

  private static List<String> allStrings(final String alphabet, final int maxLength)
  {
    final List<String> out = new ArrayList<>();
    out.add("");
    int start = 0;
    for (int length = 1; length <= maxLength; length++) {
      final int end = out.size();
      for (int i = start; i < end; i++) {
        for (int j = 0; j < alphabet.length(); j++) {
          out.add(out.get(i) + alphabet.charAt(j));
        }
      }
      start = end;
    }
    return out;
  }
}
