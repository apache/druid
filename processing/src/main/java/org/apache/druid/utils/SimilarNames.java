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

package org.apache.druid.utils;

import com.google.common.base.Splitter;
import org.apache.commons.text.similarity.LevenshteinDistance;
import org.apache.druid.java.util.common.StringUtils;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;

/**
 * Finds names similar to a name that is not known, to suggest them in an error message, such as
 * {@code Unknown function [JSON_PARSE]. Did you mean [PARSE_JSON]?}.
 */
public final class SimilarNames
{
  private SimilarNames()
  {
  }

  /**
   * Returns up to {@code limit} names from {@code candidates} that are similar to {@code name}, most similar first.
   * Follows the typo correction of ClickHouse's {@code NamePrompter}, which comes from Clang's
   * {@code SimpleTypoCorrector}: a candidate is similar when its case-insensitive Levenshtein distance from
   * {@code name} is at most one edit per three characters of {@code name}. Closer candidates come first, and
   * candidates at the same distance are sorted by name.
   */
  public static List<String> find(final String name, final Collection<String> candidates, final int limit)
  {
    return byDistance(name, candidates).stream().limit(limit).toList();
  }

  /**
   * Like {@link #find(String, Collection, int)}, but also finds the candidates that have the same words as
   * {@code name} in a different order, where words are separated by {@code wordSeparator}. For example, with
   * {@code _} as the separator, {@code PARSE_JSON} is similar to {@code JSON_PARSE}, although their Levenshtein
   * distance is large. Only names with more than one word match this way. These candidates come first, sorted by name,
   * followed by the candidates found by distance.
   */
  public static List<String> find(
      final String name,
      final Collection<String> candidates,
      final int limit,
      final char wordSeparator
  )
  {
    final List<String> words = splitAndSort(name, wordSeparator);
    final List<String> result = new ArrayList<>();
    if (words.size() > 1) {
      candidates.stream()
                .filter(candidate -> !candidate.equalsIgnoreCase(name)
                                     && words.equals(splitAndSort(candidate, wordSeparator)))
                .sorted()
                .forEach(result::add);
    }
    for (String candidate : byDistance(name, candidates)) {
      if (!result.contains(candidate)) {
        result.add(candidate);
      }
    }
    return result.stream().limit(limit).toList();
  }

  private static List<String> byDistance(final String name, final Collection<String> candidates)
  {
    final int mistakeFactor = (name.length() + 2) / 3;
    // The distance is -1 when it exceeds the mistake factor.
    final LevenshteinDistance levenshteinDistance = new LevenshteinDistance(mistakeFactor);
    final String lowerCaseName = StringUtils.toLowerCase(name);

    return candidates.stream()
                     // The length difference is a lower bound of the distance: skip names that cannot be close enough.
                     .filter(candidate -> {
                       final int lengthDifference = Math.abs(name.length() - candidate.length());
                       return lengthDifference <= mistakeFactor
                              && (lengthDifference == 0 || name.length() / lengthDifference >= 3);
                     })
                     .map(candidate -> new Match(
                         candidate,
                         levenshteinDistance.apply(lowerCaseName, StringUtils.toLowerCase(candidate))
                     ))
                     .filter(match -> match.distance() >= 0)
                     .sorted(Comparator.comparingInt(Match::distance).thenComparing(Match::name))
                     .map(Match::name)
                     .toList();
  }

  private static List<String> splitAndSort(final String name, final char wordSeparator)
  {
    return Splitter.on(wordSeparator)
                   .omitEmptyStrings()
                   .splitToStream(StringUtils.toLowerCase(name))
                   .sorted()
                   .toList();
  }

  private record Match(String name, int distance)
  {
  }
}
