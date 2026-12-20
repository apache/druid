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

import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.collections.bitmap.MutableBitmap;
import org.apache.druid.collections.bitmap.RoaringBitmapFactory;
import org.apache.druid.java.util.common.ByteBufferUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.DefaultBitmapResultFactory;
import org.apache.druid.query.filter.ColumnIndexSelector;
import org.apache.druid.query.filter.DruidPredicateMatch;
import org.apache.druid.query.filter.LikeDimFilter;
import org.apache.druid.segment.column.ColumnCapabilities;
import org.apache.druid.segment.column.ColumnHolder;
import org.apache.druid.segment.column.ColumnIndexSupplier;
import org.apache.druid.segment.data.GenericIndexed;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.index.BitmapColumnIndex;
import org.apache.druid.segment.serde.StringUtf8ColumnIndexSupplier;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.roaringbitmap.IntIterator;

import javax.annotation.Nullable;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * Checks {@link LikeDimFilter.LikeMatcher#matches}, {@link LikeDimFilter.LikeMatcher#getPattern} and the bitmap index
 * of {@link LikeFilter} against {@link #sqlLike}, for every LIKE pattern built from a small set of tokens up to a
 * fixed length, over every short string from a small alphabet.
 * <p>
 * Every kind of character that {@link LikeDimFilter.LikeMatcher} translates differently needs a token in one of these
 * tests.
 */
public class LikeFilterExhaustiveTest
{
  private static final String DIMENSION = "dim";
  private static final BitmapFactory BITMAP_FACTORY = new RoaringBitmapFactory();

  @Test
  public void testWildcards()
  {
    // few tokens, so patterns are long enough for segments to overlap in every arrangement
    run(List.of("a", "b", "%", "_"), 6, List.of("a", "b", "\n"), 5);
  }

  @Test
  public void testCharacters()
  {
    run(
        List.of("a", "%", "_", "\\", "\\%", "\\_", ".", "é", "😀"),
        4,
        List.of("a", "%", "_", "\\", ".", "\n", "é", "😀"),
        3
    );
  }

  private static void run(List<String> tokens, int maxTokens, List<String> alphabet, int maxValueLength)
  {
    // row i holds values.get(i), and row 0 is null
    final List<String> values = new ArrayList<>(allStrings(alphabet, maxValueLength));
    values.sort(Comparator.comparing(StringUtils::toUtf8ByteBuffer, ByteBufferUtils.utf8Comparator()));
    values.add(0, null);
    final ColumnIndexSelector selector = makeSelector(values);

    int regexIndexed = 0;
    for (final String likePattern : allStrings(tokens, maxTokens)) {
      final LikeDimFilter.LikeMatcher matcher = LikeDimFilter.LikeMatcher.from(likePattern, '\\');
      final Pattern sqlLike = sqlLike(likePattern);
      final List<String> expectedValues = new ArrayList<>();
      for (int row = 1; row < values.size(); row++) {
        final String value = values.get(row);
        final boolean expected = sqlLike.matcher(value).matches();
        final String message = "LIKE '" + escape(likePattern) + "' on \"" + escape(value) + "\"";
        Assertions.assertEquals(DruidPredicateMatch.of(expected), matcher.matches(value), message);
        Assertions.assertEquals(expected, matcher.getPattern().matcher(value).find(), message + " by getPattern()");
        if (expected) {
          expectedValues.add(escape(value));
        }
      }

      final BitmapColumnIndex index = new LikeFilter(DIMENSION, null, matcher, null).getBitmapColumnIndex(selector);
      final String message = "LIKE '" + escape(likePattern) + "' by index";
      Assertions.assertEquals(expectedValues, matchedValues(index, false, values), message);
      expectedValues.add(0, null);
      Assertions.assertEquals(expectedValues, matchedValues(index, true, values), message + " with includeUnknown");

      if (Filters.makeRegexMatchIndex(DIMENSION, selector, matcher.getPattern(), null) != null) {
        regexIndexed++;
      }
    }
    // guards against a change that silently stops exercising RegexMatchIndexes
    Assertions.assertTrue(regexIndexed > 1000, "patterns using RegexMatchIndexes: " + regexIndexed);
  }

  /**
   * SQL LIKE as a whole-value match: '%' is any sequence, '_' is any one code point, and '\' makes the next character
   * literal.
   */
  private static Pattern sqlLike(String likePattern)
  {
    final StringBuilder regex = new StringBuilder();
    boolean escaping = false;
    for (final int c : likePattern.codePoints().toArray()) {
      if (c == '\\' && !escaping) {
        escaping = true;
      } else if (c == '%' && !escaping) {
        regex.append(".*");
      } else if (c == '_' && !escaping) {
        regex.append('.');
      } else {
        regex.append(Pattern.quote(new String(Character.toChars(c))));
        escaping = false;
      }
    }
    return Pattern.compile(regex.toString(), Pattern.DOTALL);
  }

  private static ColumnIndexSelector makeSelector(List<String> sortedValues)
  {
    final List<ImmutableBitmap> bitmaps = new ArrayList<>();
    for (int row = 0; row < sortedValues.size(); row++) {
      final MutableBitmap bitmap = BITMAP_FACTORY.makeEmptyMutableBitmap();
      bitmap.add(row);
      bitmaps.add(BITMAP_FACTORY.makeImmutableBitmap(bitmap));
    }
    final ColumnIndexSupplier indexSupplier = new StringUtf8ColumnIndexSupplier<>(
        BITMAP_FACTORY,
        GenericIndexed.fromIterable(
            sortedValues.stream().map(StringUtils::toUtf8ByteBuffer).collect(Collectors.toList()),
            GenericIndexed.UTF8_STRATEGY
        )::singleThreaded,
        GenericIndexed.fromIterable(bitmaps, RoaringBitmapSerdeFactory.getInstance().getObjectStrategy()),
        null
    );
    return new ColumnIndexSelector()
    {
      @Override
      public int getNumRows()
      {
        return sortedValues.size();
      }

      @Override
      public BitmapFactory getBitmapFactory()
      {
        return BITMAP_FACTORY;
      }

      @Override
      public ColumnIndexSupplier getIndexSupplier(String column)
      {
        return DIMENSION.equals(column) ? indexSupplier : null;
      }

      @Override
      public ColumnHolder getColumnHolder(String columnName)
      {
        return null;
      }

      @Override
      public ColumnCapabilities getColumnCapabilities(String column)
      {
        return null;
      }
    };
  }

  private static List<String> allStrings(List<String> parts, int maxParts)
  {
    final List<String> out = new ArrayList<>();
    out.add("");
    int start = 0;
    for (int length = 1; length <= maxParts; length++) {
      final int end = out.size();
      for (int i = start; i < end; i++) {
        for (final String part : parts) {
          out.add(out.get(i) + part);
        }
      }
      start = end;
    }
    return out;
  }

  private static List<String> matchedValues(BitmapColumnIndex index, boolean includeUnknown, List<String> values)
  {
    final List<String> matched = new ArrayList<>();
    final IntIterator iterator =
        index.computeBitmapResult(new DefaultBitmapResultFactory(BITMAP_FACTORY), includeUnknown).iterator();
    while (iterator.hasNext()) {
      matched.add(escape(values.get(iterator.next())));
    }
    return matched;
  }

  @Nullable
  private static String escape(@Nullable String s)
  {
    return s == null ? null : StringUtils.replace(s, "\n", "\\n");
  }
}
