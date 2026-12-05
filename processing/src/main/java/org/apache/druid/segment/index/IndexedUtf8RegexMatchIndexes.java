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

import com.google.common.base.Preconditions;
import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.data.Indexed;
import org.apache.druid.segment.index.semantic.RegexMatchIndexes;

import javax.annotation.Nullable;
import java.nio.ByteBuffer;
import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.function.Predicate;
import java.util.regex.Pattern;

/**
 * {@link RegexMatchIndexes} for a sorted UTF-8 string dictionary. Uses {@link RegexAnalysis} to avoid checking every
 * dictionary value when the pattern allows it, and returns null otherwise. All returned indexes are exact and
 * invertible.
 */
public final class IndexedUtf8RegexMatchIndexes<TDictionary extends Indexed<ByteBuffer>> implements RegexMatchIndexes
{
  private static final byte[][] NO_LITERALS = new byte[0][];

  private final BitmapFactory bitmapFactory;
  private final TDictionary dictionary;
  private final Indexed<ImmutableBitmap> bitmaps;

  public IndexedUtf8RegexMatchIndexes(
      BitmapFactory bitmapFactory,
      TDictionary dictionary,
      Indexed<ImmutableBitmap> bitmaps
  )
  {
    Preconditions.checkArgument(dictionary.isSorted(), "Dictionary must be sorted");
    this.bitmapFactory = bitmapFactory;
    this.dictionary = dictionary;
    this.bitmaps = bitmaps;
  }

  @Nullable
  @Override
  public BitmapColumnIndex forPattern(Pattern pattern, @Nullable Predicate<String> predicate)
  {
    final RegexAnalysis analysis = RegexAnalysis.analyze(pattern);
    if (analysis.getExactMatch() != null) {
      return new IndexedUtf8ValueIndexes<>(bitmapFactory, dictionary, bitmaps).forValue(analysis.getExactMatch());
    }
    if (analysis.getPrefixMatch() != null) {
      return forPrefix(StringUtils.toUtf8(analysis.getPrefixMatch()), NO_LITERALS, null);
    }
    if (analysis.getContainsMatch() != null) {
      return forContains(StringUtils.toUtf8(analysis.getContainsMatch()));
    }
    final Predicate<String> check = predicate != null ? predicate : value -> pattern.matcher(value).find();
    if (analysis.getRequiredPrefix() != null) {
      return forPrefix(StringUtils.toUtf8(analysis.getRequiredPrefix()), toUtf8Literals(analysis), check);
    }
    if (!analysis.getRequiredLiterals().isEmpty()) {
      return forScan(toUtf8Literals(analysis), check);
    }
    return null;
  }

  /**
   * Required literals as UTF-8, ordered longest to shortest
   */
  private static byte[][] toUtf8Literals(RegexAnalysis analysis)
  {
    return analysis.getRequiredLiterals()
                   .stream()
                   .map(StringUtils::toUtf8)
                   .sorted(Comparator.comparingInt((byte[] literal) -> literal.length).reversed())
                   .toArray(byte[][]::new);
  }

  /**
   * Index of values containing {@code needleUtf8}, found by searching each value's UTF-8 bytes without decoding. A
   * byte match is a character match because, in valid UTF-8, the encoding of a string can only occur at character
   * boundaries. Dictionary values are encoded from Java strings, so they are always valid UTF-8.
   * <p>
   * Equivalent to {@link #forScan} with one literal and no check, but kept separate because the direct
   * {@link #indexOf} loop benchmarks measurably faster on large dictionaries.
   */
  private BitmapColumnIndex forContains(byte[] needleUtf8)
  {
    return new DictionaryScanningBitmapIndex(dictionary.size())
    {
      @Override
      protected Iterable<ImmutableBitmap> getBitmapIterable(boolean includeUnknown)
      {
        return () -> new Iterator<>()
        {
          final Iterator<ByteBuffer> values = dictionary.iterator();
          int current = 0;
          int next = findNext();

          private int findNext()
          {
            while (values.hasNext()) {
              final ByteBuffer value = values.next();
              final int idx = current++;
              if (value == null ? includeUnknown : indexOf(value, needleUtf8) >= 0) {
                return idx;
              }
            }
            return -1;
          }

          @Override
          public boolean hasNext()
          {
            return next >= 0;
          }

          @Override
          public ImmutableBitmap next()
          {
            if (next < 0) {
              throw new NoSuchElementException();
            }
            final int idx = next;
            next = findNext();
            return getBitmap(idx);
          }
        };
      }
    };
  }

  /**
   * Index over every dictionary value, keeping values whose UTF-8 bytes contain every one of {@code literalsUtf8}
   * and that pass {@code check}. Values are only decoded for {@code check}, and only if they contain every literal.
   * See {@link #forContains} for why byte matches are character matches.
   */
  private BitmapColumnIndex forScan(byte[][] literalsUtf8, Predicate<String> check)
  {
    return new DictionaryScanningBitmapIndex(dictionary.size())
    {
      @Override
      protected Iterable<ImmutableBitmap> getBitmapIterable(boolean includeUnknown)
      {
        return () -> new Iterator<>()
        {
          final Iterator<ByteBuffer> values = dictionary.iterator();
          int current = 0;
          int next = findNext();

          private int findNext()
          {
            while (values.hasNext()) {
              final ByteBuffer value = values.next();
              final int idx = current++;
              if (value == null ? includeUnknown : matches(value, literalsUtf8, check)) {
                return idx;
              }
            }
            return -1;
          }

          @Override
          public boolean hasNext()
          {
            return next >= 0;
          }

          @Override
          public ImmutableBitmap next()
          {
            if (next < 0) {
              throw new NoSuchElementException();
            }
            final int idx = next;
            next = findNext();
            return getBitmap(idx);
          }
        };
      }
    };
  }

  /**
   * True if non-null {@code value} contains every literal and passes {@code check}, if any.
   */
  private static boolean matches(ByteBuffer value, byte[][] literalsUtf8, @Nullable Predicate<String> check)
  {
    for (byte[] literal : literalsUtf8) {
      if (indexOf(value, literal) < 0) {
        return false;
      }
    }
    return check == null || check.test(decode(value));
  }

  /**
   * Returns the offset of the first occurrence of {@code needle} in {@code haystack}, relative to its position, or -1.
   * Reads with absolute gets, so the buffer position is not changed.
   */
  static int indexOf(ByteBuffer haystack, byte[] needle)
  {
    final int position = haystack.position();
    final int lastStart = haystack.remaining() - needle.length;
    if (needle.length == 0) {
      return 0;
    }
    final byte first = needle[0];
    for (int i = 0; i <= lastStart; i++) {
      if (haystack.get(position + i) != first) {
        continue;
      }
      int j = 1;
      while (j < needle.length && haystack.get(position + i + j) == needle[j]) {
        j++;
      }
      if (j == needle.length) {
        return i;
      }
    }
    return -1;
  }

  /**
   * Index of values starting with {@code prefixUtf8} that contain every one of {@code literalsUtf8} and pass
   * {@code check}, which is skipped if null. Values starting with the prefix are contiguous in the dictionary, from the
   * first value greater than or equal to the prefix to the first value after it that does not start with the prefix.
   * <p>
   * Each index here defines its own iterator rather than sharing a base class, because a shared iterator measurably
   * slows prefix ranges on front-coded dictionaries.
   */
  private BitmapColumnIndex forPrefix(byte[] prefixUtf8, byte[][] literalsUtf8, @Nullable Predicate<String> check)
  {
    final int found = dictionary.indexOf(ByteBuffer.wrap(prefixUtf8));
    final int start = found >= 0 ? found : -(found + 1);
    final int end = findPrefixRunEnd(prefixUtf8, start);
    // reading values is costly for some dictionaries, such as front-coded ones, so skip it if nothing is checked
    final boolean checkValues = literalsUtf8.length > 0 || check != null;
    return new DictionaryRangeScanningBitmapIndex(1.0, end - start)
    {
      @Override
      protected Iterable<ImmutableBitmap> getBitmapIterable()
      {
        return () -> new Iterator<>()
        {
          int current = start;
          int next = findNext();

          private int findNext()
          {
            while (current < end) {
              final int idx = current++;
              if (!checkValues || matches(dictionary.get(idx), literalsUtf8, check)) {
                return idx;
              }
            }
            return -1;
          }

          @Override
          public boolean hasNext()
          {
            return next >= 0;
          }

          @Override
          public ImmutableBitmap next()
          {
            if (next < 0) {
              throw new NoSuchElementException();
            }
            final int idx = next;
            next = findNext();
            return getBitmap(idx);
          }
        };
      }

      @Nullable
      @Override
      protected ImmutableBitmap getUnknownsBitmap()
      {
        return getNullBitmap();
      }
    };
  }

  /**
   * Binary search over {@code [start, size)} for the first value that does not start with {@code prefixUtf8}.
   */
  private int findPrefixRunEnd(byte[] prefixUtf8, int start)
  {
    int lo = start;
    int hi = dictionary.size();
    while (lo < hi) {
      final int mid = (lo + hi) >>> 1;
      if (startsWith(dictionary.get(mid), prefixUtf8)) {
        lo = mid + 1;
      } else {
        hi = mid;
      }
    }
    return lo;
  }

  private static boolean startsWith(@Nullable ByteBuffer value, byte[] prefix)
  {
    if (value == null || value.remaining() < prefix.length) {
      return false;
    }
    final int position = value.position();
    for (int i = 0; i < prefix.length; i++) {
      if (value.get(position + i) != prefix[i]) {
        return false;
      }
    }
    return true;
  }

  /**
   * Decodes a non-null dictionary value. Null is only at index 0, which a non-empty prefix range never includes and a
   * full scan handles separately.
   */
  private static String decode(ByteBuffer value)
  {
    // duplicate, because decoding advances the buffer position
    return StringUtils.fromUtf8(value.duplicate());
  }

  private ImmutableBitmap getBitmap(int idx)
  {
    final ImmutableBitmap bitmap = bitmaps.get(idx);
    return bitmap == null ? bitmapFactory.makeEmptyImmutableBitmap() : bitmap;
  }

  @Nullable
  private ImmutableBitmap getNullBitmap()
  {
    if (dictionary.size() > 0 && dictionary.get(0) == null) {
      return getBitmap(0);
    }
    return null;
  }
}
