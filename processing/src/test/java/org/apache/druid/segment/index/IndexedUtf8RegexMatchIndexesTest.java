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

import org.apache.druid.collections.bitmap.BitmapFactory;
import org.apache.druid.collections.bitmap.ImmutableBitmap;
import org.apache.druid.collections.bitmap.MutableBitmap;
import org.apache.druid.collections.bitmap.RoaringBitmapFactory;
import org.apache.druid.java.util.common.ByteBufferUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.DefaultBitmapResultFactory;
import org.apache.druid.segment.data.FrontCodedIndexed;
import org.apache.druid.segment.data.FrontCodedIndexedWriter;
import org.apache.druid.segment.data.GenericIndexed;
import org.apache.druid.segment.data.Indexed;
import org.apache.druid.segment.data.RoaringBitmapSerdeFactory;
import org.apache.druid.segment.writeout.OnHeapMemorySegmentWriteOutMedium;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import org.roaringbitmap.IntIterator;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.channels.WritableByteChannel;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

public class IndexedUtf8RegexMatchIndexesTest
{
  /**
   * Dictionary values. Row i holds dictionary value i, so each value appears in exactly one row.
   */
  private static final List<String> VALUES = Arrays.asList(
      null,
      "",
      "a",
      "ab",
      "abc",
      "abc\n",
      "abcd",
      "abc😀",
      "abc￿",
      "abc￿x",
      "abd",
      "ABC",
      "aBc",
      "b",
      "x.y",
      "x+y",
      "X+Y",
      "\t",
      "é",
      "É",
      "日本",
      "\u212A",
      "ſ",
      "İ",
      "ı",
      "kiss",
      "abcé"
  );

  /**
   * ASCII letters, the non-ASCII characters that case-map to them, and characters with no ASCII case mapping.
   */
  private static final List<String> CASE_ALPHABET =
      List.of("a", "A", "k", "K", "\u212A", "s", "S", "ſ", "i", "I", "İ", "ı", "é", "😀");

  private static final BitmapFactory BITMAP_FACTORY = new RoaringBitmapFactory();

  private List<String> sortedValues;
  private IndexedUtf8RegexMatchIndexes<Indexed<ByteBuffer>> indexes;

  /**
   * Front-coded dictionaries use a bucket size of 4, so prefix runs and edge-case values span bucket boundaries.
   */
  public static List<String> encodings()
  {
    return Arrays.asList("generic", "frontCodedV0", "frontCodedV1");
  }

  private void setUp(String encoding) throws IOException
  {
    setUp(encoding, VALUES);
  }

  private void setUp(String encoding, List<String> values) throws IOException
  {
    final Comparator<ByteBuffer> comparator = Comparator.nullsFirst(ByteBufferUtils.utf8Comparator());
    final List<ByteBuffer> sortedUtf8 = values.stream()
                                              .map(StringUtils::toUtf8ByteBuffer)
                                              .sorted(comparator)
                                              .collect(Collectors.toList());
    // decode duplicates, because decoding advances the buffer position
    sortedValues = sortedUtf8.stream()
                             .map(buf -> buf == null ? null : StringUtils.fromUtf8(buf.duplicate()))
                             .collect(Collectors.toList());

    final Indexed<ByteBuffer> dictionary;
    switch (encoding) {
      case "generic":
        dictionary = GenericIndexed.fromIterable(sortedUtf8, GenericIndexed.UTF8_STRATEGY).singleThreaded();
        break;
      case "frontCodedV0":
        dictionary = makeFrontCoded(sortedUtf8, FrontCodedIndexed.V0);
        break;
      case "frontCodedV1":
        dictionary = makeFrontCoded(sortedUtf8, FrontCodedIndexed.V1);
        break;
      default:
        throw new IllegalArgumentException(encoding);
    }
    final List<ImmutableBitmap> bitmapList = new ArrayList<>();
    for (int i = 0; i < sortedValues.size(); i++) {
      final MutableBitmap bitmap = BITMAP_FACTORY.makeEmptyMutableBitmap();
      bitmap.add(i);
      bitmapList.add(BITMAP_FACTORY.makeImmutableBitmap(bitmap));
    }
    final GenericIndexed<ImmutableBitmap> bitmaps = GenericIndexed.fromIterable(
        bitmapList,
        RoaringBitmapSerdeFactory.getInstance().getObjectStrategy()
    );
    indexes = new IndexedUtf8RegexMatchIndexes<>(BITMAP_FACTORY, dictionary, bitmaps.singleThreaded());
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testExactPatternsMatchReference(String encoding) throws IOException
  {
    setUp(encoding);
    for (String regex : new String[]{
        "^abc\\z",
        "\\Aabc\\z",
        "^\\z",
        "^abc\\n\\z",
        "^x\\.y\\z",
        "^\\Qx+y\\E\\z",
        "^\\t\\z",
        "^\\u00e9\\z",
        "^日本\\z",
        "^abc😀\\z",
        "^notInDictionary\\z",
        "^zzz\\z"
    }) {
      assertIndexMatchesReference(Pattern.compile(regex), true);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testPrefixPatternsMatchReference(String encoding) throws IOException
  {
    setUp(encoding);
    for (String regex : new String[]{
        "^a",
        "^ab",
        "^abc",
        "^abc.*",
        "^abc.*?",
        "^abcd?",
        "\\Aab",
        "^abc￿",
        "^x\\.",
        "^\\t",
        "^é",
        "^日",
        "^zzz",
        "^0"
    }) {
      assertIndexMatchesReference(Pattern.compile(regex), true);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testPrefixWithCheckPatternsMatchReference(String encoding) throws IOException
  {
    setUp(encoding);
    for (String regex : new String[]{
        "^abc$",
        "^ab$",
        "^abc.+",
        "^abc.",
        "^ab.*d\\z",
        "^ab.*\\z",
        "^abc\\d",
        "^ab+c",
        "^abc￿.",
        "^a.*😀",
        "^x.y\\z",
        "^zz.*a"
    }) {
      assertIndexMatchesReference(Pattern.compile(regex), true);
    }
    assertIndexMatchesReference(Pattern.compile("^abc.\\z", Pattern.DOTALL), true);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testPrefixWithCheckUsesPredicate(String encoding) throws IOException
  {
    setUp(encoding);
    final Pattern pattern = Pattern.compile("^ab.*d\\z", Pattern.DOTALL);
    final List<String> checked = new ArrayList<>();
    final BitmapColumnIndex index = indexes.forPattern(
        pattern,
        value -> {
          checked.add(value);
          return value.startsWith("ab") && value.endsWith("d");
        }
    );
    Assertions.assertNotNull(index);

    final List<Integer> expected = new ArrayList<>();
    for (int i = 0; i < sortedValues.size(); i++) {
      if (sortedValues.get(i) != null && pattern.matcher(sortedValues.get(i)).find()) {
        expected.add(i);
      }
    }
    Assertions.assertEquals(expected, compute(index, false));
    Assertions.assertFalse(checked.isEmpty());
    for (String value : checked) {
      Assertions.assertNotNull(value);
      Assertions.assertTrue(value.startsWith("ab"), value);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testContainsPatternsMatchReference(String encoding) throws IOException
  {
    setUp(encoding);
    for (String regex : new String[]{
        "abc",
        ".*abc.*",
        ".*bc",
        "c.*?",
        "x?b",
        "",
        ".*",
        "\\n",
        "c￿",
        "￿x",
        "😀",
        "c😀",
        "é",
        "日本",
        "本",
        "x\\.y",
        "notThere",
        "abcabcabc"
    }) {
      assertIndexMatchesReference(Pattern.compile(regex), true);
    }
    assertIndexMatchesReference(Pattern.compile("x+y", Pattern.LITERAL), true);
    assertIndexMatchesReference(Pattern.compile(".", Pattern.LITERAL), true);
    assertIndexMatchesReference(Pattern.compile(".*abc.*", Pattern.DOTALL), true);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testRequiredLiteralPatternsMatchReference(String encoding) throws IOException
  {
    setUp(encoding);
    for (String regex : new String[]{
        "a.c",
        "b.c",
        "ab\\d",
        "(?:ab)+c",
        "(?>.*?ab)c",
        "x.y\\z",
        "(a|b)c",
        "c(?:\\n)",
        "a.*😀",
        "日.",
        "\\d*c\\z",
        "(?:x|y)\\.",
        "abc.*def",
        "c$",
        "a[bc]c",
        "a[^x]c",
        "^a[a-z&&[^c]]",
        "[xy]?b[\\]c]",
        "日[本]",
        "a[\\p{L}]{2}\\z",
        "^ab[c-d]"
    }) {
      assertIndexMatchesReference(Pattern.compile(regex), true);
    }
    assertIndexMatchesReference(Pattern.compile("a.*\\z", Pattern.DOTALL), true);
    assertIndexMatchesReference(Pattern.compile("^a(?>.*?b).*c\\z", Pattern.DOTALL), true);
    assertIndexMatchesReference(Pattern.compile("^ab(?>.*?c)", Pattern.DOTALL), true);
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testScanUsesPredicateOnlyForValuesWithRequiredLiterals(String encoding) throws IOException
  {
    setUp(encoding);
    final Pattern pattern = Pattern.compile("b.*d", Pattern.DOTALL);
    final List<String> checked = new ArrayList<>();
    final BitmapColumnIndex index = indexes.forPattern(
        pattern,
        value -> {
          checked.add(value);
          return pattern.matcher(value).find();
        }
    );
    Assertions.assertNotNull(index);

    final List<Integer> expected = new ArrayList<>();
    for (int i = 0; i < sortedValues.size(); i++) {
      if (sortedValues.get(i) != null && pattern.matcher(sortedValues.get(i)).find()) {
        expected.add(i);
      }
    }
    Assertions.assertEquals(expected, compute(index, false));
    Assertions.assertFalse(checked.isEmpty());
    for (String value : checked) {
      Assertions.assertTrue(value.contains("b") && value.contains("d"), value);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testContainsIgnoreCasePatternsMatchReference(String encoding) throws IOException
  {
    setUp(encoding);
    for (String needle : new String[]{"abc", "ABC", "aBC", "k", "K", "s", "i", "I", "x+y", "", "\n", "notThere"}) {
      assertIndexMatchesReference(containsIgnoreCase(needle), true);
    }
    for (String needle : new String[]{"é", "\u212A", "ſ", "😀", "abcé"}) {
      assertIndexMatchesReference(containsIgnoreCase(needle), false);
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testContainsIgnoreCaseDoesNotUsePredicate(String encoding) throws IOException
  {
    setUp(encoding);
    for (String needle : new String[]{"k", "I", "s", "abc", "kiss"}) {
      final Pattern pattern = containsIgnoreCase(needle);
      final BitmapColumnIndex index = indexes.forPattern(pattern, value -> Assertions.fail("checked " + value));
      Assertions.assertNotNull(index, needle);
      final List<Integer> expected = new ArrayList<>();
      for (int i = 0; i < sortedValues.size(); i++) {
        if (sortedValues.get(i) != null && pattern.matcher(sortedValues.get(i)).find()) {
          expected.add(i);
        }
      }
      Assertions.assertEquals(expected, compute(index, false), needle);
    }
  }

  @Test
  public void testNonAsciiCharactersThatCaseMapToAscii()
  {
    final StringBuilder nonAscii = new StringBuilder();
    for (int c = 0x80; c <= Character.MAX_CODE_POINT; c++) {
      if (c < Character.MIN_SURROGATE || c > Character.MAX_SURROGATE) {
        nonAscii.appendCodePoint(c);
      }
    }
    final Map<Character, List<Integer>> matches = new TreeMap<>();
    for (char c = 0; c < 0x80; c++) {
      final Matcher matcher = containsIgnoreCase(String.valueOf(c)).matcher(nonAscii);
      while (matcher.find()) {
        matches.computeIfAbsent(c, k -> new ArrayList<>()).add(matcher.group().codePointAt(0));
      }
    }
    Assertions.assertEquals(
        Map.of(
            'I', List.of(0x130, 0x131),
            'K', List.of(0x212A),
            'S', List.of(0x17F),
            'i', List.of(0x130, 0x131),
            'k', List.of(0x212A),
            's', List.of(0x17F)
        ),
        matches
    );
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testContainsIgnoreCaseExhaustive(String encoding) throws IOException
  {
    // every needle of up to two CASE_ALPHABET elements, against Matcher#find over every string of up to three
    final List<String> values = new ArrayList<>();
    values.add(null);
    values.addAll(allStrings(3));
    setUp(encoding, values);
    for (String needle : allStrings(2)) {
      assertIndexMatchesReference(containsIgnoreCase(needle), needle.chars().allMatch(c -> c < 0x80));
    }
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testContainsIgnoreCaseEveryAsciiPair(String encoding) throws IOException
  {
    final List<String> values = new ArrayList<>();
    values.add(null);
    for (char c = 0; c < 0x80; c++) {
      values.add(String.valueOf(c));
    }
    setUp(encoding, values);
    for (char c = 0; c < 0x80; c++) {
      assertIndexMatchesReference(containsIgnoreCase(String.valueOf(c)), true);
    }
  }

  @Test
  public void testIndexOf()
  {
    final byte[] needle = StringUtils.toUtf8("abc");
    Assertions.assertEquals(0, IndexedUtf8RegexMatchIndexes.indexOf(utf8("abc"), needle));
    Assertions.assertEquals(2, IndexedUtf8RegexMatchIndexes.indexOf(utf8("xxabc"), needle));
    Assertions.assertEquals(2, IndexedUtf8RegexMatchIndexes.indexOf(utf8("ababcabc"), needle));
    Assertions.assertEquals(-1, IndexedUtf8RegexMatchIndexes.indexOf(utf8("ab"), needle));
    Assertions.assertEquals(-1, IndexedUtf8RegexMatchIndexes.indexOf(utf8("abxabd"), needle));
    Assertions.assertEquals(0, IndexedUtf8RegexMatchIndexes.indexOf(utf8(""), new byte[0]));

    // relative to the buffer position, and does not change it
    final ByteBuffer offset = ByteBuffer.wrap(StringUtils.toUtf8("abcxabc"));
    offset.position(1);
    Assertions.assertEquals(3, IndexedUtf8RegexMatchIndexes.indexOf(offset, needle));
    Assertions.assertEquals(1, offset.position());

    // does not read past the limit
    final ByteBuffer limited = ByteBuffer.wrap(StringUtils.toUtf8("xxabc"));
    limited.limit(4);
    Assertions.assertEquals(-1, IndexedUtf8RegexMatchIndexes.indexOf(limited, needle));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("encodings")
  public void testUnsupportedPatternsReturnNull(String encoding) throws IOException
  {
    setUp(encoding);
    for (String regex : new String[]{"a|b", "[a-z]+", "\\d+", "(?=a)b", "(?i)^abc\\z", "^abc\uD83D"}) {
      Assertions.assertNull(indexes.forPattern(Pattern.compile(regex), null), regex);
    }
    Assertions.assertNull(indexes.forPattern(Pattern.compile("^abc\\z", Pattern.CASE_INSENSITIVE), null));
    Assertions.assertNull(
        indexes.forPattern(Pattern.compile("abc", Pattern.LITERAL | Pattern.CASE_INSENSITIVE), null)
    );
    Assertions.assertNull(
        indexes.forPattern(Pattern.compile("abc", Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE), null)
    );
  }

  /**
   * Checks that the index, if any, matches {@link java.util.regex.Matcher#find()} applied to every dictionary value,
   * that nulls are reported only as unknown, and that the index is exact and invertible.
   */
  private void assertIndexMatchesReference(Pattern pattern, boolean expectIndex)
  {
    final BitmapColumnIndex index = indexes.forPattern(pattern, null);
    if (!expectIndex) {
      Assertions.assertNull(index, pattern.toString());
      return;
    }
    Assertions.assertNotNull(index, pattern.toString());
    Assertions.assertTrue(index.getIndexCapabilities().isExact(), pattern.toString());
    Assertions.assertTrue(index.getIndexCapabilities().isInvertible(), pattern.toString());

    final List<Integer> expectedMatches = new ArrayList<>();
    final List<Integer> expectedMatchesOrUnknown = new ArrayList<>();
    for (int i = 0; i < sortedValues.size(); i++) {
      final String value = sortedValues.get(i);
      if (value == null) {
        expectedMatchesOrUnknown.add(i);
      } else if (pattern.matcher(value).find()) {
        expectedMatches.add(i);
        expectedMatchesOrUnknown.add(i);
      }
    }

    Assertions.assertEquals(expectedMatches, compute(index, false), pattern.toString());
    Assertions.assertEquals(expectedMatchesOrUnknown, compute(index, true), pattern.toString());
  }

  private static Indexed<ByteBuffer> makeFrontCoded(List<ByteBuffer> sortedUtf8, byte version) throws IOException
  {
    final FrontCodedIndexedWriter writer = new FrontCodedIndexedWriter(
        new OnHeapMemorySegmentWriteOutMedium(),
        ByteOrder.nativeOrder(),
        4,
        version
    );
    writer.open();
    for (ByteBuffer value : sortedUtf8) {
      if (value == null) {
        writer.write(null);
      } else {
        final byte[] bytes = new byte[value.remaining()];
        value.duplicate().get(bytes);
        writer.write(bytes);
      }
    }
    final ByteBuffer buffer = ByteBuffer.allocate(Math.toIntExact(writer.getSerializedSize()))
                                        .order(ByteOrder.nativeOrder());
    writer.writeTo(
        new WritableByteChannel()
        {
          @Override
          public int write(ByteBuffer src)
          {
            final int size = src.remaining();
            buffer.put(src);
            return size;
          }

          @Override
          public boolean isOpen()
          {
            return true;
          }

          @Override
          public void close()
          {
          }
        },
        null
    );
    buffer.flip();
    return FrontCodedIndexed.read(buffer, ByteOrder.nativeOrder()).get();
  }

  private static Pattern containsIgnoreCase(String needle)
  {
    return Pattern.compile(needle, Pattern.LITERAL | Pattern.CASE_INSENSITIVE | Pattern.UNICODE_CASE);
  }

  /**
   * Every string of up to {@code maxLength} elements of {@link #CASE_ALPHABET}, including the empty string.
   */
  private static List<String> allStrings(int maxLength)
  {
    final List<String> strings = new ArrayList<>();
    strings.add("");
    int start = 0;
    for (int length = 1; length <= maxLength; length++) {
      final int end = strings.size();
      for (int i = start; i < end; i++) {
        for (String c : CASE_ALPHABET) {
          strings.add(strings.get(i) + c);
        }
      }
      start = end;
    }
    return strings;
  }

  private static ByteBuffer utf8(String s)
  {
    return ByteBuffer.wrap(StringUtils.toUtf8(s));
  }

  private static List<Integer> compute(BitmapColumnIndex index, boolean includeUnknown)
  {
    final ImmutableBitmap bitmap = index.computeBitmapResult(
        new DefaultBitmapResultFactory(BITMAP_FACTORY),
        includeUnknown
    );
    final List<Integer> rows = new ArrayList<>();
    final IntIterator iterator = bitmap.iterator();
    while (iterator.hasNext()) {
      rows.add(iterator.next());
    }
    return rows;
  }
}
