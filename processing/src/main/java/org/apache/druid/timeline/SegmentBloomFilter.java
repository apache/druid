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

package org.apache.druid.timeline;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.google.common.collect.Iterables;
import com.google.common.hash.Hasher;
import com.google.common.hash.Hashing;

import javax.annotation.Nullable;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collection;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.TreeMap;
import java.util.zip.CRC32C;

/**
 * Compact, serializable membership summary for string values in a segment.
 *
 * <p>The summary may return a false positive, but must never return a false negative. It is intended only for
 * segment pruning: a positive result still requires applying the query's exact filter.</p>
 */
public class SegmentBloomFilter
{
  public static final int MAX_BIT_SET_BYTES = 64 * 1024;
  public static final int MAX_SERIALIZED_BYTES = 256 * 1024;

  private static final int FORMAT_VERSION = 3;
  private static final int NUM_HASH_FUNCTIONS = 5;
  private static final double MIN_ESTIMATED_REJECTION_RATE = 0.05;
  @Nullable
  private final String column;
  private final int formatVersion;
  private final int numBits;
  private final int numHashFunctions;
  @Nullable
  private final byte[] bitSet;
  private final long checksum;
  private final boolean usable;
  private final int bitMask;
  private final int maxUsefulInValues;

  public SegmentBloomFilter(
      @Nullable String column,
      int formatVersion,
      int numBits,
      int numHashFunctions,
      @Nullable byte[] bitSet,
      @Nullable Long checksum
  )
  {
    this.column = column;
    this.formatVersion = formatVersion;
    this.numBits = numBits;
    this.bitMask = Integer.bitCount(numBits) == 1 ? numBits - 1 : -1;
    this.numHashFunctions = numHashFunctions;
    this.bitSet = bitSet == null || bitSet.length > MAX_BIT_SET_BYTES
                  ? null
                  : Arrays.copyOf(bitSet, bitSet.length);
    this.checksum = checksum == null ? -1 : checksum;
    this.usable = formatVersion == FORMAT_VERSION
                  && column != null
                  && numBits > 0
                  && numHashFunctions == NUM_HASH_FUNCTIONS
                  && this.bitSet != null
                  && numBits == this.bitSet.length * Byte.SIZE
                  && this.checksum == checksum(column, this.bitSet);
    int setBits = 0;
    if (usable) {
      for (byte bits : this.bitSet) {
        setBits += Integer.bitCount(bits & 0xff);
      }
    }
    this.maxUsefulInValues = usable ? maxUsefulInValues(setBits, numBits, numHashFunctions) : 0;
  }

  /** Maximum IN list size with a useful estimated rejection rate when all values are absent. */
  public int maxUsefulInValues()
  {
    return maxUsefulInValues;
  }

  /** Whether probing an IN list is worthwhile when all its values are absent. */
  public boolean isUsefulForInValues(int valueCount)
  {
    return valueCount > 0 && valueCount <= maxUsefulInValues;
  }

  private static int maxUsefulInValues(int setBits, int numBits, int hashFunctions)
  {
    final double falsePositiveRate = Math.pow((double) setBits / numBits, hashFunctions);
    return (int) (Math.log(MIN_ESTIMATED_REJECTION_RATE) / Math.log1p(-falsePositiveRate));
  }

  @JsonCreator(mode = JsonCreator.Mode.DELEGATING)
  private static SegmentBloomFilter fromJson(JsonNode json)
  {
    final String column = json.path("column").textValue();
    final int version = json.path("formatVersion").asInt();
    final int bits = json.path("numBits").asInt();
    final int hashFunctions = json.path("numHashFunctions").asInt();
    final long expectedChecksum = json.path("checksum").asLong(-1);
    final JsonNode encoded = json.path("bitSet");
    byte[] decoded = null;
    if (version == FORMAT_VERSION && column != null && bits > 0 && bits <= MAX_BIT_SET_BYTES * Byte.SIZE
        && (!encoded.isTextual() || encoded.textValue().length() <= ((MAX_BIT_SET_BYTES + 2) / 3) * 4)) {
      try {
        decoded = encoded.binaryValue();
      }
      catch (IOException ignored) {
        // A malformed optional summary must not make the containing segment unreadable.
      }
    }
    return new SegmentBloomFilter(column, version, bits, hashFunctions, decoded, expectedChecksum);
  }

  public boolean isUsableForColumn(String column)
  {
    return usable && column.equals(this.column);
  }

  /** Serialized summaries for one segment. */
  public record Summaries(
      @JsonProperty("filters") @JsonDeserialize(using = MapDeserializer.class)
      @Nullable Map<String, SegmentBloomFilter> filters
  )
  {
  }

  /** Reads optional summaries without making segment metadata depend on their shape or format. */
  public static class MapDeserializer extends JsonDeserializer<Map<String, SegmentBloomFilter>>
  {
    @Nullable
    @Override
    public Map<String, SegmentBloomFilter> deserialize(JsonParser parser, DeserializationContext context)
        throws IOException
    {
      if (!parser.isExpectedStartObjectToken()) {
        parser.skipChildren();
        return null;
      }

      final Map<String, SegmentBloomFilter> filters = new LinkedHashMap<>();
      int remainingBytes = MAX_BIT_SET_BYTES;
      while (parser.nextToken() == JsonToken.FIELD_NAME) {
        final String column = parser.currentName();
        parser.nextToken();
        if (remainingBytes < 0) {
          parser.skipChildren();
          continue;
        }
        final SegmentBloomFilter filter = context.readValue(parser, SegmentBloomFilter.class);
        if (filter != null && filter.isUsableForColumn(column)) {
          remainingBytes -= filter.numBits / Byte.SIZE;
          if (remainingBytes < 0) {
            filters.clear();
          } else {
            filters.put(column, filter);
          }
        }
      }
      return filters.isEmpty() ? null : filters;
    }
  }

  /** Estimates cache weight, including the entry, filter objects, bit sets, and column names. */
  public static int estimatedSizeBytes(Map<String, SegmentBloomFilter> filters)
  {
    long size = 128;
    for (Map.Entry<String, SegmentBloomFilter> entry : filters.entrySet()) {
      size += 128 + 2L * entry.getKey().length() + entry.getValue().numBits / Byte.SIZE;
    }
    return (int) Math.min(size, Integer.MAX_VALUE);
  }

  /** Upper bound for the serialized Bloom payload in a JSON or Smile inventory response. */
  public static long maxSerializedSizeBytes(Map<String, SegmentBloomFilter> filters)
  {
    long size = 128;
    for (Map.Entry<String, SegmentBloomFilter> entry : filters.entrySet()) {
      final SegmentBloomFilter filter = entry.getValue();
      final long bitSetBytes = filter.numBits / Byte.SIZE;
      // Base64 is larger than Smile's binary encoding. Both column strings may need JSON escaping.
      size += 256 + 6L * (entry.getKey().length() + (long) Objects.requireNonNull(filter.column).length())
              + 4 * ((bitSetBytes + 2) / 3);
    }
    return size;
  }

  /** A stable digest of the complete set of summaries published for an immutable segment artifact. */
  public static String fingerprint(Map<String, SegmentBloomFilter> filters)
  {
    final Hasher hasher = Hashing.sha256().newHasher().putInt(filters.size());
    new TreeMap<>(filters).forEach((column, filter) -> {
      hasher.putInt(column.length()).putUnencodedChars(column)
            .putInt(filter.formatVersion)
            .putInt(filter.numBits)
            .putInt(filter.numHashFunctions)
            .putBytes(Objects.requireNonNull(filter.bitSet));
    });
    return hasher.hash().toString();
  }

  /** Creates a summary from all distinct values in a string column dictionary. */
  public static SegmentBloomFilter fromValues(String column, Collection<String> values, int maxBytes)
  {
    if (values == null || values.isEmpty() || maxBytes <= 0) {
      throw new IllegalArgumentException("values and maxBytes must be non-empty and positive");
    }
    final Builder builder = new Builder(column, maxBytes);
    for (String value : values) {
      builder.add(value);
    }
    return builder.build();
  }

  public static class Builder
  {
    private final String column;
    private final int numBits;
    private final int numHashFunctions;
    private final byte[] bitSet;
    private int unsetBits;

    public Builder(String column, int maxBytes)
    {
      if (maxBytes <= 0 || maxBytes > MAX_BIT_SET_BYTES) {
        throw new IllegalArgumentException("maxBytes must be positive and at most " + MAX_BIT_SET_BYTES);
      }
      this.column = Objects.requireNonNull(column);
      this.numBits = maxBytes * Byte.SIZE;
      this.numHashFunctions = NUM_HASH_FUNCTIONS;
      this.bitSet = new byte[maxBytes];
      this.unsetBits = numBits;
    }

    public void add(@Nullable String value)
    {
      if (unsetBits == 0) {
        return;
      }
      final long[] hashes = hashes(value);
      for (int i = 0; i < numHashFunctions; i++) {
        final int bit = (int) Long.remainderUnsigned(hashes[0] + i * hashes[1], numBits);
        final int mask = 1 << (bit & 7);
        if ((bitSet[bit >>> 3] & mask) == 0) {
          bitSet[bit >>> 3] |= (byte) mask;
          unsetBits--;
        }
      }
    }

    /**
     * Collects the values as the column writer consumes the dictionary. Include both null and empty string
     * so the summary is conservative for missing values and segments with legacy null handling.
     */
    public Iterable<String> addDictionaryValues(Iterable<String> values)
    {
      add(null);
      add("");
      return Iterables.transform(values, value -> {
        add(value);
        return value;
      });
    }

    @Nullable
    public SegmentBloomFilter buildIfUseful()
    {
      return maxUsefulInValues(numBits - unsetBits, numBits, numHashFunctions) == 0 ? null : build();
    }

    public SegmentBloomFilter build()
    {
      return new SegmentBloomFilter(column, FORMAT_VERSION, numBits, numHashFunctions, bitSet, checksum(column, bitSet));
    }
  }

  public boolean mightContain(@Nullable String value)
  {
    final long[] hashes = hashValue(value);
    return mightContainHashes(hashes[0], hashes[1]);
  }

  public boolean mightContainHashes(long hash1, long hash2)
  {
    if (!usable) {
      // Invalid, unknown, or older metadata must never cause a segment to be pruned.
      return true;
    }
    for (int i = 0; i < numHashFunctions; i++) {
      final long hash = hash1 + i * hash2;
      final int bit = bitMask >= 0 ? (int) hash & bitMask : (int) Long.remainderUnsigned(hash, numBits);
      if ((bitSet[bit >>> 3] & (1 << (bit & 7))) == 0) {
        return false;
      }
    }
    return true;
  }

  private static long checksum(String column, byte[] bits)
  {
    final CRC32C crc = new CRC32C();
    crc.update(column.getBytes(StandardCharsets.UTF_8));
    crc.update(0);
    crc.update(bits);
    return crc.getValue();
  }

  private static long[] hashes(@Nullable String value)
  {
    final byte[] encoded = value == null ? new byte[]{0} : encodeNonNullValue(value);
    final byte[] bytes = Hashing.murmur3_128().hashBytes(encoded).asBytes();
    final ByteBuffer hashBytes = ByteBuffer.wrap(bytes);
    return new long[]{hashBytes.getLong(), hashBytes.getLong() | 1L};
  }

  /** Returns the two hashes used by all probes, allowing callers to reuse them across many segments. */
  public static long[] hashValue(@Nullable String value)
  {
    return hashes(value);
  }

  private static byte[] encodeNonNullValue(String value)
  {
    final byte[] utf8 = value.getBytes(StandardCharsets.UTF_8);
    final byte[] encoded = new byte[utf8.length + 1];
    encoded[0] = 1;
    System.arraycopy(utf8, 0, encoded, 1, utf8.length);
    return encoded;
  }

  @Override
  public boolean equals(Object o)
  {
    if (this == o) {
      return true;
    }
    if (!(o instanceof SegmentBloomFilter)) {
      return false;
    }
    final SegmentBloomFilter that = (SegmentBloomFilter) o;
    return formatVersion == that.formatVersion
           && numBits == that.numBits
           && numHashFunctions == that.numHashFunctions
           && checksum == that.checksum
           && Objects.equals(column, that.column)
           && Arrays.equals(bitSet, that.bitSet);
  }

  @Override
  public int hashCode()
  {
    int result = Objects.hash(column, formatVersion, numBits, numHashFunctions, checksum);
    result = 31 * result + Arrays.hashCode(bitSet);
    return result;
  }

  @JsonProperty
  @Nullable
  public String getColumn()
  {
    return column;
  }

  @JsonProperty
  public int getFormatVersion()
  {
    return formatVersion;
  }

  @JsonProperty
  public int getNumBits()
  {
    return numBits;
  }

  @JsonProperty
  public int getNumHashFunctions()
  {
    return numHashFunctions;
  }

  @JsonProperty
  public long getChecksum()
  {
    return checksum;
  }

  @JsonProperty
  @Nullable
  public byte[] getBitSet()
  {
    return bitSet == null ? null : Arrays.copyOf(bitSet, bitSet.length);
  }
}
