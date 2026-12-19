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

package org.apache.druid.data.input.impl.remote;

import com.fasterxml.jackson.core.JsonFactory;
import com.fasterxml.jackson.core.JsonFactoryBuilder;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.JsonToken;
import com.fasterxml.jackson.core.StreamReadConstraints;
import com.fasterxml.jackson.core.exc.StreamConstraintsException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.java.util.common.DateTimes;
import org.apache.druid.java.util.common.Intervals;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.segment.column.ColumnType;
import org.apache.druid.segment.column.RowSignature;
import org.joda.time.DateTime;
import org.joda.time.Interval;

import javax.annotation.Nullable;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.InterruptedIOException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

/**
 * Discovers remote column types and time bounds using bounded metadata requests; it does not read datasource rows.
 */
class RemoteMetadataClient
{
  static final int MAX_METADATA_BYTES = 1024 * 1024;
  /**
   * Metadata queries run during SQL planning, which cannot be canceled, so each query has a short overall deadline
   * regardless of the read timeout.
   * The deadline covers all of its attempts, including the time spent waiting between them.
   */
  static final int MAX_METADATA_READ_TIMEOUT_MILLIS = 30_000;

  private final RemoteConnection connection;
  private final ObjectMapper mapper;
  private final int timeout;

  RemoteMetadataClient(final RemoteConnection connection, final ObjectMapper mapper)
  {
    this.connection = connection;
    this.mapper = mapper;
    this.timeout = Math.min(connection.getReadTimeout(), MAX_METADATA_READ_TIMEOUT_MILLIS);
  }

  RowSignature discoverSchema(final String dataSource) throws IOException
  {
    final JsonNode result = download(Map.of(
        "queryType", "segmentMetadata", "dataSource", dataSource,
        "intervals", List.of(Intervals.ETERNITY.toString()), "merge", true, "analysisTypes", List.of()
    ));
    if (result.isEmpty()) {
      throw new RemoteSchemaException(
          StringUtils.format("Remote Druid datasource[%s] was not found or has no segments", dataSource)
      );
    }
    require(result.size() == 1 && result.get(0).path("columns").isObject());
    final JsonNode columns = result.get(0).get("columns");
    final RowSignature.Builder signature = RowSignature.builder();
    final List<String> names = new ArrayList<>();
    columns.fieldNames().forEachRemaining(names::add);
    names.sort(Comparator.comparing((String name) -> !"__time".equals(name)).thenComparing(name -> name));
    for (final String name : names) {
      final JsonNode column = columns.get(name);
      if (column.hasNonNull("errorMessage") && !column.get("errorMessage").asText().isEmpty()) {
        throw new RemoteSchemaException("Remote Druid column metadata is ambiguous; provide an explicit EXTEND schema");
      }
      final JsonNode typeNode = column.hasNonNull("typeSignature") ? column.get("typeSignature") : column.get("type");
      require(typeNode != null && typeNode.isTextual());
      final ColumnType type;
      try {
        type = ColumnType.fromString(typeNode.textValue());
      }
      catch (RuntimeException e) {
        throw new RemoteSchemaException("Unsupported remote Druid column type; provide an explicit EXTEND schema");
      }
      if (type == null || !(type.isPrimitive() || type.isPrimitiveArray())) {
        throw new RemoteSchemaException("Unsupported remote Druid column type; provide an explicit EXTEND schema");
      }
      signature.add(name, type);
    }
    final RowSignature resolved = signature.build();
    if (!ColumnType.LONG.equals(resolved.getColumnType("__time").orElse(null))) {
      throw new RemoteSchemaException("Remote Druid datasource has no __time column of type LONG");
    }
    return resolved;
  }

  /**
   * Returns the half-open interval covering every row of the remote datasource, or null if it has no rows.
   */
  @Nullable
  Interval discoverTimeBounds(final String dataSource) throws IOException
  {
    final JsonNode result = download(Map.of("queryType", "timeBoundary", "dataSource", dataSource));
    if (result.isEmpty()) {
      return null;
    }
    try {
      final JsonNode bounds = result.get(0).path("result");
      require(bounds.path("minTime").isTextual() && bounds.path("maxTime").isTextual());
      final DateTime minTime = DateTimes.of(bounds.get("minTime").textValue());
      final DateTime maxTime = DateTimes.of(bounds.get("maxTime").textValue());
      require(!maxTime.isBefore(minTime));
      return new Interval(minTime, maxTime.plus(1));
    }
    catch (IllegalArgumentException e) {
      throw new IOException("Invalid remote Druid time boundary response");
    }
  }

  private JsonFactory responseFactory()
  {
    final JsonFactory original = mapper.getFactory();
    final StreamReadConstraints constraints = original.streamReadConstraints();

    // Metadata validation must not cache arbitrary field names across the complete response.
    final JsonFactory factory = new JsonFactoryBuilder(original)
        .disable(JsonFactory.Feature.CANONICALIZE_FIELD_NAMES)
        .disable(JsonFactory.Feature.INTERN_FIELD_NAMES)
        .streamReadConstraints(
            constraints.rebuild()
                       .maxStringLength(Math.min(constraints.getMaxStringLength(), MAX_METADATA_BYTES))
                       .maxNameLength(Math.min(constraints.getMaxNameLength(), MAX_METADATA_BYTES))
                       .maxNestingDepth(Math.min(constraints.getMaxNestingDepth(), 64))
                       .build()
        )
        .build();
    factory.setCodec(mapper);
    return factory;
  }

  /**
   * Runs a metadata query and returns its result, which must be a JSON array of at most {@link #MAX_METADATA_BYTES}.
   * <p>
   * Attempts that fail are not canceled on the source: each one asks the source to stop by the deadline itself.
   */
  private JsonNode download(final Map<String, Object> query) throws IOException
  {
    final long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(timeout);
    for (int attempt = 0; ; attempt++) {
      checkInterrupted();

      // The client, the source query, and the reads below all stop by the deadline.
      // A read that is already waiting can still take up to the client's read timeout, so an attempt that receives data
      // just before the deadline can run past it by up to that much.
      final int remaining = remainingMillis(deadline);
      final Map<String, Object> request = new LinkedHashMap<>(query);
      request.put("context", Map.of(
          "queryId", UUID.randomUUID().toString(), "timeout", remaining, "returnPartialResults", false,
          "useCache", false, "populateCache", false, "useResultLevelCache", false, "populateResultLevelCache", false
      ));
      final byte[] requestBytes = mapper.writeValueAsBytes(request);

      try (final RemoteHttpClient httpClient = connection.createClient(remaining);
           final RemoteHttpClient.Response http = httpClient.execute(connection.getEndpoint(), "POST", requestBytes)) {
        final int status = http.status();
        if (status != 200) {
          // An error body is read under the same limits, so a source that sends it slowly cannot extend the deadline.
          try (final InputStream in = new LimitedInputStream(http.body(), MAX_METADATA_BYTES, deadline, timeout)) {
            throw new RemoteStatusException(
                connection.getEndpoint(),
                status,
                RemoteStatusException.readMessage(in, mapper)
            );
          }
        }
        final JsonNode result;
        final LimitedInputStream body = new LimitedInputStream(http.body(), MAX_METADATA_BYTES, deadline, timeout);
        try (body; final JsonParser parser = responseFactory().createParser(body)) {
          require(parser.nextToken() == JsonToken.START_ARRAY);
          result = parser.readValueAsTree();
          checkInterrupted();
          require(parser.nextToken() == null);
        }
        catch (StreamConstraintsException e) {
          throw new RemoteNonRetryableException("Remote Druid response exceeds JSON parser limits");
        }
        catch (JsonProcessingException e) {
          // The source's response is not valid JSON, so asking again would return the same one.
          throw new RemoteNonRetryableException("Invalid remote Druid response: " + e.getOriginalMessage());
        }
        return result;
      }
      catch (IOException e) {
        if (!isRetryable(e) || attempt >= connection.getMaxRetries()) {
          throw e;
        }
        final long backoff = Math.min(1000L, 100L << attempt);
        if (TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime()) <= backoff) {
          throw timedOut(timeout, e);
        }
        try {
          Thread.sleep(backoff);
        }
        catch (InterruptedException interrupted) {
          Thread.currentThread().interrupt();
          throw new InterruptedIOException("Remote Druid read interrupted");
        }
      }
    }
  }

  /**
   * Returns the milliseconds left before {@code deadline}, or fails if there are none.
   */
  private int remainingMillis(final long deadline) throws IOException
  {
    final long remaining = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime());
    if (remaining <= 0) {
      throw timedOut(timeout, null);
    }
    return (int) remaining;
  }

  /**
   * Reports that the deadline passed, with the last failure, if any, so that its cause is not lost.
   */
  private static IOException timedOut(final int timeout, @Nullable final IOException lastFailure)
  {
    final String message = StringUtils.format("Remote Druid metadata query did not finish within [%d] ms", timeout);
    return new RemoteNonRetryableException(
        lastFailure == null ? message : message + "; last failure: " + lastFailure.getMessage()
    );
  }

  private static boolean isRetryable(final IOException e)
  {
    return !(e instanceof RemoteNonRetryableException)
           && !(e instanceof RemoteSchemaException)
           && !(e instanceof RemoteStatusException status && !status.isRetryable())
           && !(e instanceof RemoteHttpClient.ConfigurationException)
           && !(e instanceof InterruptedIOException)
           && !Thread.currentThread().isInterrupted();
  }

  private static void require(final boolean valid) throws IOException
  {
    if (!valid) {
      throw new RemoteNonRetryableException("Invalid remote Druid response structure");
    }
  }

  private static void checkInterrupted() throws InterruptedIOException
  {
    if (Thread.currentThread().isInterrupted()) {
      throw new InterruptedIOException("Remote Druid read interrupted");
    }
  }

  /**
   * Fails a metadata response once it exceeds its byte limit or its deadline, and stops reading it once the thread is
   * interrupted.
   * The deadline is checked on every read, so a source that sends its response slowly cannot extend the read.
   */
  private static class LimitedInputStream extends FilterInputStream
  {
    private final long maxBytes;
    private final long deadline;
    private final int timeout;
    private long total;

    LimitedInputStream(final InputStream in, final long maxBytes, final long deadline, final int timeout)
    {
      super(in);
      this.maxBytes = maxBytes;
      this.deadline = deadline;
      this.timeout = timeout;
    }

    @Override
    public int read() throws IOException
    {
      check();
      final int b = super.read();
      if (b >= 0) {
        count(1);
      }
      return b;
    }

    @Override
    public int read(final byte[] bytes, final int offset, final int length) throws IOException
    {
      check();

      // The client's stream blocks until it fills the requested length, so ask only for what has arrived.
      // The deadline is then checked between the bytes of a response that arrives slowly.
      final int read = super.read(bytes, offset, Math.min(length, Math.max(1, available())));
      if (read > 0) {
        count(read);
      }
      return read;
    }

    @Override
    public long skip(final long n)
    {
      throw new UnsupportedOperationException();
    }

    private void check() throws IOException
    {
      checkInterrupted();
      if (System.nanoTime() - deadline >= 0) {
        throw timedOut(timeout, null);
      }
    }

    private void count(final int read) throws IOException
    {
      total += read;
      if (total > maxBytes) {
        throw new RemoteSchemaException(
            "Remote Druid metadata exceeds its response limit; provide an explicit EXTEND schema"
        );
      }
    }
  }
}
