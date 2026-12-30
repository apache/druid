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

package org.apache.druid.server.initialization;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonSerializer;
import com.fasterxml.jackson.databind.SerializerProvider;
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import com.fasterxml.jackson.databind.annotation.JsonSerialize;
import com.google.common.annotations.VisibleForTesting;
import com.google.common.collect.ImmutableList;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;
import org.apache.druid.common.exception.ErrorResponseTransformStrategy;
import org.apache.druid.common.exception.NoErrorResponseTransformStrategy;
import org.apache.druid.java.util.common.HumanReadableBytes;
import org.apache.druid.java.util.common.HumanReadableBytesRange;
import org.apache.druid.java.util.common.HumanReadableDuration;
import org.apache.druid.java.util.common.HumanReadableDurationRange;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.server.SubqueryGuardrailHelper;
import org.eclipse.jetty.http.UriCompliance;
import org.joda.time.Period;

import javax.annotation.Nullable;
import java.io.IOException;
import java.util.List;
import java.util.Objects;
import java.util.Properties;

/**
 *
 */
public class ServerConfig
{
  /**
   * Default for {@link org.eclipse.jetty.server.HttpConfiguration#setHeaderCacheSize(int)}, which disables the cache.
   * Jetty's own default of 1024 costs about 100KB of heap for each persistent connection, which is far more than the
   * few small allocations per request that it saves. See {@link #getHeaderCacheSize()}.
   */
  public static final int DEFAULT_HEADER_CACHE_SIZE = 0;

  /** Zero disables the Historical work-budget ceiling. */
  public static final long DEFAULT_MAX_NODE_WORK_BUDGET_MS = 0L;

  /**
   * The ServerConfig is normally created using {@link org.apache.druid.guice.JsonConfigProvider} binding.
   *
   * This constructor is provided for callers that need to create a ServerConfig object with specific field values.
   */
  public ServerConfig(
      int numThreads,
      int queueSize,
      boolean enableRequestLimit,
      @NotNull Period maxIdleTime,
      long defaultQueryTimeout,
      long maxScatterGatherBytes,
      int maxSubqueryRows,
      String maxSubqueryBytes,
      boolean useNestedForUnknownTypeInSubquery,
      long maxQueryTimeout,
      int maxRequestHeaderSize,
      @NotNull Period gracefulShutdownTimeout,
      @NotNull Period unannouncePropagationDelay,
      @NotNull HttpServerCompression compression,
      boolean enableForwardedRequestCustomizer,
      @NotNull List<String> allowedHttpMethods,
      boolean showDetailedJettyErrors,
      @NotNull ErrorResponseTransformStrategy errorResponseTransformStrategy,
      @Nullable String contentSecurityPolicy,
      boolean enableHSTS,
      @Nullable UriCompliance uriCompliance,
      boolean enforceStrictSNIHostChecking
  )
  {
    this(
        numThreads,
        queueSize,
        enableRequestLimit,
        maxIdleTime,
        defaultQueryTimeout,
        maxScatterGatherBytes,
        maxSubqueryRows,
        maxSubqueryBytes,
        useNestedForUnknownTypeInSubquery,
        maxQueryTimeout,
        DEFAULT_MAX_NODE_WORK_BUDGET_MS,
        maxRequestHeaderSize,
        gracefulShutdownTimeout,
        unannouncePropagationDelay,
        compression,
        enableForwardedRequestCustomizer,
        allowedHttpMethods,
        showDetailedJettyErrors,
        errorResponseTransformStrategy,
        contentSecurityPolicy,
        enableHSTS,
        false,
        uriCompliance,
        enforceStrictSNIHostChecking,
        true,
        DEFAULT_HEADER_CACHE_SIZE
    );
  }

  public ServerConfig(
      int numThreads,
      int queueSize,
      boolean enableRequestLimit,
      @NotNull Period maxIdleTime,
      long defaultQueryTimeout,
      long maxScatterGatherBytes,
      int maxSubqueryRows,
      String maxSubqueryBytes,
      boolean useNestedForUnknownTypeInSubquery,
      long maxQueryTimeout,
      long maxNodeWorkBudgetMs,
      int maxRequestHeaderSize,
      @NotNull Period gracefulShutdownTimeout,
      @NotNull Period unannouncePropagationDelay,
      @NotNull HttpServerCompression compression,
      boolean enableForwardedRequestCustomizer,
      @NotNull List<String> allowedHttpMethods,
      boolean showDetailedJettyErrors,
      @NotNull ErrorResponseTransformStrategy errorResponseTransformStrategy,
      @Nullable String contentSecurityPolicy,
      boolean enableHSTS,
      boolean enableResponseIdentityHeaders,
      @Nullable UriCompliance uriCompliance,
      boolean enforceStrictSNIHostChecking,
      boolean enableQueryRequestsQueuing,
      int headerCacheSize
  )
  {
    this.numThreads = numThreads;
    this.queueSize = queueSize;
    this.enableRequestLimit = enableRequestLimit;
    this.maxIdleTime = maxIdleTime;
    this.defaultQueryTimeout = HumanReadableDuration.ofMillis(defaultQueryTimeout);
    this.maxScatterGatherBytes = HumanReadableBytes.valueOf(maxScatterGatherBytes);
    this.maxSubqueryRows = maxSubqueryRows;
    this.maxSubqueryBytes = maxSubqueryBytes;
    this.useNestedForUnknownTypeInSubquery = useNestedForUnknownTypeInSubquery;
    this.maxQueryTimeout = HumanReadableDuration.ofMillis(maxQueryTimeout);
    this.maxNodeWorkBudgetMs = maxNodeWorkBudgetMs;
    this.maxRequestHeaderSize = maxRequestHeaderSize;
    this.gracefulShutdownTimeout = gracefulShutdownTimeout;
    this.unannouncePropagationDelay = unannouncePropagationDelay;
    this.compression = compression;
    this.enableForwardedRequestCustomizer = enableForwardedRequestCustomizer;
    this.allowedHttpMethods = allowedHttpMethods;
    this.showDetailedJettyErrors = showDetailedJettyErrors;
    this.errorResponseTransformStrategy = errorResponseTransformStrategy;
    this.contentSecurityPolicy = contentSecurityPolicy;
    this.enableHSTS = enableHSTS;
    this.enableResponseIdentityHeaders = enableResponseIdentityHeaders;
    this.uriCompliance = uriCompliance != null ? uriCompliance : UriCompliance.LEGACY;
    this.enforceStrictSNIHostChecking = enforceStrictSNIHostChecking;
    this.enableQueryRequestsQueuing = enableQueryRequestsQueuing;
    this.headerCacheSize = headerCacheSize;
  }

  public ServerConfig()
  {

  }

  @VisibleForTesting
  public ServerConfig(boolean enableQueryRequestsQueuing)
  {
    this.enableQueryRequestsQueuing = enableQueryRequestsQueuing;
  }

  @VisibleForTesting
  public ServerConfig(@NotNull ErrorResponseTransformStrategy errorResponseTransformStrategy)
  {
    this.errorResponseTransformStrategy = errorResponseTransformStrategy;
  }

  @JsonProperty
  @Min(1)
  private int numThreads = getDefaultNumThreads();

  @JsonProperty
  @Min(1)
  private int queueSize = Integer.MAX_VALUE;

  @JsonProperty
  private boolean enableRequestLimit = false;

  @JsonProperty
  @NotNull
  private Period maxIdleTime = new Period("PT5m");

  @JsonProperty
  @NotNull
  private HumanReadableDuration defaultQueryTimeout = HumanReadableDuration.ofMinutes(5);

  @JsonProperty
  @NotNull
  @HumanReadableBytesRange(min = 1)
  private HumanReadableBytes maxScatterGatherBytes = HumanReadableBytes.valueOf(Long.MAX_VALUE);

  @JsonProperty
  @Min(1)
  private int maxSubqueryRows = 100000;

  @JsonProperty
  private String maxSubqueryBytes = SubqueryGuardrailHelper.LIMIT_DISABLED_VALUE;

  @JsonProperty
  private boolean useNestedForUnknownTypeInSubquery = false;

  @JsonProperty
  @NotNull
  @HumanReadableDurationRange(min = 1)
  private HumanReadableDuration maxQueryTimeout = HumanReadableDuration.ofMillis(Long.MAX_VALUE);

  @JsonProperty
  @Min(0)
  private long maxNodeWorkBudgetMs = DEFAULT_MAX_NODE_WORK_BUDGET_MS;

  @JsonProperty
  private int maxRequestHeaderSize = 8 * 1024;

  @JsonProperty
  @NotNull
  private Period gracefulShutdownTimeout = Period.seconds(30);

  @JsonProperty
  @NotNull
  private Period unannouncePropagationDelay = Period.ZERO;

  /**
   * Deprecated alias of {@code druid.server.http.compression.gzip.inflateBufferSize}. Applies only if that property is
   * not set.
   */
  @Deprecated(since = "40.0.0", forRemoval = true)
  @JsonProperty
  @Nullable
  @Min(0)
  private Integer inflateBufferSize = null;

  /**
   * Deprecated alias of {@code druid.server.http.compression.gzip.level}. Applies only if that property is not set.
   */
  @Deprecated(since = "40.0.0", forRemoval = true)
  @JsonProperty
  @Nullable
  @Min(-1)
  @Max(9)
  private Integer compressionLevel = null;

  @JsonProperty
  @NotNull
  private HttpServerCompression compression = HttpServerCompression.DEFAULT;

  @JsonProperty
  private boolean enableForwardedRequestCustomizer = false;

  @JsonProperty
  @NotNull
  private List<String> allowedHttpMethods = ImmutableList.of();

  @JsonProperty("errorResponseTransform")
  @NotNull
  private ErrorResponseTransformStrategy errorResponseTransformStrategy = NoErrorResponseTransformStrategy.INSTANCE;

  @JsonProperty("contentSecurityPolicy")
  private String contentSecurityPolicy;

  @JsonProperty
  private boolean enableHSTS = false;

  @JsonProperty
  private boolean enableResponseIdentityHeaders = false;

  @JsonProperty
  @JsonDeserialize(using = UriComplianceDeserializer.class)
  @JsonSerialize(using = UriComplianceSerializer.class)
  private UriCompliance uriCompliance = UriCompliance.LEGACY;

  /**
   * This feature flag enables query requests queuing when admins want to reserve some threads for
   * non-query requests. This feature flag is not documented and will be removed in the future.
   */
  @JsonProperty
  private boolean enableQueryRequestsQueuing = true;

  @JsonProperty
  private boolean showDetailedJettyErrors = true;

  @JsonProperty
  private boolean enforceStrictSNIHostChecking = true;

  /**
   * Capacity of the header cache that Jetty's HTTP/1.1 parser keeps for each connection, used to reuse header fields
   * repeated across requests on a persistent connection. 0, the default, disables the cache. Jetty's shared static
   * cache of common header fields is used either way.
   */
  @JsonProperty
  @Min(0)
  private int headerCacheSize = DEFAULT_HEADER_CACHE_SIZE;

  public int getNumThreads()
  {
    return numThreads;
  }

  public int getQueueSize()
  {
    return queueSize;
  }

  public boolean isEnableRequestLimit()
  {
    return enableRequestLimit;
  }

  public Period getMaxIdleTime()
  {
    return maxIdleTime;
  }

  public long getDefaultQueryTimeout()
  {
    return defaultQueryTimeout.getDuration().toMillis();
  }

  public long getMaxScatterGatherBytes()
  {
    return maxScatterGatherBytes.getBytes();
  }

  public int getMaxSubqueryRows()
  {
    return maxSubqueryRows;
  }

  public String getMaxSubqueryBytes()
  {
    return maxSubqueryBytes;
  }

  public boolean isuseNestedForUnknownTypeInSubquery()
  {
    return useNestedForUnknownTypeInSubquery;
  }

  public long getMaxQueryTimeout()
  {
    return maxQueryTimeout.getDuration().toMillis();
  }

  public long getMaxNodeWorkBudgetMs()
  {
    return maxNodeWorkBudgetMs;
  }

  public int getMaxRequestHeaderSize()
  {
    return maxRequestHeaderSize;
  }

  public Period getGracefulShutdownTimeout()
  {
    return gracefulShutdownTimeout;
  }

  public Period getUnannouncePropagationDelay()
  {
    return unannouncePropagationDelay;
  }

  /**
   * Returns a copy of this config with {@link #getUnannouncePropagationDelay()} replaced by the given value.
   */
  public ServerConfig withUnannouncePropagationDelay(final Period newUnannouncePropagationDelay)
  {
    return withShutdownTimings(gracefulShutdownTimeout, newUnannouncePropagationDelay);
  }

  /**
   * Returns a copy of this config with {@link #getGracefulShutdownTimeout()} replaced by the given value.
   */
  public ServerConfig withGracefulShutdownTimeout(final Period newGracefulShutdownTimeout)
  {
    return withShutdownTimings(newGracefulShutdownTimeout, unannouncePropagationDelay);
  }

  private ServerConfig withShutdownTimings(
      final Period newGracefulShutdownTimeout,
      final Period newUnannouncePropagationDelay
  )
  {
    return new ServerConfig(
        numThreads,
        queueSize,
        enableRequestLimit,
        maxIdleTime,
        getDefaultQueryTimeout(),
        maxScatterGatherBytes.getBytes(),
        maxSubqueryRows,
        maxSubqueryBytes,
        useNestedForUnknownTypeInSubquery,
        getMaxQueryTimeout(),
        maxNodeWorkBudgetMs,
        maxRequestHeaderSize,
        newGracefulShutdownTimeout,
        newUnannouncePropagationDelay,
        getHttpServerCompression(),
        enableForwardedRequestCustomizer,
        allowedHttpMethods,
        showDetailedJettyErrors,
        errorResponseTransformStrategy,
        contentSecurityPolicy,
        enableHSTS,
        enableResponseIdentityHeaders,
        uriCompliance,
        enforceStrictSNIHostChecking,
        enableQueryRequestsQueuing,
        headerCacheSize
    );
  }

  /**
   * Sets the deprecated {@code compressionLevel} property when it is deserialized, and warns that it is deprecated.
   */
  @JsonProperty("compressionLevel")
  @SuppressWarnings("unused")
  private void setCompressionLevel(@Nullable final Integer compressionLevel)
  {
    if (compressionLevel != null) {
      new Logger(ServerConfig.class).warn(
          "Property[druid.server.http.compressionLevel] is deprecated and will be removed in a future release."
          + " Use [druid.server.http.compression.gzip.level] instead."
      );
    }
    this.compressionLevel = compressionLevel;
  }

  /**
   * Sets the deprecated {@code inflateBufferSize} property when it is deserialized, and warns that it is deprecated.
   */
  @JsonProperty("inflateBufferSize")
  @SuppressWarnings("unused")
  private void setInflateBufferSize(@Nullable final Integer inflateBufferSize)
  {
    if (inflateBufferSize != null) {
      new Logger(ServerConfig.class).warn(
          "Property[druid.server.http.inflateBufferSize] is deprecated and will be removed in a future release."
          + " Use [druid.server.http.compression.gzip.inflateBufferSize] instead."
      );
    }
    this.inflateBufferSize = inflateBufferSize;
  }

  /**
   * Response compression settings, with the deprecated {@code compressionLevel} and {@code inflateBufferSize}
   * properties applied to the gzip settings that {@code compression.gzip} does not set.
   */
  @JsonIgnore
  public HttpServerCompression getHttpServerCompression()
  {
    final HttpServerCompression.Gzip gzip = compression.getGzip();
    final Integer level = gzip.level() == null ? compressionLevel : gzip.level();
    final Integer inflate = gzip.inflateBufferSize() == null ? inflateBufferSize : gzip.inflateBufferSize();
    if (Objects.equals(level, gzip.level()) && Objects.equals(inflate, gzip.inflateBufferSize())) {
      return compression;
    }
    return new HttpServerCompression(
        compression.getCodecNames(),
        compression.getZstd(),
        new HttpServerCompression.Gzip(level, inflate)
    );
  }

  public boolean isEnableForwardedRequestCustomizer()
  {
    return enableForwardedRequestCustomizer;
  }

  public boolean isShowDetailedJettyErrors()
  {
    return showDetailedJettyErrors;
  }

  public ErrorResponseTransformStrategy getErrorResponseTransformStrategy()
  {
    return errorResponseTransformStrategy;
  }

  @NotNull
  public List<String> getAllowedHttpMethods()
  {
    return allowedHttpMethods;
  }

  public String getContentSecurityPolicy()
  {
    return contentSecurityPolicy;
  }

  public boolean isEnableHSTS()
  {
    return enableHSTS;
  }

  public boolean isEnableResponseIdentityHeaders()
  {
    return enableResponseIdentityHeaders;
  }

  public boolean isEnableQueryRequestsQueuing()
  {
    return enableQueryRequestsQueuing;
  }

  public UriCompliance getUriCompliance()
  {
    return uriCompliance;
  }

  public boolean isEnforceStrictSNIHostChecking()
  {
    return enforceStrictSNIHostChecking;
  }

  public int getHeaderCacheSize()
  {
    return headerCacheSize;
  }

  @Override
  public boolean equals(Object o)
  {
    if (this == o) {
      return true;
    }
    if (o == null || getClass() != o.getClass()) {
      return false;
    }
    ServerConfig that = (ServerConfig) o;
    return numThreads == that.numThreads &&
           queueSize == that.queueSize &&
           enableRequestLimit == that.enableRequestLimit &&
           Objects.equals(defaultQueryTimeout, that.defaultQueryTimeout) &&
           maxSubqueryRows == that.maxSubqueryRows &&
           Objects.equals(maxSubqueryBytes, that.maxSubqueryBytes) &&
           useNestedForUnknownTypeInSubquery == that.useNestedForUnknownTypeInSubquery &&
           Objects.equals(maxQueryTimeout, that.maxQueryTimeout) &&
           maxNodeWorkBudgetMs == that.maxNodeWorkBudgetMs &&
           maxRequestHeaderSize == that.maxRequestHeaderSize &&
           Objects.equals(inflateBufferSize, that.inflateBufferSize) &&
           Objects.equals(compressionLevel, that.compressionLevel) &&
           compression.equals(that.compression) &&
           enableForwardedRequestCustomizer == that.enableForwardedRequestCustomizer &&
           showDetailedJettyErrors == that.showDetailedJettyErrors &&
           maxIdleTime.equals(that.maxIdleTime) &&
           maxScatterGatherBytes.equals(that.maxScatterGatherBytes) &&
           gracefulShutdownTimeout.equals(that.gracefulShutdownTimeout) &&
           unannouncePropagationDelay.equals(that.unannouncePropagationDelay) &&
           allowedHttpMethods.equals(that.allowedHttpMethods) &&
           errorResponseTransformStrategy.equals(that.errorResponseTransformStrategy) &&
           Objects.equals(contentSecurityPolicy, that.getContentSecurityPolicy()) &&
           enableHSTS == that.enableHSTS &&
           enableResponseIdentityHeaders == that.enableResponseIdentityHeaders &&
           enableQueryRequestsQueuing == that.enableQueryRequestsQueuing &&
           Objects.equals(uriCompliance, that.uriCompliance) &&
           enforceStrictSNIHostChecking == that.enforceStrictSNIHostChecking &&
           headerCacheSize == that.headerCacheSize;
  }

  @Override
  public int hashCode()
  {
    return Objects.hash(
        numThreads,
        queueSize,
        enableRequestLimit,
        maxIdleTime,
        defaultQueryTimeout,
        maxScatterGatherBytes,
        maxSubqueryRows,
        maxSubqueryBytes,
        useNestedForUnknownTypeInSubquery,
        maxQueryTimeout,
        maxNodeWorkBudgetMs,
        maxRequestHeaderSize,
        gracefulShutdownTimeout,
        unannouncePropagationDelay,
        inflateBufferSize,
        compressionLevel,
        compression,
        enableForwardedRequestCustomizer,
        allowedHttpMethods,
        errorResponseTransformStrategy,
        showDetailedJettyErrors,
        contentSecurityPolicy,
        enableHSTS,
        enableResponseIdentityHeaders,
        enableQueryRequestsQueuing,
        uriCompliance,
        enforceStrictSNIHostChecking,
        headerCacheSize
    );
  }

  @Override
  public String toString()
  {
    return "ServerConfig{" +
           "numThreads=" + numThreads +
           ", queueSize=" + queueSize +
           ", enableRequestLimit=" + enableRequestLimit +
           ", maxIdleTime=" + maxIdleTime +
           ", defaultQueryTimeout=" + defaultQueryTimeout +
           ", maxScatterGatherBytes=" + maxScatterGatherBytes +
           ", maxSubqueryRows=" + maxSubqueryRows +
           ", maxSubqueryBytes=" + maxSubqueryBytes +
           ", useNestedForUnknownTypeInSubquery=" + useNestedForUnknownTypeInSubquery +
           ", maxQueryTimeout=" + maxQueryTimeout +
           ", maxNodeWorkBudgetMs=" + maxNodeWorkBudgetMs +
           ", maxRequestHeaderSize=" + maxRequestHeaderSize +
           ", gracefulShutdownTimeout=" + gracefulShutdownTimeout +
           ", unannouncePropagationDelay=" + unannouncePropagationDelay +
           ", inflateBufferSize=" + inflateBufferSize +
           ", compressionLevel=" + compressionLevel +
           ", compression=" + compression +
           ", enableForwardedRequestCustomizer=" + enableForwardedRequestCustomizer +
           ", allowedHttpMethods=" + allowedHttpMethods +
           ", errorResponseTransformStrategy=" + errorResponseTransformStrategy +
           ", showDetailedJettyErrors=" + showDetailedJettyErrors +
           ", contentSecurityPolicy=" + contentSecurityPolicy +
           ", enableHSTS=" + enableHSTS +
           ", enableResponseIdentityHeaders=" + enableResponseIdentityHeaders +
           ", enableQueryRequestsQueuing=" + enableQueryRequestsQueuing +
           ", uriCompliance=" + uriCompliance +
           ", enforceStrictSNIHostChecking=" + enforceStrictSNIHostChecking +
           ", headerCacheSize=" + headerCacheSize +
           '}';
  }

  public static int getDefaultNumThreads()
  {
    return Math.max(10, (Runtime.getRuntime().availableProcessors() * 17) / 16 + 2) + 30;
  }

  public static int getNumThreadsFromProperties(Properties properties)
  {
    final String value = properties.getProperty("druid.server.http.numThreads");
    return value == null ? getDefaultNumThreads() : Integer.parseInt(value);
  }

  public static int getDefaultMaxConcurrentRequests(int numThreads)
  {
    return Math.max(1, Math.max(numThreads - 4, (int) (numThreads * 0.8)));
  }

  public static class UriComplianceDeserializer extends JsonDeserializer<UriCompliance>
  {
    @Override
    public UriCompliance deserialize(JsonParser p, DeserializationContext ctxt) throws IOException
    {
      String value = p.getValueAsString();
      return UriCompliance.valueOf(value);
    }
  }

  public static class UriComplianceSerializer extends JsonSerializer<UriCompliance>
  {
    @Override
    public void serialize(UriCompliance value, JsonGenerator gen, SerializerProvider serializers) throws IOException
    {
      gen.writeString(value.getName());
    }
  }
}
