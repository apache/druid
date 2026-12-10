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

package org.apache.druid.segment.loading;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.annotation.JsonProperty;
import com.google.common.base.Preconditions;
import org.apache.druid.java.util.common.IAE;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.utils.CompressionUtils;

import javax.annotation.Nullable;
import java.util.Arrays;

/**
 * The {@code druid.storage} properties that describe how segments are laid out in deep storage rather than how to
 * reach it, and so are shared by every {@link DataSegmentPusher} instead of belonging to any one of them. Currently
 * that is {@code druid.storage.compressionFormat} and deprecated {@code druid.storage.zip}, but anything else that is
 * a property of the layout rather than of a particular deep storage belongs here too.
 * <p>
 * This is bound once in core, by {@code LocalDataStorageDruidModule}, instead of once per deep storage
 * implementation, so that these properties mean the same thing whatever {@code druid.storage.type} is set to, and so
 * that each implementation does not have to redeclare them in its own config class. Any single-implementation
 * property still belongs in that implementation's own config, next to its bucket and credentials.
 * <p>
 * Values here are deliberately tri-state: when a property is unset, the getter falls back to the default the calling
 * implementation passes in, since those defaults differ per implementation.
 * <p>
 * The compression format applies only to segment versions that accept external compression, per
 * {@link org.apache.druid.segment.SegmentUtils#supportsExternalCompression}. Pushers write other segments, such
 * as V10, uncompressed whatever is configured here.
 */
public class DeepStorageSegmentConfig
{
  private static final Logger log = new Logger(DeepStorageSegmentConfig.class);

  /**
   * Deprecated configuration property retained as an always-null serialization placeholder so that
   * {@link org.apache.druid.guice.JsonConfigurator} can validate its field annotation. The creator parameter
   * below consumes legacy {@code zip} input and derives {@code compressionFormat} from it.
   */
  @JsonProperty("zip")
  @JsonInclude(JsonInclude.Include.NON_NULL)
  @Deprecated
  @Nullable
  private final Boolean zip = null;

  @JsonProperty("compressionFormat")
  @Nullable
  private final CompressionUtils.Format compressionFormat;

  @JsonCreator
  public DeepStorageSegmentConfig(
      @JsonProperty("zip") @Nullable Boolean zip,
      @JsonProperty("compressionFormat") @Nullable CompressionUtils.Format compressionFormat
  )
  {
    if (zip != null) {
      log.warn("druid.storage.zip is deprecated, use druid.storage.compressionFormat instead.");
    }
    if (compressionFormat != null) {
      this.compressionFormat = compressionFormat;
    } else if (zip != null) {
      this.compressionFormat = zip ? CompressionUtils.Format.ZIP : CompressionUtils.Format.NONE;
    } else {
      this.compressionFormat = null;
    }
  }

  public DeepStorageSegmentConfig()
  {
    this(null, null);
  }

  /**
   * Resolves the effective compression format to use, falling back to {@code defaultFormat} when neither
   * {@code druid.storage.compressionFormat} nor {@code druid.storage.zip} has been set.
   * <p>
   * When {@code supportedFormats} is non-empty, throws {@link IAE} if the resolved format is not among them.
   */
  public CompressionUtils.Format getEffectiveCompressionFormat(
      CompressionUtils.Format defaultFormat,
      CompressionUtils.Format... supportedFormats
  )
  {
    Preconditions.checkNotNull(defaultFormat, "defaultFormat");
    final CompressionUtils.Format resolved = compressionFormat != null ? compressionFormat : defaultFormat;
    if (supportedFormats.length > 0 && !Arrays.asList(supportedFormats).contains(resolved)) {
      throw new IAE(
          "Compression format [%s] is not supported. Supported formats: %s",
          resolved,
          Arrays.toString(supportedFormats)
      );
    }
    return resolved;
  }

  @JsonProperty("compressionFormat")
  @Nullable
  public CompressionUtils.Format getCompressionFormat()
  {
    return compressionFormat;
  }
}
