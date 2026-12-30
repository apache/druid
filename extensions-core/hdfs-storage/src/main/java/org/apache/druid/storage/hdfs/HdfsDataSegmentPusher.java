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

package org.apache.druid.storage.hdfs;

import com.google.common.base.Preconditions;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.base.Throwables;
import com.google.common.collect.ImmutableMap;
import com.google.inject.Inject;
import org.apache.druid.common.utils.UUIDUtils;
import org.apache.druid.guice.Hdfs;
import org.apache.druid.java.util.common.FileUtils;
import org.apache.druid.java.util.common.IOE;
import org.apache.druid.java.util.common.RetryUtils;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.emitter.service.ServiceEmitter;
import org.apache.druid.java.util.emitter.service.ServiceMetricEvent;
import org.apache.druid.segment.SegmentUtils;
import org.apache.druid.segment.loading.DataSegmentPusher;
import org.apache.druid.segment.loading.DeepStorageSegmentConfig;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.utils.CompressionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.HadoopFsWrapper;
import org.apache.hadoop.fs.Path;
import org.joda.time.format.ISODateTimeFormat;

import javax.annotation.Nullable;
import java.io.File;
import java.io.IOException;
import java.net.URI;
import java.util.Map;

/**
 *
 */
public class HdfsDataSegmentPusher implements DataSegmentPusher
{
  private static final Logger log = new Logger(HdfsDataSegmentPusher.class);

  private static final CompressionUtils.Format DEFAULT_COMPRESSION_FORMAT = CompressionUtils.Format.ZIP;

  private final HdfsDataSegmentPusherConfig config;
  private final Configuration hadoopConfig;
  @Nullable
  private final ServiceEmitter emitter;
  private final CompressionUtils.Format compressionFormat;

  // We lazily initialize fullQualifiedStorageDirectory to avoid potential issues with Hadoop namenode HA.
  // Please see https://github.com/apache/druid/pull/5684
  private final Supplier<String> fullyQualifiedStorageDirectory;

  public HdfsDataSegmentPusher(
      HdfsDataSegmentPusherConfig config,
      @Hdfs Configuration hadoopConfig
  )
  {
    this(config, hadoopConfig, null, new DeepStorageSegmentConfig());
  }

  public HdfsDataSegmentPusher(
      HdfsDataSegmentPusherConfig config,
      @Hdfs Configuration hadoopConfig,
      @Nullable ServiceEmitter emitter
  )
  {
    this(config, hadoopConfig, emitter, new DeepStorageSegmentConfig());
  }

  @Inject
  public HdfsDataSegmentPusher(
      HdfsDataSegmentPusherConfig config,
      @Hdfs Configuration hadoopConfig,
      @Nullable ServiceEmitter emitter,
      DeepStorageSegmentConfig deepStorageConfig
  )
  {
    this.config = config;
    this.hadoopConfig = hadoopConfig;
    this.emitter = emitter;
    this.compressionFormat = deepStorageConfig.getEffectiveCompressionFormat(
        DEFAULT_COMPRESSION_FORMAT,
        CompressionUtils.Format.ZIP,
        CompressionUtils.Format.LZ4,
        CompressionUtils.Format.NONE
    );
    Path storageDir = new Path(config.getStorageDirectory());
    this.fullyQualifiedStorageDirectory = Suppliers.memoize(
        () -> {
          // FileSystem#newInstance always creates a fresh client; go through the handle instead,
          // so the shared FileSystem.CACHE instance is used (and never closed) in the default
          // configuration, and a fresh instance is closed right after use when caching is
          // disabled for the path's scheme.
          try (final HdfsFileSystemHandle handle = HdfsFileSystemHandle.open(storageDir, hadoopConfig)) {
            return handle.get()
                         .makeQualified(storageDir)
                         .toUri()
                         .toString();
          }
          catch (Exception e) {
            throw new RuntimeException(e);
          }
        }
    );
  }

  @Override
  public DataSegment push(final File inDir, final DataSegment segment, final boolean useUniquePath) throws IOException
  {
    // For HDFS, useUniquePath does not affect the directory tree but instead affects the filename, which is of the form
    // '{partitionNum}_index.zip' without unique paths and '{partitionNum}_{UUID}_index.zip' with unique paths.
    final String storageDir = this.getStorageDir(segment, false);
    final int binaryVersion = SegmentUtils.getVersionFromDir(inDir);
    final CompressionUtils.Format format = getCompressionFormat(binaryVersion);

    final String storageDirectory = fullyQualifiedStorageDirectory.get();

    // Give each retry its own UUID so it cannot reuse an incomplete directory if cleanup failed.
    final Supplier<String> outIndexFilePath = () -> StringUtils.format(
        "%s/%s/%d_%sindex%s",
        storageDirectory,
        storageDir,
        segment.getShardSpec().getPartitionNum(),
        useUniquePath ? DataSegmentPusher.generateUniquePath() + "_" : "",
        format.getSuffix()
    );

    return pushToFilePathWithRetry(
        inDir,
        segment.withBinaryVersion(binaryVersion),
        outIndexFilePath,
        format,
        useUniquePath
    );
  }

  @Override
  public DataSegment pushToPath(File inDir, DataSegment segment, String storageDirSuffix) throws IOException
  {
    final int binaryVersion = SegmentUtils.getVersionFromDir(inDir);
    final CompressionUtils.Format format = getCompressionFormat(binaryVersion);
    final String outIndexFilePath;

    if (storageDirSuffix.endsWith("index.zip") || storageDirSuffix.endsWith("index.lz4")) {
      outIndexFilePath = StringUtils.format("%s/%s", fullyQualifiedStorageDirectory.get(), storageDirSuffix);
    } else {
      final String suffix = format.getSuffix();

      outIndexFilePath = StringUtils.format(
        "%s/%s/%d_index%s",
        fullyQualifiedStorageDirectory.get(),
        storageDirSuffix.replace(':', '_'),
        segment.getShardSpec().getPartitionNum(),
        suffix
      );
    }

    return pushToFilePathWithRetry(
        inDir,
        segment.withBinaryVersion(binaryVersion),
        () -> outIndexFilePath,
        format,
        false
    );
  }

  /**
   * The format to push a segment of {@code binaryVersion} with: the configured one, unless that version does not
   * accept external compression, in which case {@link CompressionUtils.Format#NONE}.
   */
  private CompressionUtils.Format getCompressionFormat(int binaryVersion)
  {
    return SegmentUtils.supportsExternalCompression(binaryVersion) ? compressionFormat : CompressionUtils.Format.NONE;
  }

  private DataSegment pushToFilePathWithRetry(
      File inDir,
      DataSegment segment,
      final Supplier<String> outIndexFilePath,
      CompressionUtils.Format format,
      final boolean useUniquePath
  ) throws IOException
  {
    // Retry any HDFS errors that occur, up to 5 times.
    try {
      final long startTime = System.currentTimeMillis();

      final DataSegment result = RetryUtils.retry(
          () -> pushToFilePath(inDir, segment, outIndexFilePath.get(), format, useUniquePath),
          exception -> exception instanceof Exception,
          5
      );

      emitMetrics(format, result.getSize(), System.currentTimeMillis() - startTime);

      return result;
    }
    catch (Exception e) {
      Throwables.throwIfInstanceOf(e, IOException.class);
      Throwables.throwIfInstanceOf(e, RuntimeException.class);
      throw new RuntimeException(e);
    }
  }

  private void emitMetrics(CompressionUtils.Format format, long size, long duration)
  {
    if (emitter == null) {
      return;
    }

    final ServiceMetricEvent.Builder metricBuilder = ServiceMetricEvent.builder();
    metricBuilder.setDimension("format", format);
    emitter.emit(metricBuilder.setMetric("hdfs/push/size", size));
    emitter.emit(metricBuilder.setMetric("hdfs/push/duration", duration));
  }

  private DataSegment pushToFilePath(
      File inDir,
      DataSegment segment,
      String outIndexFilePath,
      CompressionUtils.Format format,
      final boolean useUniquePath
  ) throws IOException
  {
    log.debug(
        "Copying segment[%s] to HDFS at location[%s]",
        segment.getId(),
        outIndexFilePath
    );
    final Path outIndexPath = new Path(outIndexFilePath);
    // Replicas can race on shared paths. Only UUID paths can skip the rename, which costs a full copy on S3A.
    final Path writePath = useUniquePath ? outIndexPath : new Path(StringUtils.format(
        "%s/%s/%s/%s_index%s",
        fullyQualifiedStorageDirectory.get(),
        segment.getDataSource(),
        UUIDUtils.generateUuid(),
        segment.getShardSpec().getPartitionNum(),
        format.getSuffix()
    ));
    try (final HdfsFileSystemHandle handle = HdfsFileSystemHandle.open(writePath, hadoopConfig)) {
      final FileSystem fs = handle.get();
      boolean success = false;
      final long size;
      final DataSegment dataSegment;
      try {
        fs.mkdirs(writePath.getParent());

        log.debug("Copying files from[%s] to [%s]", inDir, writePath);

        if (format == CompressionUtils.Format.NONE) {
          fs.copyFromLocalFile(false, true, new Path(inDir.toURI()), writePath);
          if (useUniquePath) {
            verifyCopiedDirectories(fs, inDir, writePath);
          }
          size = FileUtils.getFileSize(inDir);
        } else {
          try (FSDataOutputStream out = fs.create(writePath)) {
            size = format.compressDirectory(inDir, out);
          }
        }

        dataSegment = segment.withLoadSpec(makeLoadSpec(outIndexPath.toUri()))
                             .withSize(size);

        if (!useUniquePath) {
          fs.mkdirs(outIndexPath.getParent());
          copyFilesWithChecks(fs, writePath, outIndexPath);
        }
        success = true;
      }
      catch (IOException e) {
        log.error(e, "Failed to push segment[%s] to HDFS at location[%s]", segment.getId(), outIndexFilePath);
        throw e;
      }
      finally {
        if (!useUniquePath || !success) {
          // The parent of a unique segment is shared with other segments.
          final Path cleanupPath = useUniquePath ? writePath : writePath.getParent();
          try {
            if (fs.exists(cleanupPath) && !fs.delete(cleanupPath, true)) {
              log.error("Failed to delete path[%s]", cleanupPath);
            }
          }
          catch (IOException ex) {
            log.error(ex, "Failed to delete path[%s]", cleanupPath);
          }
        }
      }

      return dataSegment;
    }
  }

  // Hadoop can silently discard a false mkdirs result, including for a nested directory.
  // Direct writes have no subsequent rename to detect a missing destination.
  private static void verifyCopiedDirectories(final FileSystem fs, final File source, final Path target) throws IOException
  {
    if (!fs.getFileStatus(target).isDirectory()) {
      throw new IOE("Expected segment directory at [%s]", target);
    }
    final File[] directories = source.listFiles(File::isDirectory);
    if (directories == null) {
      throw new IOE("Unable to list segment directory [%s]", source);
    }
    for (final File directory : directories) {
      verifyCopiedDirectories(fs, directory, new Path(target, directory.getName()));
    }
  }

  private void copyFilesWithChecks(final FileSystem fs, final Path from, final Path to) throws IOException
  {
    if (!HadoopFsWrapper.rename(fs, from, to)) {
      if (fs.exists(to)) {
        log.info(
            "Unable to rename temp file [%s] to segment path [%s], it may have already been pushed by a replica task.",
            from,
            to
        );
      } else {
        throw new IOE("Failed to rename temp file [%s] and final segment path [%s] is not present.", from, to);
      }
    }
  }

  @Override
  public Map<String, Object> makeLoadSpec(URI finalIndexZipFilePath)
  {
    return ImmutableMap.of("type", "hdfs", "path", finalIndexZipFilePath.toString());
  }

  /**
   * Due to https://issues.apache.org/jira/browse/HDFS-13 ":" are not allowed in
   * path names. So we format paths differently for HDFS.
   */

  @Override
  public String getStorageDir(DataSegment segment, boolean useUniquePath)
  {
    // This is only called by HdfsDataSegmentPusher.push(), which will always set useUniquePath to false since any
    // 'uniqueness' will be applied not to the directory but to the filename along with the shard number. This is done
    // to avoid performance issues due to excessive HDFS directories. Hence useUniquePath is ignored here and we
    // expect it to be false.
    Preconditions.checkArgument(
        !useUniquePath,
        "useUniquePath must be false for HdfsDataSegmentPusher.getStorageDir()"
    );

    return JOINER.join(
        segment.getDataSource(),
        StringUtils.format(
            "%s_%s",
            segment.getInterval().getStart().toString(ISODateTimeFormat.basicDateTime()),
            segment.getInterval().getEnd().toString(ISODateTimeFormat.basicDateTime())
        ),
        segment.getVersion().replace(':', '_')
    );
  }
}
