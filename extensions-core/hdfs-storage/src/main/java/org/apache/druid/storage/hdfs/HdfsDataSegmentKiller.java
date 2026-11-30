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
import com.google.common.base.Strings;
import com.google.inject.Inject;
import org.apache.commons.lang3.StringUtils;
import org.apache.druid.guice.Hdfs;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.emitter.EmittingLogger;
import org.apache.druid.segment.loading.DataSegmentKiller;
import org.apache.druid.segment.loading.SegmentLoadingException;
import org.apache.druid.timeline.DataSegment;
import org.apache.druid.utils.CompressionUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import javax.annotation.Nullable;
import java.io.IOException;

public class HdfsDataSegmentKiller implements DataSegmentKiller
{
  private static final EmittingLogger log = new EmittingLogger(HdfsDataSegmentKiller.class);

  private static final String PATH_KEY = "path";

  private final Configuration config;

  @Nullable
  private final Path storageDirectory;

  @Inject
  public HdfsDataSegmentKiller(@Hdfs final Configuration config, final HdfsDataSegmentPusherConfig pusherConfig)
  {
    this.config = config;

    if (!Strings.isNullOrEmpty(pusherConfig.getStorageDirectory())) {
      this.storageDirectory = new Path(pusherConfig.getStorageDirectory());
    } else {
      this.storageDirectory = null;
    }
  }

  private static Path getPath(DataSegment segment)
  {
    return new Path(String.valueOf(segment.getLoadSpec().get(PATH_KEY)));
  }

  private static boolean isUncompressedDirectorySegment(final String filename)
  {
    if ("index".equals(filename)) {
      return true;
    }
    final String[] segmentParts = filename.split("_");
    return segmentParts.length >= 2
           && segmentParts.length <= 3
           && StringUtils.isNumeric(segmentParts[0])
           && "index".equals(segmentParts[segmentParts.length - 1]);
  }

  @Override
  public void kill(DataSegment segment) throws SegmentLoadingException
  {
    final Path segmentPath = getPath(segment);
    log.info("Killing segment[%s] mapped to path[%s]", segment.getId(), segmentPath);

    // The FileSystem returned by Path#getFileSystem is shared JVM-wide through FileSystem.CACHE by
    // default, and must not be closed, since that would make concurrent HDFS operations in the same
    // JVM fail with "Filesystem closed". It is only a fresh, callee-owned instance when caching is
    // disabled for the path's scheme (fs.<scheme>.impl.disable.cache = true), in which case it must
    // be closed to avoid leaking HDFS client resources.
    final boolean ownFileSystem = HdfsFileSystems.isCachingDisabled(segmentPath, config);

    try {
      final FileSystem fs = segmentPath.getFileSystem(config);

      try {
        final String filename = segmentPath.getName();
        final CompressionUtils.Format compressionFormat = CompressionUtils.Format.fromFileName(filename);

        final String nameWithoutExtension = compressionFormat == null
          ? filename
          : filename.substring(0, filename.length() - compressionFormat.getSuffix().length());

        final boolean hasSupportedCompressionFormat =
          compressionFormat == CompressionUtils.Format.ZIP
            || compressionFormat == CompressionUtils.Format.LZ4;

        final boolean hasNoExtension = compressionFormat == null;

        if (!hasNoExtension && !hasSupportedCompressionFormat) {
          throw new SegmentLoadingException("Unknown file type[%s]", segmentPath);
        }

        if (hasNoExtension && !isUncompressedDirectorySegment(filename)) {
          throw new SegmentLoadingException("Unknown file type[%s]", segmentPath);
        }

        if (!fs.exists(segmentPath)) {
          log.warn("Segment path [%s] does not exist", segmentPath);
          return;
        }

        final boolean isUncompressed = fs.getFileStatus(segmentPath).isDirectory();

        if (isUncompressed) {
          if (!isUncompressedDirectorySegment(nameWithoutExtension)) {
            throw new SegmentLoadingException("Unknown directory segment path[%s]", segmentPath);
          }
        } else {
          if ((compressionFormat != CompressionUtils.Format.ZIP && compressionFormat != CompressionUtils.Format.LZ4)) {
            throw new SegmentLoadingException("Segment path [%s] is not a directory", segmentPath);
          }
        }

        // There are 3 supported path formats for each segment compression format:
        //    - hdfs://nn1/hdfs_base_directory/data_source_name/interval/version/shardNum/index.zip
        //    - hdfs://nn1/hdfs_base_directory/data_source_name/interval/version/shardNum_index.zip
        //    - hdfs://nn1/hdfs_base_directory/data_source_name/interval/version/shardNum_UUID_index.zip
        // The same formats with an index.lz4 suffix or without suffix (uncompressed directory) are also supported.
        final String[] segmentParts = nameWithoutExtension.split("_");

        Path descriptorPath = new Path(segmentPath.getParent(), "descriptor.json");
        if (segmentParts.length > 1) {
          Preconditions.checkState(
              segmentParts.length <= 3 &&
              StringUtils.isNumeric(segmentParts[0]) &&
              "index".equals(segmentParts[segmentParts.length - 1]),
              "Unexpected segmentPath format [%s]", segmentPath
          );

          descriptorPath = new Path(
              segmentPath.getParent(),
              org.apache.druid.java.util.common.StringUtils.format(
                  "%s_%sdescriptor.json",
                  segmentParts[0],
                  segmentParts.length == 2 ? "" : segmentParts[1] + "_"
              )
          );
        }

        if (!fs.delete(segmentPath, isUncompressed)) {
          throw new SegmentLoadingException("Unable to kill segment, failed to delete [%s]", segmentPath.toString());
        }

        // descriptor.json is a file to store segment metadata in deep storage. This file is deprecated and not stored
        // anymore, but we still delete them if exists.
        fs.delete(descriptorPath, false);

        removeEmptyParentDirectories(fs, segmentPath, segmentParts.length > 1 ? 2 : 3);
      }
      finally {
        HdfsFileSystems.closeIfOwned(ownFileSystem, fs);
      }
    }
    catch (IOException e) {
      throw new SegmentLoadingException(e, "Unable to kill segment");
    }
  }

  @Override
  public void killAll() throws IOException
  {
    if (storageDirectory == null) {
      throw new ISE("Cannot delete all segment files since druid.storage.storageDirectory is not set.");
    }

    log.info("Deleting all segment files from hdfs dir [%s].", storageDirectory.toUri().toString());
    final FileSystem fs = storageDirectory.getFileSystem(config);
    fs.delete(storageDirectory, true);
  }

  private void removeEmptyParentDirectories(final FileSystem fs, final Path segmentPath, final int depth)
  {
    Path path = segmentPath;
    try {
      for (int i = 1; i <= depth; i++) {
        path = path.getParent();
        if (fs.listStatus(path).length != 0 || !fs.delete(path, false)) {
          break;
        }
      }
    }
    catch (Exception e) {
      log.makeAlert(e, "uncaught exception during segment killer").emit();
    }
  }

  @Override
  public void killRecursively(String relativePath) throws IOException
  {
    final Path dirToDelete = constructHdfsDeletePath(relativePath);
    if (dirToDelete == null) {
      return;
    }

    final FileSystem fs = dirToDelete.getFileSystem(config);
    if (!fs.exists(dirToDelete)) {
      return;
    }
    log.info("Deleting deep storage directory[%s]", dirToDelete);
    if (!fs.delete(dirToDelete, true)) {
      throw new IOException("Failed to delete deep storage directory[" + dirToDelete + "].");
    }
  }

  /**
   * Construct a path to delete from HDFS. Returns null if the path is invalid.
   * Replicates how {@link HdfsDataSegmentPusher#pushToPath} handles ':', by replacing that with '_'.
   */
  @Nullable
  private Path constructHdfsDeletePath(String relativePath)
  {
    if (Strings.isNullOrEmpty(relativePath)) {
      log.warn("Skipping deep storage directory kill: relative path is empty");
      return null;
    }
    if (relativePath.charAt(0) == '/') {
      log.warn("Skipping deep storage directory kill: relative path must not be absolute, got [%s]", relativePath);
      return null;
    }
    if (relativePath.indexOf('\\') >= 0) {
      log.warn("Skipping deep storage directory kill: backslash not allowed in path [%s]", relativePath);
      return null;
    }
    for (String segment : StringUtils.splitPreserveAllTokens(relativePath, '/')) {
      if (segment.isEmpty() || "..".equals(segment)) {
        log.warn("Skipping deep storage directory kill: invalid path[%s]", relativePath);
        return null;
      }
    }

    if (storageDirectory == null) {
      log.warn("Skipping deep storage directory kill: storage directory not configured");
      return null;
    }

    final String hdfsRelativePath = relativePath.replace(':', '_');
    final String storageDirectoryString = storageDirectory.toString();
    final String sep = storageDirectoryString.endsWith(Path.SEPARATOR) ? "" : Path.SEPARATOR;
    return new Path(storageDirectoryString + sep + hdfsRelativePath);
  }
}
