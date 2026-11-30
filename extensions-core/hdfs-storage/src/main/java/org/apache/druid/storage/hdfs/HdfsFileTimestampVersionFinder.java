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

import com.google.inject.Inject;
import org.apache.druid.data.SearchableVersionedDataFinder;
import org.apache.druid.guice.Hdfs;
import org.apache.druid.java.util.common.RetryUtils;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.PathFilter;

import javax.annotation.Nullable;
import java.io.IOException;
import java.net.URI;
import java.util.regex.Pattern;

public class HdfsFileTimestampVersionFinder extends HdfsDataSegmentPuller implements SearchableVersionedDataFinder<URI>
{
  @Inject
  public HdfsFileTimestampVersionFinder(@Hdfs Configuration config)
  {
    super(config);
  }

  private URI mostRecentInDir(final Path dir, final Pattern pattern) throws IOException
  {
    final PathFilter filter = new PathFilter()
    {
      @Override
      public boolean accept(Path path)
      {
        return pattern == null || pattern.matcher(path.getName()).matches();
      }
    };
    long modifiedTime = Long.MIN_VALUE;
    URI mostRecentURI = null;
    // The FileSystem returned by Path#getFileSystem is shared JVM-wide through FileSystem.CACHE by
    // default, and must not be closed, since that would make concurrent HDFS operations in the same
    // JVM fail with "Filesystem closed". It is only a fresh, callee-owned instance when caching is
    // disabled for the path's scheme (fs.<scheme>.impl.disable.cache = true), in which case it must
    // be closed to avoid leaking HDFS client resources.
    final boolean ownFileSystem = HdfsFileSystems.isCachingDisabled(dir, config);
    final FileSystem fs = dir.getFileSystem(config);
    try {
      for (FileStatus status : fs.listStatus(dir, filter)) {
        if (status.isFile()) {
          final long thisModifiedTime = status.getModificationTime();
          if (thisModifiedTime >= modifiedTime) {
            modifiedTime = thisModifiedTime;
            mostRecentURI = status.getPath().toUri();
          }
        }
      }
    }
    finally {
      HdfsFileSystems.closeIfOwned(ownFileSystem, fs);
    }
    return mostRecentURI;
  }

  /**
   * Returns the latest modified file at the uri of interest.
   *
   * @param uri     Either a directory or a file on HDFS. If it is a file, the parent directory will be searched.
   * @param pattern A pattern matcher for file names in the directory of interest. Passing `null` results in matching any file in the directory.
   *
   * @return The URI of the file with the most recent modified timestamp.
   */
  @Override
  public URI getLatestVersion(final URI uri, final @Nullable Pattern pattern)
  {
    final Path path = new Path(uri);
    try {
      return RetryUtils.retry(
          () -> {
            // Same ownership reasoning as in mostRecentInDir: close the FileSystem only when caching
            // is disabled for the path's scheme and the instance is therefore owned by this call.
            final boolean ownFileSystem = HdfsFileSystems.isCachingDisabled(path, config);
            final FileSystem fs = path.getFileSystem(config);

            try {
              if (fs.exists(path)) {
                FileStatus fileStatus = fs.getFileStatus(path);
                return mostRecentInDir(fileStatus.isDirectory() ? path : path.getParent(), pattern);
              } else {
                return null;
              }
            }
            finally {
              HdfsFileSystems.closeIfOwned(ownFileSystem, fs);
            }
          },
          shouldRetryPredicate(),
          DEFAULT_RETRY_COUNT
      );
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }
}
