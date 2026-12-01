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

import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import javax.annotation.Nullable;
import java.io.IOException;

/**
 * Helpers to manage the ownership of {@link FileSystem} instances returned by
 * {@link Path#getFileSystem(Configuration)}.
 *
 * By default, such an instance is shared and cached JVM-wide through {@code FileSystem.CACHE} and must
 * not be closed by the callee: closing it makes concurrent users of the same instance fail with
 * {@code java.io.IOException: Filesystem closed}. However, when Hadoop's caching is disabled for the
 * path's scheme via {@code fs.<scheme>.impl.disable.cache = true}, every call returns a fresh instance
 * that nobody else tracks, and the callee is responsible for closing it to avoid leaking client
 * threads and sockets.
 */
final class HdfsFileSystems
{
  private static final Logger log = new Logger(HdfsFileSystems.class);

  private HdfsFileSystems()
  {
  }

  /**
   * Returns true if Hadoop's FileSystem caching is disabled for the scheme of the given path, i.e.
   * {@link Path#getFileSystem} returns a fresh, uncached instance for every call that the callee owns
   * and must close.
   */
  static boolean isCachingDisabled(final Path path, final Configuration config)
  {
    String scheme = path.toUri().getScheme();
    if (scheme == null) {
      scheme = FileSystem.getDefaultUri(config).getScheme();
    }
    return scheme != null && config.getBoolean(StringUtils.format("fs.%s.impl.disable.cache", scheme), false);
  }

  /**
   * Closes the given {@link FileSystem} if it is owned by the callee, i.e. it is a fresh instance
   * created because caching is disabled. Does nothing otherwise, as closing a shared cached instance
   * would break concurrent users of it.
   */
  static void closeIfOwned(final boolean owned, @Nullable final FileSystem fs)
  {
    if (owned && fs != null) {
      try {
        fs.close();
      }
      catch (IOException e) {
        log.warn(e, "Failed to close the uncached FileSystem instance");
      }
    }
  }
}
