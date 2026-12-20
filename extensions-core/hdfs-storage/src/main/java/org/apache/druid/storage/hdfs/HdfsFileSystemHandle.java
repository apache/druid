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
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

import java.io.Closeable;
import java.io.FilterInputStream;
import java.io.FilterOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.URI;

/**
 * A {@link Closeable} handle that manages the ownership of a {@link FileSystem} obtained from
 * {@link FileSystem#get(java.net.URI, Configuration)} (which is also what
 * {@link Path#getFileSystem(Configuration)} delegates to).
 *
 * By default, such an instance is shared and cached JVM-wide through {@code FileSystem.CACHE} and must
 * not be closed, since closing it makes concurrent users of the same instance fail with
 * {@code java.io.IOException: Filesystem closed}. However, when Hadoop's caching is disabled for the
 * path's scheme via {@code fs.<scheme>.impl.disable.cache = true}, every call returns a fresh instance
 * that nobody else tracks; this handle owns the instance and closes it in {@link #close()} to avoid
 * leaking HDFS client threads and sockets.
 *
 * Callers should use it as:
 * <pre>
 * try (final HdfsFileSystemHandle handle = HdfsFileSystemHandle.open(path, config)) {
 *   final FileSystem fs = handle.get();
 *   // ... use fs ...
 * }
 * </pre>
 */
public final class HdfsFileSystemHandle implements Closeable
{
  private final FileSystem fs;
  private final boolean owned;

  public static HdfsFileSystemHandle open(final Path path, final Configuration conf) throws IOException
  {
    return new HdfsFileSystemHandle(FileSystem.get(path.toUri(), conf), isCachingDisabled(path, conf));
  }

  private HdfsFileSystemHandle(final FileSystem fs, final boolean owned)
  {
    this.fs = fs;
    this.owned = owned;
  }

  public FileSystem get()
  {
    return fs;
  }

  /**
   * Closes the underlying {@link FileSystem} if this handle owns it, i.e. it is a fresh, uncached
   * instance. Does nothing otherwise, since a shared cached instance must stay open for its other
   * JVM-wide users.
   */
  @Override
  public void close() throws IOException
  {
    if (owned) {
      fs.close();
    }
  }

  /**
   * Binds the given {@link InputStream} to this handle, by closing the handle along with the stream.
   * Use for streams that outlive the scope that created them; e.g., the stream returned by
   * {@link FileSystem#open(Path)} holds onto the FileSystem. For a shared cached instance, closing
   * this handle is a no-op, so binding is safe in every configuration.
   */
  public InputStream bind(final InputStream in)
  {
    return new FilterInputStream(in)
    {
      @Override
      public void close() throws IOException
      {
        try {
          super.close();
        }
        finally {
          HdfsFileSystemHandle.this.close();
        }
      }
    };
  }

  /**
   * See {@link #bind(InputStream)}.
   */
  public OutputStream bind(final OutputStream out)
  {
    return new FilterOutputStream(out)
    {
      // FilterOutputStream#write(byte[], int, int) writes one byte at a time through write(int);
      // forward bulk writes directly to the wrapped stream instead.
      @Override
      public void write(final byte[] b, final int off, final int len) throws IOException
      {
        out.write(b, off, len);
      }

      @Override
      public void close() throws IOException
      {
        try {
          super.close();
        }
        finally {
          HdfsFileSystemHandle.this.close();
        }
      }
    };
  }

  /**
   * Returns true if Hadoop's FileSystem caching is disabled for the scheme of the given path, the
   * same resolution that {@link FileSystem#get(java.net.URI, Configuration)} performs: the default
   * URI's scheme is only consulted when both the scheme and the authority are absent (e.g.
   * {@code /path}); a scheme-less URI that carries an authority (e.g. {@code //namenode/path}) is
   * resolved against {@code fs.null.impl.disable.cache} instead. Returns true when the check says
   * every call returns a fresh, uncached instance.
   */
  static boolean isCachingDisabled(final Path path, final Configuration conf)
  {
    final URI uri = path.toUri();
    String scheme = uri.getScheme();
    if (scheme == null && uri.getAuthority() == null) {
      scheme = FileSystem.getDefaultUri(conf).getScheme();
    } else if (scheme == null) {
      // Same literal key that FileSystem.CACHE consults for scheme-less URIs with an authority.
      scheme = "null";
    }
    return conf.getBoolean(StringUtils.format("fs.%s.impl.disable.cache", scheme), false);
  }
}
