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

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.Path;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

/**
 * Tests that {@link HdfsFileSystemHandle#isCachingDisabled(Path, Configuration)} mirrors the scheme
 * resolution of {@link org.apache.hadoop.fs.FileSystem#get(java.net.URI, Configuration)}, in
 * particular that an authority-only path (e.g. //namenode/path) must not inherit the default
 * scheme's fs.&lt;scheme&gt;.impl.disable.cache setting.
 */
public class HdfsFileSystemHandleTest
{
  private static final Path SCHEMED_PATH = new Path("hdfs://nameservice/druid/segments");
  private static final Path AUTHORITY_ONLY_PATH = new Path("//nameservice/druid/segments");
  private static final Path BARE_PATH = new Path("/druid/segments");

  @Test
  public void testSchemeMatchesDisableCacheSetting()
  {
    final Configuration conf = new Configuration();
    conf.set("fs.hdfs.impl.disable.cache", "true");
    Assertions.assertTrue(HdfsFileSystemHandle.isCachingDisabled(SCHEMED_PATH, conf));

    conf.setBoolean("fs.hdfs.impl.disable.cache", false);
    Assertions.assertFalse(HdfsFileSystemHandle.isCachingDisabled(SCHEMED_PATH, conf));
  }

  @Test
  public void testAuthorityOnlyPathDoesNotUseDefaultScheme()
  {
    final Configuration conf = new Configuration();
    conf.set("fs.defaultFS", "hdfs://default-nameservice");
    // The default scheme's setting must not apply to an authority-only URI: Hadoop resolves its
    // cache key as "fs.null.impl.disable.cache" for such paths.
    conf.set("fs.hdfs.impl.disable.cache", "true");

    Assertions.assertNull(AUTHORITY_ONLY_PATH.toUri().getScheme());
    Assertions.assertNotNull(AUTHORITY_ONLY_PATH.toUri().getAuthority());
    Assertions.assertFalse(HdfsFileSystemHandle.isCachingDisabled(AUTHORITY_ONLY_PATH, conf));
  }

  @Test
  public void testAuthorityOnlyPathUsesNullSchemeKey()
  {
    final Configuration conf = new Configuration();
    conf.set("fs.defaultFS", "hdfs://default-nameservice");
    conf.set("fs.null.impl.disable.cache", "true");

    Assertions.assertTrue(HdfsFileSystemHandle.isCachingDisabled(AUTHORITY_ONLY_PATH, conf));
  }

  @Test
  public void testSchemelessAuthoritylessPathUsesDefaultScheme()
  {
    final Configuration conf = new Configuration();
    conf.set("fs.defaultFS", "hdfs://default-nameservice");
    conf.set("fs.hdfs.impl.disable.cache", "true");

    Assertions.assertNull(BARE_PATH.toUri().getScheme());
    Assertions.assertNull(BARE_PATH.toUri().getAuthority());
    Assertions.assertTrue(HdfsFileSystemHandle.isCachingDisabled(BARE_PATH, conf));
  }
}
