---
id: deep-storage
title: "Deep storage"
---

<!--
  ~ Licensed to the Apache Software Foundation (ASF) under one
  ~ or more contributor license agreements.  See the NOTICE file
  ~ distributed with this work for additional information
  ~ regarding copyright ownership.  The ASF licenses this file
  ~ to you under the Apache License, Version 2.0 (the
  ~ "License"); you may not use this file except in compliance
  ~ with the License.  You may obtain a copy of the License at
  ~
  ~   http://www.apache.org/licenses/LICENSE-2.0
  ~
  ~ Unless required by applicable law or agreed to in writing,
  ~ software distributed under the License is distributed on an
  ~ "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  ~ KIND, either express or implied.  See the License for the
  ~ specific language governing permissions and limitations
  ~ under the License.
  -->


Deep storage is where segments are stored.  It is a storage mechanism that Apache&circledR; Druid does not provide.  This deep storage infrastructure defines the level of durability of your data. As long as Druid processes can see this storage infrastructure and get at the segments stored on it, you will not lose data no matter how many Druid nodes you lose.  If segments disappear from this storage layer, then you will lose whatever data those segments represented.

In addition to being the backing store for segments, you can use [query from deep storage](#querying-from-deep-storage) and run queries against segments stored primarily in deep storage. The [load rules](../operations/rule-configuration.md#load-rules) you configure determine whether segments exist primarily in deep storage or in a combination of deep storage and Historical processes.

## Deep storage options

Druid supports multiple options for deep storage, including blob storage from major cloud providers. Select the one that fits your environment.

### Local

Local storage is intended for use in the following situations:

- You have just one server.
- Or, you have multiple servers, and they all have access to a shared filesystem (for example: NFS).

In multi-server production clusters, rather than local storage with a shared filesystem, it is instead recommended to
use cloud-based deep storage ([Amazon S3](#amazon-s3-or-s3-compatible), [Google Cloud Storage](#google-cloud-storage),
or [Azure Blob Storage](#azure-blob-storage)), S3-compatible storage (like Minio), or [HDFS](#hdfs). These options are
generally more convenient, more scalable, and more robust than setting up a shared filesystem.

The following configurations in `common.runtime.properties` apply to local storage:

|Property|Possible Values|Description|Default|
|--------|---------------|-----------|-------|
|`druid.storage.type`|`local`||Must be set.|
|`druid.storage.storageDirectory`|any local directory|Directory for storing segments. Must be different from `druid.segmentCache.locations` and `druid.segmentCache.infoDir`.|`/tmp/druid/localStorage`|
|`druid.storage.compressionFormat`|`none`, `zip`|The compression format applied to segments in `druid.storage.storageDirectory`. Supported values for local storage are `none` (store segment files directly as a directory without creating an archive) and `zip` (ZIP-compressed segment archive).|`none`|
|`druid.storage.zip`|`true`, `false`|Deprecated. Use `druid.storage.compressionFormat` instead. Whether segments in `druid.storage.storageDirectory` are written as directories (`false`) or zip files (`true`).|`false`|

For example:

```
druid.storage.type=local
druid.storage.storageDirectory=/tmp/druid/localStorage
```

The `druid.storage.storageDirectory` must be set to a different path than `druid.segmentCache.locations` or
`druid.segmentCache.infoDir`.

### Amazon S3 or S3-compatible

See [`druid-s3-extensions`](../development/extensions-core/s3.md).

### Google Cloud Storage

See [`druid-google-extensions`](../development/extensions-core/google.md).

### Azure Blob Storage

See [`druid-azure-extensions`](../development/extensions-core/azure.md).

### HDFS

See [druid-hdfs-storage extension documentation](../development/extensions-core/hdfs.md).

### Additional options

For additional deep storage options, please see our [extensions list](../configuration/extensions.md).

## Segment files in deep storage

Druid pushes each segment to deep storage either as a single archive, such as `index.zip`, or as the raw files without
any external compression. For the deep storage types listed below, the `druid.storage.compressionFormat` property
chooses, and the formats offered and the default depend on the type. The older `druid.storage.zip` property is
deprecated and maps onto it: `true` means `zip` and `false` means `none`. Writing segments as uncompressed files
requires permission to delete objects under the segment path, so that a push can replace an earlier push of the same
segment.

Compression bundles the several files of a v9 segment into one object. A [v10 segment](segments.md#v10-segment-file)
is already a single file, so the deep storage types listed below write it as it is, as one object named
`druid.segment`, ignoring `druid.storage.compressionFormat`. A Historical can read an uncompressed v10 segment by byte
range instead of downloading it whole, which is what lets a Historical in virtual storage mode load only the parts of a
segment that a query needs. When the deep storage type supports range reads, Druid records that in the segment's load
spec as `"rangeable": true` at push time.

Other deep storage extensions decide for themselves how they push segments. An extension that compresses every segment
compresses v10 segments too. Such segments load through a full download, like any archived segment, and cannot be read
by byte range.

|Deep storage|`druid.storage.compressionFormat` values|Default|v10 segments|Range reads of v10 segments|
|------------|----------------------------------------|-------|------------|---------------------------|
|Local|`none`, `zip`|`none`|Always uncompressed|Yes|
|Amazon S3|`zip`, `none`|`zip`|Always uncompressed|Yes|
|Google Cloud Storage|`zip`, `none`|`zip`|Always uncompressed|Yes|
|Azure Blob Storage|`zip`, `none`|`zip`|Always uncompressed|Yes|
|HDFS|`zip`, `lz4`, `none`|`zip`|Always uncompressed|No|
|Other extensions|Not configurable|Decided by the extension|Decided by the extension|No|

Changing `druid.storage.compressionFormat` only affects segments pushed from then on. To convert existing segments,
reindex or compact them.

## Querying from deep storage

Although not as performant as querying segments stored on disk for Historical processes, you can query from deep storage to access segments that you may not need frequently or with the extreme low latency Druid queries traditionally provide. You trade some performance for a total lower storage cost because you can access more of your data without the need to increase the number or capacity of your Historical processes.

For information about how to run queries, see [Query from deep storage](../querying/query-from-deep-storage.md).