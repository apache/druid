---
id: segments
title: "Segments"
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


Apache&circledR; Druid stores its data and indexes in *segment files* partitioned by time. Druid creates a segment for each segment interval that contains data. If an interval is empty—that is, containing no rows—no segment exists for that time interval. Druid may create multiple segments for the same interval if you ingest data for that period via different ingestion jobs. [Compaction](../data-management/compaction.md) is the Druid process that attempts to combine these segments into a single segment per interval for optimal performance.

The time interval is configurable in the `segmentGranularity` parameter of the [`granularitySpec`](../ingestion/ingestion-spec.md#granularityspec).

For Druid to operate well under heavy query load, it is important for the segment
file size to be within the recommended range of 300-700 MB. If your
segment files are larger than this range, then consider either
changing the granularity of the segment time interval or partitioning your
data and/or adjusting the `targetRowsPerSegment` in your `partitionsSpec`.
A good starting point for this parameter is 5 million rows.
See the Sharding section below and the "Partitioning specification" section of
the [Batch ingestion](../ingestion/native-batch.md#partitionsspec) documentation
for more guidance.

## Segment file structure

Segment files are *columnar*: the data for each column is laid out in
separate data structures. By storing each column separately, Druid decreases query latency by scanning only those columns actually needed for a query. There are three basic column types: timestamp, dimensions, and metrics:

![Druid column types](../assets/druid-column-types.png "Druid Column Types")

Timestamp and metrics type columns are arrays of integer or floating point values compressed with
[LZ4](https://github.com/lz4/lz4-java). Once a query identifies which rows to select, it decompresses them, pulls out the relevant rows, and applies the
desired aggregation operator. If a query doesn’t require a column, Druid skips over that column's data.

Dimension columns are different because they support filter and
group-by operations, so each dimension requires the following
three data structures:

- __Dictionary__: Maps values (which are always treated as strings) to integer IDs, allowing compact representation of the list and bitmap values.
- __List__: The column’s values, encoded using the dictionary. Required for GroupBy and TopN queries. These operators allow queries that solely aggregate metrics based on filters to run without accessing the list of values.
- __Bitmap__: One bitmap for each distinct value in the column, to indicate which rows contain that value. Bitmaps allow for quick filtering operations because they are convenient for quickly applying AND and OR operators. Also known as inverted indexes.

To get a better sense of these data structures, consider the "Page" column from the example data above, represented by the following data structures:

```
1: Dictionary
   {
    "Justin Bieber": 0,
    "Ke$ha":         1
   }

2: List of column data
   [0,
   0,
   1,
   1]

3: Bitmaps
   value="Justin Bieber": [1,1,0,0]
   value="Ke$ha":         [0,0,1,1]
```

Note that the bitmap is different from the dictionary and list data structures: the dictionary and list grow linearly with the size of the data, but the size of the bitmap section is the product of data size and column cardinality. That is, there is one bitmap per separate column value. Columns with the same value share the same bitmap.

For each row in the list of column data, there is only a single bitmap that has a non-zero entry. This means that high cardinality columns have extremely sparse, and therefore highly compressible, bitmaps. Druid exploits this using compression algorithms that are specially suited for bitmaps, such as [Roaring bitmap compression](https://github.com/RoaringBitmap/RoaringBitmap).

## Handling null values

String columns always store the null value if present in any row as id 0, the first position in the value dictionary and an associated entry in the bitmap value indexes used to filter null values. Numeric columns also store a null value bitmap index to indicate the null valued rows, which is used to null check aggregations and for filter matching null values. 

## Segments with different schemas

Druid segments for the same datasource may have different schemas. If a string column (dimension) exists in one segment but not another, queries that involve both segments still work. In default mode, queries for the segment without the dimension behave as if the dimension contains only blank values. In SQL-compatible mode, queries for the segment without the dimension behave as if the dimension contains only null values. Similarly, if one segment has a numeric column (metric) but another does not, queries on the segment without the metric generally operate as expected. Aggregations over the missing metric operate as if the metric doesn't exist.

## Column format

Each column has two parts:

- A column descriptor: a JSON document that records metadata about the column, such as its type and whether it is multi-value, and lists the serialization logic that can read the column's binary data. Druid uses Jackson's polymorphic deserialization for the descriptor, so new ways of serializing a column can be added with little impact on the rest of the code.
- The binary data for the column.

Where the two parts live depends on the [segment format](#segment-components). In a v9 segment, the descriptor is written at the start of the column's internal file, followed by the binary data. In a v10 segment, the descriptors of all columns are collected in the segment's header, and each column's internal files, which the header also lists, hold only binary data.

### Multi-value columns

A multi-value column allows a single row to contain multiple strings for a column. You can think of it as an array of strings. If a datasource uses multi-value columns, then the data structures within the segment files look a bit different. Let's imagine that in the example above, the second row is tagged with both the `Ke$ha` *and* `Justin Bieber` topics, as follows:

```
1: Dictionary
   {
    "Justin Bieber": 0,
    "Ke$ha":         1
   }

2: List of column data
   [0,
   [0,1],  <--Row value in a multi-value column can contain an array of values
   1,
   1]

3: Bitmaps
   value="Justin Bieber": [1,1,0,0]
   value="Ke$ha":         [0,1,1,1]
                            ^
                            |
                            |
   Multi-value column contains multiple non-zero entries
```

Note the changes to the second row in the list of column data and the `Ke$ha`
bitmap. If a row has more than one value for a column, its entry in
the list is an array of values. Additionally, a row with *n* values in the list has *n* non-zero valued entries in bitmaps.

## Compression

Druid uses LZ4 by default to compress blocks of values for string, long, float, and double columns. Druid uses Roaring to compress bitmaps for string columns and numeric null values. We recommend that you use these defaults unless you've experimented with your data and query patterns suggest that non-default options will perform better in your specific case. 

Druid also supports Concise bitmap compression. For string column bitmaps, the differences between using Roaring and Concise are most pronounced for high cardinality columns. In this case, Roaring is substantially faster on filters that match many values, but in some cases Concise can have a lower footprint due to the overhead of the Roaring format (but is still slower when many values are matched). You configure compression at the segment level, not for individual columns. See [IndexSpec](../ingestion/ingestion-spec.md#indexspec) for more details.

## Segment identification

Segment identifiers typically contain the segment datasource, interval start time (in ISO 8601 format), interval end time (in ISO 8601 format), and version information. If data is additionally sharded beyond a time range, the segment identifier also contains a partition number:

`datasource_intervalStart_intervalEnd_version_partitionNum`

### Segment ID examples

The increasing partition numbers in the following segments indicate that multiple segments exist for the same interval:

```
foo_2015-01-01/2015-01-02_v1_0
foo_2015-01-01/2015-01-02_v1_1
foo_2015-01-01/2015-01-02_v1_2
```

If you reindex the data with a new schema, Druid allocates a new version ID to the newly created segments:

```
foo_2015-01-01/2015-01-02_v2_0
foo_2015-01-01/2015-01-02_v2_1
foo_2015-01-01/2015-01-02_v2_2
```

## Sharding

Multiple segments can exist for a single time interval and datasource. These segments form a `block` for an interval. Depending on the type of `shardSpec` used to shard the data, Druid queries may only complete if a `block` is complete. For example, if a block consists of the following three segments:

```
sampleData_2011-01-01T02:00:00:00Z_2011-01-01T03:00:00:00Z_v1_0
sampleData_2011-01-01T02:00:00:00Z_2011-01-01T03:00:00:00Z_v1_1
sampleData_2011-01-01T02:00:00:00Z_2011-01-01T03:00:00:00Z_v1_2
```

All three segments must load before a query for the interval `2011-01-01T02:00:00:00Z_2011-01-01T03:00:00:00Z` can complete.

Linear shard specs are an exception to this rule. Linear shard specs do not enforce "completeness" so queries can complete even if shards are not completely loaded.

For example, if a real-time ingestion creates three segments that were sharded with linear shard spec, and only two of the segments are loaded, queries return results for those two segments.

## Segment components

Druid writes segments in one of two file formats. Both store the column data structures described above and differ only in how the files that make up a segment are packaged:

- **v9** is the default format. Every ingestion method writes it unless you enable v10.
- **v10** packages the whole segment into one file organized into named bundles, so that Historicals can download and cache parts of a segment independently. It is not yet the default; you enable it per service or per task. See [v10 segment file](#v10-segment-file).

Whichever format a segment uses, Druid strives to keep every segment it has ever written readable by later versions, including segments written with experimental features, so that upgrading never strands data.

To tell which format a segment uses, look at its files: a v9 segment has a `version.bin` file, while a v10 segment is a single file named `druid.segment`. Each published segment also records its format in the `binaryVersion` field of its metadata store entry.

### v9 segment files

A v9 segment contains several files:

* `version.bin`

    4 bytes representing the current segment version as an integer. For example, for v9 segments the version is 0x0, 0x0, 0x0, 0x9.

* `meta.smoosh`

    A file containing metadata (filenames and offsets) about the contents of the other `smoosh` files.

* `XXXXX.smoosh`

    Smoosh (`.smoosh`) files contain concatenated binary data. This file consolidation reduces the number of file descriptors that must be open when accessing data. The files are 2 GB or less in size to remain within the limit of a memory-mapped `ByteBuffer` in Java. 
    Smoosh files contain the following: 
    - Individual files for each column in the data, including one for the `__time` column that refers to the timestamp of the segment. 
    - An `index.drd` file that contains additional segment metadata.

### v10 segment file

:::info

Druid 36.0.0 and later can read v10 segments; earlier versions cannot load them. Segments you write in v10 today stay readable by later versions of Druid, but downgrading after writing them is not supported, because an earlier version may not understand everything a later one writes.

:::

A v10 segment is a single file named `druid.segment`. If the segment was written with a custom `segmentLoader` in its [`indexSpec`](../ingestion/ingestion-spec.md#indexspec), a `factory.json` file sits beside it. Otherwise it is the only file.

The file is a header followed by one or more containers:

```
| version | header compression | header length | [compressed length] | header JSON | container 0 | ... | container N |
```

- The first byte is the format version, `0x0A` (10).
- The second byte identifies the compression applied to the header, chosen by the `metadataCompression` property of the `indexSpec`. Druid leaves the header uncompressed when compressing would not make it smaller.
- The header length is the size of the header JSON before compression, as a 4-byte little-endian integer. When the header is compressed, a second 4-byte integer gives its compressed size and the compressed bytes follow it. Otherwise the header JSON follows the length directly.
- The header is a JSON document that describes everything after it: the position and size of each container, the position and size of every internal file within the containers, a descriptor for each column that says how to read it, the list of internal files each column needs, the segment's interval, the bitmap encoding, and the projections stored in the segment. The first projection is always the base table spec, which records the segment's [table layout](../development/extensions-core/catalog.md#the-base-table): plain, rollup, or clustered.
- Each container is a concatenation of internal files. A container is at most 2 GB so that it can be memory mapped as a single buffer, which is the same limit smoosh files observe.

The internal files hold the same column data structures as a v9 segment. Built-in deep storage implementations store the segment uncompressed, regardless of the `druid.storage.compressionFormat` setting. This allows it to be read by byte range to load parts of a segment on demand, after fetching only the metadata header. See [Segment files in deep storage](deep-storage.md#segment-files-in-deep-storage).

### Bundles

The internal files of a v10 segment are grouped into named bundles. Each container holds files from exactly one bundle, and a bundle whose files exceed the container limit spans several containers. A column is stored as one or more internal files that together hold all of its parts, how many depending on the column type, and the header lists which files each column needs. Every internal file is named with its bundle name as a prefix, so a base table column's files are named `__base/<column>` and so on, and a projection column's files are named `<projection name>/<column>` and so on.

| Bundle | Contents |
|--------|----------|
| `__base` | The base table bundle, when using table or rollup layouts, containing the files of each of its columns. |
| `<projection name>` | When using aggregate [projections](../querying/projections.md), each projection is stored as a separate bundle containing the files of each of its columns. Projection names cannot start with `__`, which is reserved for internal bundle names. |
| `__base$<ids>` | When using a clustered table layout, there is one bundle for each cluster group, containing the files of each of its columns for that group's rows. The ids identify the group's clustering values, which are stored in the header rather than in the group. In a clustered segment the `__base` bundle holds no column files; all of its rows live in the group bundles. |

In v10, the base table is itself stored as a projection: the header's projection list begins with the base table, followed by any aggregate projections. This is what makes the format projection first, and why the name `__base` appears wherever Druid refers to the base table, such as the `PROJECTION __base` declaration in the [catalog](../development/extensions-core/catalog.md#the-base-table). An aggregate projection in a segment that is not clustered shares its value dictionaries with the base table, so reading a projection column can also read that column's `__base` files.

### Produce and inspect v10 segments

To write v10 segments, set `druid.indexer.task.buildV10=true` in the runtime properties of the services that run tasks: Middle Managers, whose Peons inherit the setting, and Indexers. It applies to every task that writes segments on that service, including streaming, batch, compaction, and SQL-based ingestion tasks. See [Additional Peon configuration](../configuration/index.md#additional-peon-configuration) and [Indexer general configuration](../configuration/index.md#indexer-general-configuration). To override it for one task, set `buildV10` in the [task context](../ingestion/tasks.md#context-parameters); for SQL-based ingestion, set it in the [query context](../querying/query-context-reference.md#buildv10) and it is passed on to the worker tasks. Because v10 segments always store empty columns, the `storeEmptyColumns` setting has no effect on them.

To inspect the header of a v10 segment, run the [dump-segment tool](../operations/dump-segment.md) with `--dump metadata_v10`.

## Implications of updating segments

Druid uses versioning to manage updates to create a form of multi-version concurrency control (MVCC). These MVCC versions are distinct from the segment format version discussed above.

Note that updates that span multiple segment intervals are only atomic within each interval. They are not atomic across the entire update. For example, if you have the following segments:

```
foo_2015-01-01/2015-01-02_v1_0
foo_2015-01-02/2015-01-03_v1_1
foo_2015-01-03/2015-01-04_v1_2
```

`v2` segments are loaded into the cluster as soon as they are built and replace `v1` segments for the period of time the segments overlap. Before `v2` segments are completely loaded, the cluster may contain a mixture of `v1` and `v2` segments.

```
foo_2015-01-01/2015-01-02_v1_0
foo_2015-01-02/2015-01-03_v2_1
foo_2015-01-03/2015-01-04_v1_2
```

In this case, queries may hit a mixture of `v1` and `v2` segments.
