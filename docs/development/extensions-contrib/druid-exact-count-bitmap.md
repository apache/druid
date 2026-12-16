---
id: druid-exact-count-bitmap
title: "Exact Count Bitmap"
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

This extension provides exact cardinality counting functionality for LONG type columns using [Roaring Bitmaps](https://roaringbitmap.org/). Unlike approximate cardinality aggregators like HyperLogLog, this aggregator provides precise distinct counts.

## Installation

To use this Apache Druid extension, [include](../../configuration/extensions.md#loading-extensions) `druid-exact-count-bitmap` in the extensions load list.

## Comparison with Similar Aggregations

The [Distinct Count Aggregator](https://druid.apache.org/docs/latest/development/extensions-contrib/distinctcount/) works in a similar way to the Exact Count Aggregator. Hence, it is important to understand the difference between the behavior of these two aggregators. 

| Exact Count | Distinct Count |
| -- | -- |
| No prerequisites needed (e.g. configuring hash partition, segment granularity) | Prerequisites needed to perform aggregation |
| Works on number columns only | Works on dimension columns (Including Strings, Complex Types, etc) |

## 32-bit and 64-bit variants

The extension comes in two variants. The `Bitmap32` aggregators count LONG columns whose values all fit in a signed 32-bit integer (`-2147483648` to `2147483647`). The `Bitmap64` aggregators count any LONG value. They are used in the same way, and have different names:

| | `Bitmap32` | `Bitmap64` |
| -- | -- | -- |
| Build aggregator type | `Bitmap32ExactCountBuild` | `Bitmap64ExactCountBuild` |
| Merge aggregator type | `Bitmap32ExactCountMerge` | `Bitmap64ExactCountMerge` |
| Post-aggregator type | `bitmap32ExactCount` | `bitmap64ExactCount` |
| SQL function | `BITMAP32_EXACT_COUNT` | `BITMAP64_EXACT_COUNT` |

With both variants, null values are ignored, and `0` is counted like any other value. The rest of this page uses the `Bitmap64` names in its descriptions and examples.

### Pros and cons of the 32-bit variant

Compared with `Bitmap64`, `Bitmap32` has these advantages:

- **Smaller stored values**: A value is stored as a plain 32-bit roaring bitmap. `Bitmap64` adds a header, and keeps a separate bitmap for each distinct upper 32 bits of the values. The saving matters most when each row holds only a few values, and is small for large bitmaps.
- **Faster reads of stored values**: A `Bitmap32` value is read directly from the segment, while a `Bitmap64` value is deserialized into memory first.

It has these limitations:

- **Limited value range**: A value outside the signed 32-bit range fails the query or the ingestion with an error. It is never truncated. This rules out most 64-bit IDs and hashes, and also unsigned 32-bit IDs above `2147483647`. At streaming ingestion, the tasks of a Kafka or Kinesis supervisor keep failing on such a record, because each new task reads it again, and the error is not a parse exception that `maxParseExceptions` would skip. If the input may contain such values, filter out their rows, or replace the values with null, in the `transformSpec`.
- **Hard to switch later**: The two variants store bitmaps in different formats, so one cannot merge the bitmaps of the other, and there is no conversion between them. If the values of a column can outgrow the 32-bit range, you have to rebuild its bitmaps from the raw data to move to `Bitmap64`.

Use `Bitmap32` only if you are sure that the values will stay in the 32-bit range. Otherwise, use `Bitmap64`.

## How it Works

The `Bitmap32` aggregators use a 32-bit roaring bitmap as their underlying data structure. The `Bitmap64` aggregators use `Roaring64NavigableMap` to efficiently store and compute exact cardinality of 64-bit integers. Both variants provide two types of aggregators that serve different purposes:

### Build Aggregator (Bitmap64ExactCountBuild)

The BUILD aggregator is used when you want to compute cardinality directly from raw LONG values:

- Used during ingestion or when querying raw data
- Must be used on numeric columns. FLOAT and DOUBLE values are read as longs, see [Considerations](#considerations).

Example:

```json
{
  "type": "Bitmap64ExactCountBuild",
  "name": "unique_values",
  "fieldName": "id"
}
```

### Merge Aggregator (Bitmap64ExactCountMerge)

The MERGE aggregator is used when working with pre-computed bitmaps:

- Used for querying pre-aggregated data (columns that were previously aggregated using BUILD)
- Combines multiple bitmaps using bitwise operations.
- Must be used on columns that are aggregated using BUILD, or by a previous MERGE.
- `Bitmap64ExactCountMerge` aggregator is recommended for use in `timeseries` type queries, though it also works for `topN` and `groupBy` queries.

Example:

```json
{
  "type": "Bitmap64ExactCountMerge",
  "name": "total_unique_values",
  "fieldName": "unique_values" // Must be a pre-computed bitmap
}
```

### Typical Workflow

1. During ingestion, use BUILD to create the initial bitmap:
    ```json
    {
      "type": "index",
      "spec": {
        "dataSchema": {
          "metricsSpec": [
            {
              "type": "Bitmap64ExactCountBuild",
              "name": "unique_users",
              "fieldName": "user_id"
            }
          ]
        }
      }
    }
    ```

2. When querying the aggregated data, use MERGE to combine bitmaps:
    ```json
    {
      "queryType": "timeseries",
      "aggregations": [
        {
          "type": "Bitmap64ExactCountMerge",
          "name": "total_unique_users",
          "fieldName": "unique_users"
        }
      ]
    }
    ```

## Usage

### SQL Query

You can use the `BITMAP64_EXACT_COUNT` function in SQL queries:

```sql
SELECT BITMAP64_EXACT_COUNT(column_name)
FROM datasource
WHERE ...
GROUP BY ...
```

### Post-Aggregator

You can also use the post-aggregator for further processing:

```json
{
  "type": "bitmap64ExactCount",
  "name": "<output_name>",
  "fieldName": "<aggregator_name>"
}
```

## Considerations

- **Memory Usage**: While Roaring Bitmaps are efficient, storing exact unique values will generally consume more memory than approximate algorithms like HyperLogLog.
- **Input Type**: This aggregator works with LONG (64-bit integer) columns. String or other data types must be converted to longs before using this aggregator. Both variants also accept FLOAT and DOUBLE columns, and read their values as longs, which drops the fractional part. For example, `1.1` and `1.9` are both counted as `1`, without an error. The same applies to the raw input of ingestion. Make sure that the input only contains integers.
- **Serialized bitmaps as input**: MERGE can ingest bitmaps that were built outside Druid, as binary values or base64 strings. They must have the format that Druid stores, which is the standard RoaringBitmap format for `Bitmap32`, and the legacy format of the Java class `Roaring64NavigableMap` for `Bitmap64`. The portable 64-bit format, which the Roaring libraries of other languages write, is not supported. A value in another format, a damaged bitmap, a bitmap that is followed by other bytes, or an empty string fails the query or the ingestion with an error, which is not a parse exception that `maxParseExceptions` would skip. Use null for rows without a bitmap.
- **Build vs Merge**: Always use BUILD for raw numeric data and MERGE for pre-aggregated data. Using BUILD on pre-aggregated data or MERGE on raw data will not work correctly.

## Example Use Cases

1. **User Analytics**: Count unique users over time

```sql
-- First ingest with BUILD aggregator
-- Then query with:
SELECT 
  TIME_FLOOR(__time, 'PT1H') AS hour,
  BITMAP64_EXACT_COUNT(unique_users) as distinct_users
FROM user_metrics
GROUP BY 1
```

2. **High-Precision Metrics**: When exact counts are required

```json
{
  "type": "groupBy",
  "dimensions": [
    "country"
  ],
  "aggregations": [
    {
      "type": "Bitmap64ExactCountMerge",
      "name": "exact_user_count",
      "fieldName": "unique_users"
    }
  ]
}
```

## Walkthrough Using Wikipedia datasource

### Batch Ingestion Task Spec

```json
{
  "type": "index",
  "spec": {
    "dataSchema": {
      "dataSource": "wikipedia_metrics",
      "timestampSpec": {
        "column": "__time",
        "format": "auto"
      },
      "dimensionsSpec": {
        "dimensions": [
          "channel",
          "namespace",
          "page",
          "user",
          "cityName",
          "countryName",
          "regionName",
          "isRobot",
          "isUnpatrolled",
          "isNew",
          "isAnonymous"
        ]
      },
      "metricsSpec": [
        {
          "type": "Bitmap64ExactCountBuild",
          "name": "unique_added_values",
          "fieldName": "added"
        },
        {
          "type": "Bitmap64ExactCountBuild",
          "name": "unique_delta_values",
          "fieldName": "delta"
        },
        {
          "type": "Bitmap64ExactCountBuild",
          "name": "unique_comment_lengths",
          "fieldName": "commentLength"
        },
        {
          "name": "count",
          "type": "count"
        },
        {
          "name": "sum_added",
          "type": "longSum",
          "fieldName": "added"
        },
        {
          "name": "sum_delta",
          "type": "longSum",
          "fieldName": "delta"
        }
      ],
      "granularitySpec": {
        "type": "uniform",
        "segmentGranularity": "DAY",
        "queryGranularity": "HOUR",
        "rollup": true,
        "intervals": [
          "2016-06-27/2016-06-28"
        ]
      }
    },
    "ioConfig": {
      "type": "index",
      "inputSource": {
        "type": "druid",
        "dataSource": "wikipedia",
        "interval": "2016-06-27/2016-06-28"
      },
      "inputFormat": {
        "type": "tsv",
        "findColumnsFromHeader": true
      }
    },
    "tuningConfig": {
      "type": "index",
      "maxRowsPerSegment": 5000000,
      "maxRowsInMemory": 25000
    }
  }
}
```

### Query from datasource with raw bytes

```json
{
  "queryType": "timeseries",
  "dataSource": {
    "type": "table",
    "name": "wikipedia_metrics"
  },
  "intervals": {
    "type": "intervals",
    "intervals": [
      "-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z"
    ]
  },
  "granularity": {
    "type": "all"
  },
  "aggregations": [
    {
      "type": "Bitmap64ExactCountBuild",
      "name": "a0",
      "fieldName": "unique_added_values"
    }
  ]
}
```

### Query from datasource with pre-aggregated bitmap

```json
{
  "queryType": "timeseries",
  "dataSource": {
    "type": "table",
    "name": "wikipedia_metrics"
  },
  "intervals": {
    "type": "intervals",
    "intervals": [
      "-146136543-09-08T08:23:32.096Z/146140482-04-24T15:36:27.903Z"
    ]
  },
  "granularity": {
    "type": "all"
  },
  "aggregations": [
    {
      "type": "Bitmap64ExactCountMerge",
      "name": "a0",
      "fieldName": "unique_added_values"
    }
  ]
}
```

## Other Examples

### Kafka ingestion task spec

```json
{
  "type": "kafka",
  "spec": {
    "dataSchema": {
      "dataSource": "ticker_event_bitmap64_exact_count_rollup",
      "timestampSpec": {
        "column": "timestamp",
        "format": "millis",
        "missingValue": null
      },
      "dimensionsSpec": {
        "dimensions": [
          {
            "type": "string",
            "name": "key"
          }
        ],
        "dimensionExclusions": []
      },
      "metricsSpec": [
        {
          "type": "Bitmap64ExactCountBuild",
          "name": "count",
          "fieldName": "value"
        }
      ],
      "granularitySpec": {
        "type": "uniform",
        "segmentGranularity": "HOUR",
        "queryGranularity": "HOUR",
        "rollup": true,
        "intervals": null
      },
      "transformSpec": {
        "filter": null,
        "transforms": []
      }
    },
    "ioConfig": {
      "topic": "ticker_event",
      "inputFormat": {
        "type": "json",
        "flattenSpec": {
          "useFieldDiscovery": true,
          "fields": []
        },
        "featureSpec": {}
      },
      "replicas": 1,
      "taskCount": 1,
      "taskDuration": "PT3600S",
      "consumerProperties": {
        "bootstrap.servers": "localhost:9092"
      },
      "pollTimeout": 100,
      "startDelay": "PT5S",
      "period": "PT30S",
      "useEarliestOffset": false,
      "completionTimeout": "PT1800S",
      "lateMessageRejectionPeriod": null,
      "earlyMessageRejectionPeriod": null,
      "lateMessageRejectionStartDateTime": null,
      "stream": "ticker_event",
      "useEarliestSequenceNumber": false,
      "type": "kafka"
    }
  }
}
```

### Query with Post-aggregator:

```json
{
  "queryType": "timeseries",
  "dataSource": {
    "type": "table",
    "name": "ticker_event_bitmap64_exact_count_rollup"
  },
  "intervals": {
    "type": "intervals",
    "intervals": [
      "2020-09-13T06:35:35.000Z/146140482-04-24T15:36:27.903Z"
    ]
  },
  "descending": false,
  "virtualColumns": [],
  "filter": null,
  "granularity": {
    "type": "all"
  },
  "aggregations": [
    {
      "type": "count",
      "name": "cnt"
    },
    {
      "type": "Bitmap64ExactCountMerge",
      "name": "a0",
      "fieldName": "count"
    }
  ],
  "postAggregations": [
    {
      "type": "arithmetic",
      "fn": "/",
      "fields": [
        {
          "type": "bitmap64ExactCount",
          "name": "a0",
          "fieldName": "a0"
        },
        {
          "type": "fieldAccess",
          "name": "cnt",
          "fieldName": "cnt"
        }
      ],
      "name": "rollup_rate"
    }
  ],
  "limit": 2147483647
}
```
