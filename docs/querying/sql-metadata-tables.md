---
id: sql-metadata-tables
title: "SQL metadata tables"
sidebar_label: "SQL metadata tables"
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

:::info
 Apache&circledR; Druid supports two query languages: Druid SQL and [native queries](querying.md).
 This document describes the SQL language.
:::


Druid Brokers infer table and column metadata for each datasource from segments loaded in the cluster, and use this to
plan [SQL queries](./sql.md). This metadata is cached on Broker startup and also updated periodically in the background through
[SegmentMetadata queries](segmentmetadataquery.md). Background metadata refreshing is triggered by
segments entering and exiting the cluster, and can also be throttled through configuration.

Druid exposes system information through special system tables. There are two such schemas available: Information Schema and Sys Schema.
Information schema provides details about table and column types. The "sys" schema provides information about Druid internals like segments/tasks/servers.

## INFORMATION SCHEMA

You can access table and column metadata through JDBC using `connection.getMetaData()`, or through the
INFORMATION_SCHEMA tables described below. For example, to retrieve metadata for the Druid
datasource "foo", use the query:

```sql
SELECT *
FROM INFORMATION_SCHEMA.COLUMNS
WHERE "TABLE_SCHEMA" = 'druid' AND "TABLE_NAME" = 'foo'
```

:::info
 Note: INFORMATION_SCHEMA tables do not currently support Druid-specific functions like `TIME_PARSE` and
 `APPROX_QUANTILE_DS`. Only standard SQL functions can be used.
:::

### SCHEMATA table
`INFORMATION_SCHEMA.SCHEMATA` provides a list of all known schemas, which include `druid` for standard [Druid Table datasources](datasource.md#table), `lookup` for [Lookups](datasource.md#lookup), `sys` for the virtual [System metadata tables](#system-schema), and `INFORMATION_SCHEMA` for these virtual tables. Tables are allowed to have the same name across different schemas, so the schema may be included in an SQL statement to distinguish them, e.g. `lookup.table` vs `druid.table`.

|Column|Type|Notes|
|------|----|-----|
|CATALOG_NAME|VARCHAR|Always set as `druid`|
|SCHEMA_NAME|VARCHAR|`druid`, `lookup`, `sys`, or `INFORMATION_SCHEMA`|
|SCHEMA_OWNER|VARCHAR|Unused|
|DEFAULT_CHARACTER_SET_CATALOG|VARCHAR|Unused|
|DEFAULT_CHARACTER_SET_SCHEMA|VARCHAR|Unused|
|DEFAULT_CHARACTER_SET_NAME|VARCHAR|Unused|
|SQL_PATH|VARCHAR|Unused|

### TABLES table
`INFORMATION_SCHEMA.TABLES` provides a list of all known tables and schemas.

|Column|Type|Notes|
|------|----|-----|
|TABLE_CATALOG|VARCHAR|Always set as `druid`|
|TABLE_SCHEMA|VARCHAR|The 'schema' which the table falls under, see [SCHEMATA table for details](#schemata-table)|
|TABLE_NAME|VARCHAR|Table name. For the `druid` schema, this is the `dataSource`.|
|TABLE_TYPE|VARCHAR|"TABLE" or "SYSTEM_TABLE"|
|IS_JOINABLE|VARCHAR|If a table is directly joinable if on the right hand side of a `JOIN` statement, without performing a subquery, this value will be set to `YES`, otherwise `NO`. Lookups are always joinable because they are globally distributed among Druid query processing nodes, but Druid datasources are not, and will use a less efficient subquery join.|
|IS_BROADCAST|VARCHAR|If a table is 'broadcast' and distributed among all Druid query processing nodes, this value will be set to `YES`, such as lookups and Druid datasources which have a 'broadcast' load rule, else `NO`.|

### COLUMNS table
`INFORMATION_SCHEMA.COLUMNS` provides a list of all known columns across all tables and schema.

|Column|Type|Notes|
|------|----|-----|
|TABLE_CATALOG|VARCHAR|Always set as `druid`|
|TABLE_SCHEMA|VARCHAR|The 'schema' which the table column falls under, see [SCHEMATA table for details](#schemata-table)|
|TABLE_NAME|VARCHAR|The 'table' which the column belongs to, see [TABLES table for details](#tables-table)|
|COLUMN_NAME|VARCHAR|The column name|
|ORDINAL_POSITION|BIGINT|The order in which the column is stored in a table|
|COLUMN_DEFAULT|VARCHAR|Unused|
|IS_NULLABLE|VARCHAR||
|DATA_TYPE|VARCHAR||
|CHARACTER_MAXIMUM_LENGTH|BIGINT|Unused|
|CHARACTER_OCTET_LENGTH|BIGINT|Unused|
|NUMERIC_PRECISION|BIGINT||
|NUMERIC_PRECISION_RADIX|BIGINT||
|NUMERIC_SCALE|BIGINT||
|DATETIME_PRECISION|BIGINT||
|CHARACTER_SET_NAME|VARCHAR||
|COLLATION_NAME|VARCHAR||
|JDBC_TYPE|BIGINT|Type code from java.sql.Types (Druid extension)|

For example, this query returns [data type](sql-data-types.md) information for columns in the `foo` table:

```sql
SELECT "ORDINAL_POSITION", "COLUMN_NAME", "IS_NULLABLE", "DATA_TYPE", "JDBC_TYPE"
FROM INFORMATION_SCHEMA.COLUMNS
WHERE "TABLE_NAME" = 'foo'
```
### ROUTINES table
`INFORMATION_SCHEMA.ROUTINES` provides a list of all known functions.

|Column|Type| Notes|
|------|----|------|
|ROUTINE_CATALOG|VARCHAR| The catalog that contains the routine. Always set as `druid`|
|ROUTINE_SCHEMA|VARCHAR| The schema that contains the routine. Always set as `INFORMATION_SCHEMA`|
|ROUTINE_NAME|VARCHAR| THe routine name|
|ROUTINE_TYPE|VARCHAR| The routine type. Always set as `FUNCTION`|
|IS_AGGREGATOR|VARCHAR| If a routine is an aggregator function, then the value will be set to `YES`, else `NO`|
|SIGNATURES|VARCHAR| One or more routine signatures|

For example, this query returns information about all the aggregator functions:

```sql
SELECT "ROUTINE_CATALOG", "ROUTINE_SCHEMA", "ROUTINE_NAME", "ROUTINE_TYPE", "IS_AGGREGATOR", "SIGNATURES"
FROM "INFORMATION_SCHEMA"."ROUTINES"
WHERE "IS_AGGREGATOR" = 'YES'
```


## SYSTEM SCHEMA

The "sys" schema provides visibility into Druid segments, servers and tasks.

:::info
 By default, the Broker evaluates queries on "sys" tables with a built-in SQL interpreter, which supports only standard SQL functions. You can enable
 experimental [native query execution](#native-query-execution) for supported system tables, which enables expressions and
 aggregations that the native SQL engine can translate.
:::

### Native query execution

:::caution Experimental
Native query execution for system tables is an experimental, opt-in feature. Its behavior and interfaces may change.
:::

To use native query execution, first set `druid.query.enableDruidEngineForSystemTables=true` in the common runtime
properties of all services. For more information, see
[System tables on the Druid engine](../configuration/index.md#system-tables-on-the-druid-engine-experimental). When
this property isn't set, the query context parameter below has no effect.

The native SQL engine can plan supported system tables as native datasources. To enable this behavior for a query, set
`useDruidEngineForSystemTables` to `true` in the SQL query context:

```json
{
  "query": "SELECT COUNT(DISTINCT server) FROM sys.server_properties",
  "context": {
    "useDruidEngineForSystemTables": true
  }
}
```

For clients that support setting query context parameters with SQL statements, you can enable native system-table
execution with `SET`:

```sql
SET useDruidEngineForSystemTables = 'true';
SELECT COUNT(DISTINCT server) FROM sys.server_properties;
```

Native system-table execution is available when the resolved SQL engine is `native`. You don't need to explicitly set
the `engine` context parameter when `native` is already the default engine. The following tables support native query
execution:

- [`sys.segments`](#segments-table)
- [`sys.servers`](#servers-table)
- [`sys.server_segments`](#server_segments-table)
- [`sys.tasks`](#tasks-table)
- [`sys.supervisors`](#supervisors-table)
- [`sys.query_context_parameters`](#query_context_parameters-table)
- [`sys.server_properties`](#server_properties-table)
- [`sys.threads`](#threads-table)

The parameter defaults to `false`. During a rolling upgrade, leave the server property and the parameter disabled
until all services have been upgraded. After the upgrade, you can enable it by query or set
`druid.query.default.context.useDruidEngineForSystemTables=true` on Brokers as the cluster-wide default. For more
information, see [SQL query context](sql-query-context.md).

### SEGMENTS table

Segments table provides details on all Druid segments, whether they are published yet or not.

|Column|Type|Notes|
|------|-----|-----|
|segment_id|VARCHAR|Unique segment identifier|
|datasource|VARCHAR|Name of datasource|
|start|VARCHAR|Interval start time (in ISO 8601 format)|
|end|VARCHAR|Interval end time (in ISO 8601 format)|
|size|BIGINT|Size of segment in bytes|
|version|VARCHAR|Version string (generally an ISO8601 timestamp corresponding to when the segment set was first started). Higher version means the more recently created segment. Version comparing is based on string comparison.|
|partition_num|BIGINT|Partition number (an integer, unique within a datasource+interval+version; may not necessarily be contiguous)|
|num_replicas|BIGINT|Number of replicas of this segment currently being served|
|num_rows|BIGINT|Number of rows in this segment, or zero if the number of rows is not known.<br /><br />This row count is gathered by the Broker in the background. It will be zero if the Broker has not gathered a row count for this segment yet. For segments ingested from streams, the reported row count may lag behind the result of a `count(*)` query because the cached `num_rows` on the Broker may be out of date. This will settle shortly after new rows stop being written to that particular segment.|
|is_active|BIGINT|True for segments that represent the latest state of a datasource.<br /><br />Equivalent to `(is_published = 1 AND is_overshadowed = 0) OR is_realtime = 1`. In steady state, when no ingestion or data management operations are happening, `is_active` will be equivalent to `is_available`. However, they may differ from each other when ingestion or data management operations have executed recently. In these cases, Druid will load and unload segments appropriately to bring actual availability in line with the expected state given by `is_active`.|
|is_published|BIGINT|Boolean represented as long type where 1 = true, 0 = false. 1 if this segment has been published to the metadata store and is marked as used. See the [segment lifecycle documentation](../design/storage.md#segment-lifecycle) for more details.|
|is_available|BIGINT|Boolean represented as long type where 1 = true, 0 = false. 1 if this segment is currently being served by any data serving process, like a Historical or a realtime ingestion task. See the [segment lifecycle documentation](../design/storage.md#segment-lifecycle) for more details.|
|is_realtime|BIGINT|Boolean represented as long type where 1 = true, 0 = false. 1 if this segment is _only_ served by realtime tasks, and 0 if any Historical process is serving this segment.|
|is_overshadowed|BIGINT|Boolean represented as long type where 1 = true, 0 = false. 1 if this segment is published and is _fully_ overshadowed by some other published segments. Currently, `is_overshadowed` is always 0 for unpublished segments, although this may change in the future. You can filter for segments that "should be published" by filtering for `is_published = 1 AND is_overshadowed = 0`. Segments can briefly be both published and overshadowed if they were recently replaced, but have not been unpublished yet. See the [segment lifecycle documentation](../design/storage.md#segment-lifecycle) for more details.|
|shard_spec|VARCHAR|JSON-serialized form of the segment `ShardSpec`|
|dimensions|VARCHAR|JSON-serialized form of the segment dimensions|
|metrics|VARCHAR|JSON-serialized form of the segment metrics|
|last_compaction_state|VARCHAR|JSON-serialized form of the compaction task's config (compaction task which created this segment). May be null if segment was not created by compaction task.|
|replication_factor|BIGINT|Total number of replicas of the segment that are required to be loaded across all historical tiers, based on the load rule that currently applies to this segment. If this value is 0, the segment is not assigned to any historical and will not be loaded. This value is -1 if load rules for the segment have not been evaluated yet.|
|binary_version|BIGINT|Binary format version of the segment file, such as `9` or `10`. Null if unknown, such as for realtime segments that have not been handed off yet, or for tombstones.|

For example, to retrieve all currently active segments for datasource "wikipedia", use the query:

```sql
SELECT * FROM sys.segments
WHERE datasource = 'wikipedia'
AND is_active = 1
```

Another example to retrieve segments total_size, avg_size, avg_num_rows and num_segments per datasource:

```sql
SELECT
    datasource,
    SUM("size") AS total_size,
    CASE WHEN SUM("size") = 0 THEN 0 ELSE SUM("size") / (COUNT(*) FILTER(WHERE "size" > 0)) END AS avg_size,
    CASE WHEN SUM(num_rows) = 0 THEN 0 ELSE SUM("num_rows") / (COUNT(*) FILTER(WHERE num_rows > 0)) END AS avg_num_rows,
    COUNT(*) AS num_segments
FROM sys.segments
WHERE is_active = 1
GROUP BY 1
ORDER BY 2 DESC
```

This query goes a step further and shows the overall profile of available, non-realtime segments across buckets of 1 million rows each for the `foo` datasource:

```sql
SELECT ABS("num_rows" /  1000000) as "bucket",
  COUNT(*) as segments,
  SUM("size") / 1048576 as totalSizeMiB,
  MIN("size") / 1048576 as minSizeMiB,
  AVG("size") / 1048576 as averageSizeMiB,
  MAX("size") / 1048576 as maxSizeMiB,
  SUM("num_rows") as totalRows,
  MIN("num_rows") as minRows,
  AVG("num_rows") as averageRows,
  MAX("num_rows") as maxRows,
  (AVG("size") / AVG("num_rows"))  as avgRowSizeB
FROM sys.segments
WHERE is_available = 1 AND is_realtime = 0 AND "datasource" = `foo`
GROUP BY 1
ORDER BY 1
```

If you want to retrieve segment that was compacted (ANY compaction):

```sql
SELECT * FROM sys.segments WHERE is_active = 1 AND last_compaction_state IS NOT NULL
```

or if you want to retrieve segment that was compacted only by a particular compaction spec (such as that of the auto compaction):

```sql
SELECT * FROM sys.segments WHERE is_active = 1 AND last_compaction_state = 'CompactionState{partitionsSpec=DynamicPartitionsSpec{maxRowsPerSegment=5000000, maxTotalRows=9223372036854775807}, indexSpec={bitmap={type=roaring}, dimensionCompression=lz4, metricCompression=lz4, longEncoding=longs, segmentLoader=null}}'
```

### SERVERS table

Servers table lists all discovered servers in the cluster.

|Column|Type|Notes|
|------|-----|-----|
|server|VARCHAR|Server name in the form host:port|
|host|VARCHAR|Hostname of the server|
|plaintext_port|BIGINT|Unsecured port the server listens on (`druid.plaintextPort`), or -1 if plaintext traffic is disabled. The port in `server` may differ if [`druid.advertisedPlaintextPort`](../configuration/index.md#advertised-plaintext-port) is set.|
|tls_port|BIGINT|TLS port of the server, or -1 if TLS is disabled|
|server_type|VARCHAR|Type of Druid service. Possible values include: COORDINATOR, OVERLORD,  BROKER, ROUTER, HISTORICAL, MIDDLE_MANAGER or PEON.|
|tier|VARCHAR|Distribution tier see [druid.server.tier](../configuration/index.md#historical-general-configuration). Only valid for HISTORICAL type, for other types it's null|
|current_size|BIGINT|Current size of segments in bytes on this server. Only valid for HISTORICAL type, for other types it's 0|
|max_size|BIGINT|Max size in bytes this server recommends to assign to segments see [druid.server.maxSize](../configuration/index.md#historical-general-configuration). Only valid for HISTORICAL type, for other types it's 0|
|is_leader|BIGINT|1 if the server is currently the 'leader' (for services which have the concept of leadership), otherwise 0 if the server is not the leader, or null if the server type does not have the concept of leadership|
|start_time|STRING|Timestamp in ISO8601 format when the server was announced in the cluster|
|version|VARCHAR|Druid version running on the server|
|build_revision|VARCHAR|The git commit of the build that produced the server binary|
|labels|VARCHAR|Labels for the server configured using the property [`druid.labels`](../configuration/index.md)|
|available_processors|BIGINT|Total number of CPU processors available to the server|
|total_memory|BIGINT|Total memory in bytes available to the server|

To retrieve information about all servers, use the query:

```sql
SELECT * FROM sys.servers;
```

### SERVER_SEGMENTS table

SERVER_SEGMENTS maps servers to their loaded segments and datasources.

|Column|Type|Notes|
|------|-----|-----|
|server|VARCHAR|Server name in format host:port (Primary key of [servers table](#servers-table))|
|segment_id|VARCHAR|Segment identifier (Primary key of [segments table](#segments-table))|
|datasource|VARCHAR|Datasource name|

To count the segments of a datasource that each server has loaded, use the query:

```sql
SELECT server, COUNT(*) AS num_segments
FROM sys.server_segments
WHERE datasource = 'wikipedia'
GROUP BY server;
```

To use columns of the servers or segments tables, JOIN them on `server` or `segment_id`.
For example, to count the segments of a datasource that each tier has loaded, counting a segment once for each server in the tier that has loaded it:

```sql
SELECT servers.tier, COUNT(*) AS num_segments
FROM sys.server_segments AS server_segments
INNER JOIN sys.servers AS servers
ON servers.server = server_segments.server
WHERE server_segments.datasource = 'wikipedia'
GROUP BY servers.tier;
```

### TASKS table

The tasks table provides information about active and recently completed tasks. For more information
check out the documentation for [ingestion tasks](../ingestion/tasks.md).

|Column|Type|Notes|
|------|-----|-----|
|task_id|VARCHAR|Unique task identifier|
|group_id|VARCHAR|Task group ID for this task, the value depends on the task `type`. For example, for native index tasks, it's same as `task_id`, for sub tasks, this value is the parent task's ID|
|type|VARCHAR|Task type, for example this value is "index" for indexing tasks. See [tasks-overview](../ingestion/tasks.md)|
|datasource|VARCHAR|Datasource name being indexed|
|created_time|VARCHAR|Timestamp in ISO8601 format corresponding to when the ingestion task was created. Note that this value is populated for completed and waiting tasks. For running and pending tasks this value is set to 1970-01-01T00:00:00Z|
|queue_insertion_time|VARCHAR|Timestamp in ISO8601 format corresponding to when this task was added to the queue on the Overlord|
|status|VARCHAR|Status of a task can be RUNNING, FAILED, SUCCESS|
|runner_status|VARCHAR|Runner status of a completed task would be NONE, for in-progress tasks this can be RUNNING, WAITING, PENDING|
|duration|BIGINT|Time it took to finish the task in milliseconds, this value is present only for completed tasks|
|location|VARCHAR|Server name where this task is running in the format host:port, this information is present only for RUNNING tasks|
|host|VARCHAR|Hostname of the server where task is running|
|plaintext_port|BIGINT|Unsecured port of the server, or -1 if plaintext traffic is disabled|
|tls_port|BIGINT|TLS port of the server, or -1 if TLS is disabled|
|error_msg|VARCHAR|Detailed error message in case of FAILED tasks|

For example, to retrieve tasks information filtered by status, use the query

```sql
SELECT * FROM sys.tasks WHERE status='FAILED';
```

### SUPERVISORS table

The supervisors table provides information about supervisors.

|Column|Type|Notes|
|------|-----|-----|
|supervisor_id|VARCHAR|Supervisor task identifier|
|datasource|VARCHAR|Datasource the supervisor operates on|
|state|VARCHAR|Basic state of the supervisor. Available states: `UNHEALTHY_SUPERVISOR`, `UNHEALTHY_TASKS`, `PENDING`, `RUNNING`, `SUSPENDED`, `STOPPING`. See [Supervisor reference](../ingestion/supervisor.md) for more information.|
|detailed_state|VARCHAR|Supervisor specific state. See documentation of the specific supervisor for details: [Kafka](../ingestion/kafka-ingestion.md) or [Kinesis](../ingestion/kinesis-ingestion.md).|
|healthy|BIGINT|Boolean represented as long type where 1 = true, 0 = false. 1 indicates a healthy supervisor|
|type|VARCHAR|Type of supervisor, e.g. `kafka`, `kinesis` or `materialized_view`|
|source|VARCHAR|Source of the supervisor, e.g. Kafka topic or Kinesis stream|
|suspended|BIGINT|Boolean represented as long type where 1 = true, 0 = false. 1 indicates supervisor is in suspended state|
|spec|VARCHAR|JSON-serialized supervisor spec|

For example, to retrieve supervisor tasks information filtered by health status, use the query

```sql
SELECT * FROM sys.supervisors WHERE healthy=0;
```

### SERVER_PROPERTIES table

The `server_properties` table exposes the runtime properties configured on each Druid server. Each row represents a single property key-value pair associated with a specific server. This table supports filter and projection pushdown for efficient querying. If a server is unreachable, the table still returns a row for that server with the `error_message` column populated instead of failing the entire query.

|Column|Type|Notes|
|------|-----|-----|
|server|VARCHAR|Host and port of the server, in the form `host:port`|
|service_name|VARCHAR|Service name of the server, as defined by `druid.service`|
|node_roles|VARCHAR|Comma-separated list of roles that the server performs. For example, `[coordinator,overlord]` if the server functions as both a Coordinator and an Overlord.|
|property|VARCHAR|Name of the property|
|value|VARCHAR|Value of the property|
|error_message|VARCHAR|Describes why properties could not be retrieved from the server (e.g., connection refused, HTTP error). Null when properties were fetched successfully.|

For example, to retrieve properties for a specific server, use the query

```sql
SELECT * FROM sys.server_properties WHERE server='192.168.1.1:8081'
```

### QUERY_CONTEXT_PARAMETERS table

:::info
The `sys.query_context_parameters` table is experimental. Its columns and their values may change in future releases.
:::

The `query_context_parameters` table lists the [query context parameters](query-context.md) that users can set, along with their types, defaults, and where they apply. Each row represents one parameter. Parameters that only Druid sets internally are not listed.

Unlike other `sys` tables that expose cluster state, such as `servers`, this table doesn't require `READ` permission on the `STATE` resource. Any user who can query `sys` tables can read it; when `druid.auth.authorizeSystemTablesDirectly` is true, that means `READ` permission on the `SYSTEM_TABLE` resource `query_context_parameters`. Only the `effective_value` and `effective_source` columns, which come from the Broker configuration, require `READ` permission on the `CONFIG` resource. Without it, the query still succeeds, but `effective_value` and `effective_source` are `UNAUTHORIZED` in every row.

|Column|Type|Notes|
|------|-----|-----|
|name|VARCHAR|Name of the parameter|
|type|VARCHAR|Value type: `Boolean`, `Integer`, `Long`, `Float`, `String`, `HumanReadableNumber`, `Enum`, or `Object`. A `HumanReadableNumber` is a number that also accepts a [human-readable](../configuration/human-readable-byte.md) form with a unit suffix, such as `10K` or `256MiB`.|
|value_range|VARCHAR|Accepted range of a numeric parameter, such as `[1, 2147483647]`. Null if the range is not restricted.|
|default_value|VARCHAR|Built-in default value. For a default that is the value of a runtime property, the property name in the form `${druid.broker.http.maxQueuedBytes}`. The property is read by the services that apply the parameter, which may be other than the Broker. Null if there is no default or it depends on other settings; see `default_description`.|
|effective_value|VARCHAR|Default value that this Broker applies from the query context defaults when a query doesn't set the parameter: the `queryContext` of the Broker dynamic configuration, else the `druid.query.default.context.<name>` runtime property, else the runtime property in `default_value` as set on this Broker, else a built-in `default_value`. A `null` value in the dynamic configuration unsets `druid.query.default.context.<name>`. Null if none of them is set. Other configuration that a default can come from, such as a runtime property in `default_value` that isn't set explicitly on this Broker or its value on the services that read it, settings described in `default_description`, per-datasource overrides like `perSegmentTimeoutConfig` in the Broker dynamic configuration, or Dart's `druid.msq.dart.query.context.*`, is not reflected. A value set in the query context or with `SET` still takes precedence. `UNAUTHORIZED` if you don't have `READ` permission on the `CONFIG` resource.|
|effective_source|VARCHAR|Where `effective_value` comes from: `BROKER_DYNAMIC_CONFIG`, `DEFAULT_CONTEXT_PROPERTY` for `druid.query.default.context.<name>`, `RUNTIME_PROPERTY` for the runtime property in `default_value`, or `BUILT_IN`. `UNAUTHORIZED` if you don't have `READ` permission on the `CONFIG` resource. Otherwise null if `effective_value` is null.|
|default_description|VARCHAR|Description of the default when it is neither a fixed value nor a single runtime property|
|description|VARCHAR|Description of the parameter|
|visibility|VARCHAR|`PUBLIC` for documented parameters, `HIDDEN` for parameters that can be set but are not documented|
|query_languages|`ARRAY<VARCHAR>`|Query languages that can provide the parameter: `SQL` for Druid SQL, `JSON` for native queries|
|engines|`ARRAY<VARCHAR>`|Query engines that honor the parameter: `NATIVE`, `MSQ`, or `DART`|
|native_query_types|`ARRAY<VARCHAR>`|Native query types the parameter applies to, such as `scan` or `groupBy`, as in the native query's `queryType`. An empty array means all native query types. Null if no native engine honors the parameter.|
|statement_types|`ARRAY<VARCHAR>`|SQL statement types the parameter applies to: `SELECT`, `INSERT`, or `REPLACE`. An empty array means all statement types. Null if Druid SQL can't provide the parameter.|
|since|VARCHAR|Druid version that introduced the parameter|
|is_nullable|BIGINT|1 if the parameter accepts a null value, 0 otherwise|
|deprecation|VARCHAR|Explains the deprecation and any replacement. Null if the parameter is not deprecated.|

For example, to list the deprecated parameters and their replacements, use the query

```sql
SELECT name, deprecation
FROM sys.query_context_parameters
WHERE deprecation IS NOT NULL
```

### THREADS table

The `threads` table exposes an on-demand snapshot of the live Java platform threads in Druid server processes,
including their stack traces, similar to the output of `jstack`.
Virtual threads are not included.

The table always appears in the `sys` schema,
but it is available only through [native system-table execution](#native-query-execution).
You can query it only when `druid.query.enableDruidEngineForSystemTables` is set on all services,
and the query sets `useDruidEngineForSystemTables` to `true` with the `native` SQL engine.
Otherwise, the query fails with an error that explains these requirements.
The query also fails with this error when it combines `threads` with a system table that doesn't support native query execution,
because Druid then runs the whole query on the Broker's SQL interpreter.

The query must contain an equality or `IN` filter on `server`,
whose value is the server's `host:port` address and aligns with `sys.servers.server`.
Druid rejects a query without this filter before it queries any server.
The filter must apply directly to the scan of `threads`.
In joins and subqueries, filter `threads` on `server` in its own subquery.
Druid queries only the servers that the equality filters, `IN` filters, and `OR`s of equalities on `server` and `service_name` match.
A value that matches no server returns no rows.

`UNION ALL` of `sys.threads` queries isn't supported.
Query each server in its own statement, or use `server IN (...)`.

A native query sent to the `/druid/v2/` endpoint of a service, with the `systemTable` datasource `threads`,
returns only the threads of that service, and doesn't require the filter.

The table requires `READ` permission on the `STATE` resource.
When `druid.auth.authorizeSystemTablesDirectly` is true,
it also requires `READ` permission on the `SYSTEM_TABLE` resource `threads`.
Without that property, any user with `STATE` `READ` can query the table.
Thread names and stacks can expose implementation details and other users' query activity,
such as datasource names and query IDs,
and each query collects a thread dump on every server it reaches.
We recommend that you enable `druid.auth.authorizeSystemTablesDirectly`,
and grant `SYSTEM_TABLE` `READ` on `threads` only to trusted users.

|Column|Type|Notes|
|------|-----|-----|
|server|VARCHAR|Host and port of the server, in the form `host:port`; aligns with `sys.servers.server`|
|service_name|VARCHAR|Service name of the server, as defined by `druid.service`|
|node_roles|VARCHAR|Lexicographically sorted list of roles announced by the process, in the same format as `sys.server_properties.node_roles`. A process with multiple roles is represented as, for example, `[coordinator, overlord]`|
|collected_at|VARCHAR|UTC ISO-8601 timestamp recorded when collection of the server snapshot begins. All successful thread rows from one server snapshot have the same value|
|thread_id|BIGINT|JVM thread identifier, unique while the platform thread exists|
|thread_name|VARCHAR|JVM thread name|
|thread_state|VARCHAR|JVM state of the platform thread, such as `RUNNABLE`, `BLOCKED`, `WAITING`, or `TIMED_WAITING`|
|daemon|BIGINT|Boolean represented as long type where 1 = true and 0 = false|
|priority|BIGINT|JVM thread priority|
|cpu_time_ns|BIGINT|Cumulative thread CPU time in nanoseconds at collection time. Null when unavailable or disabled|
|user_cpu_time_ns|BIGINT|Cumulative thread user CPU time in nanoseconds at collection time. Null when unavailable or disabled|
|lock_name|VARCHAR|Name of the object or synchronizer on which the thread is blocked or waiting, when available; otherwise null|
|lock_owner_id|BIGINT|Identifier of the thread owning the lock, when available|
|lock_owner_name|VARCHAR|Name of the thread owning the lock, when available|
|is_deadlocked|BIGINT|Boolean represented as long type where 1 = the JVM reports the thread as part of a deadlock and 0 = it is not reported as deadlocked|
|stack|VARCHAR|One string in the format of Java's `ThreadInfo.toString()`: a header line with the thread name, priority, ID, and state, followed by up to `maxStackTraceFrameDepth` stack frames with lock and synchronizer annotations. For a blocked or waiting thread, the line after the first frame notes the lock that the thread is blocked on or waiting on. The default is 100 frames. Unlike `ThreadInfo.toString()`, the value is not truncated to eight frames|
|error_message|VARCHAR|Describes why the snapshot could not be retrieved, such as a connection error. Null for successful thread rows|

The `cpu_time_ns` and `user_cpu_time_ns` values are nullable.
Do not assume that either value is present,
because availability depends on JVM support and configuration,
and a thread can terminate while its snapshot is being collected.

For example, to inspect threads and cumulative CPU time on one Broker:

```sql
SELECT thread_name, thread_state, cpu_time_ns, user_cpu_time_ns, stack
FROM sys.threads
WHERE server = '192.168.1.1:8082'
```

To select more than one server, use `IN`:

```sql
SELECT server, service_name, thread_name, stack
FROM sys.threads
WHERE server IN ('192.168.1.1:8081', '192.168.1.1:8082')
```

Use the `maxStackTraceFrameDepth` query context parameter to control the maximum number of frames returned for each thread.
It defaults to 100 and accepts integers from 10 through 1000.
Druid rejects other values.
Like the table, it has no effect unless `druid.query.enableDruidEngineForSystemTables` is set on all services.

```sql
SET useDruidEngineForSystemTables = true;
SET maxStackTraceFrameDepth = 250;
SELECT thread_name, stack
FROM sys.threads
WHERE server = '192.168.1.1:8082'
```

### QUERIES table

:::info
 The `sys.queries` table is an experimental feature. You must enable it by setting the runtime property
 `druid.sql.planner.enableSysQueriesTable=true` on Broker processes. The table only shows queries from SQL engines
 that support listing their queries: the [Dart](dart.md) engine (`msq-dart`) and the native engine (`native`).
 Dart is also experimental.
:::

The queries table provides information about currently running and recently completed SQL queries.

|Column|Type|Notes|
|------|-----|-----|
|id|VARCHAR|Execution ID for the query. For Dart queries, this is the `dartQueryId`. For native engine queries, this is the native query ID.|
|engine|VARCHAR|SQL engine that executed the query, e.g., `msq-dart` or `native`|
|state|VARCHAR|Query status: `ACCEPTED`, `RUNNING`, `SUCCESS`, `FAILED`, or `CANCELED`|
|info|VARCHAR|JSON-serialized query information including `sqlQueryId`, `identity`, `startTime`, and other engine-specific details. Dart engine entries also include `sql`; native engine entries do not include query text.|

For example, to retrieve all recently completed Dart queries:

```sql
SELECT *
FROM sys.queries
WHERE
  engine = 'msq-dart'
  AND state IN ('SUCCESS', 'FAILED', 'CANCELED')
```

:::info
 The retention of completed query information is controlled by Dart controller configuration.
 See `druid.msq.dart.controller.maxRetainedReportCount` and `druid.msq.dart.controller.maxRetainedReportDuration`
 for details on how long completed queries are retained.
:::

#### Native engine queries

For the native engine, the queries table lists the queries that are currently executing on the Broker that runs the
query. Completed queries are not retained, so `state` is always `RUNNING` for native engine queries. The `info` column
contains the following fields:

|Field|Notes|
|-----|-----|
|`engine`|Engine that is running the query, always `native`.|
|`state`|State of the query, always `RUNNING`.|
|`queryId`|Native query ID. This is the ID to use with the cancel API, `DELETE /druid/v2/{queryId}`.|
|`sqlQueryId`|`sqlQueryId` of the SQL query that this native query belongs to, when the query came in through the SQL layer. This is the ID to use with the cancel API, `DELETE /druid/v2/sql/{sqlQueryId}`.|
|`queryType`|Native query type, such as `timeseries`, `topN`, or `groupBy`.|
|`datasources`|Names of the datasources queried by this native query.|
|`identity`|Identity of the user that submitted the query. Only included when the user has READ permission on the `STATE` resource.|
|`authenticator`|Authenticator that authenticated `identity`. Only included when the user has READ permission on the `STATE` resource.|
|`startTime`|Time at which the query started executing on this Broker.|

The `info` column does not include query text. To get the text of a running native query, use its `queryId` or
`sqlQueryId` with the [get running query details](../api-reference/sql-api.md#get-running-query-details) API and pass
`engine=native`, because query IDs are not unique across engines.

The native engine runs a single native query per SQL statement, so a SQL query that uses the native engine appears as a
single row. Native queries that were submitted directly to `/druid/v2/`, and queries that the server runs internally,
also appear in the table, and have no `sqlQueryId`.

For example, to retrieve all native engine queries that are currently running:

```sql
SELECT id, "info"
FROM sys.queries
WHERE engine = 'native'
```
