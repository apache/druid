---
id: tutorials-overview
title: "Tutorials overview"
sidebar_label: Tutorials overview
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

If you are new to Apache&circledR; Druid, follow the tutorials below in order to go from running Druid locally to ingesting, querying, and managing data in production-like workflows.

## 1. Set up Druid

Start with a local deployment before moving to multi-node environments:

1. [Local quickstart](./index.md) — Download Druid, start services on a single machine, ingest sample Wikipedia data with SQL, and run your first query.
2. [Run with Docker](./docker.md) — Start a Druid cluster locally using Docker Compose.
3. [Single server deployment](../operations/single-server.md) — Understand Druid's single-machine reference configurations (`nano-quickstart`, `micro-quickstart`, `small`, `medium`, `large`, `xlarge`).
4. [Clustered deployment](./cluster.md) — Deploy Druid across multiple servers once you are ready to scale beyond a single machine.

## 2. Ingest data

Learn how to load batch and streaming data and shape it during ingestion:

1. [Load files using SQL](./tutorial-msq-extern.md) — Generate and run a SQL-based ingestion query against external files in the web console.
2. [Load from Apache Kafka](./tutorial-kafka.md) — Stream real-time events from a Kafka topic into Druid.
3. [Aggregate data with rollup](./tutorial-rollup.md) — Pre-aggregate rows during ingestion to reduce storage size and speed up queries.
4. [Write an ingestion spec](./tutorial-ingestion-spec.md) — Author a native JSON ingestion spec directly for fine-grained control.
5. [Transform input data](./tutorial-transform.md) — Filter and transform fields while ingesting data.
6. [Convert ingestion spec to SQL](./tutorial-msq-convert-spec.md) — Translate an existing native ingestion spec into a SQL-based ingestion query.

## 3. Query data

Explore Druid SQL and the web console querying tools on the data you loaded:

1. [Query data](./tutorial-query.md) — Run Druid SQL and native queries across CLI, HTTP, and web console interfaces.
2. [Get to know Query view](./tutorial-sql-query-view.md) — Explore tables, query execution plans, and interactive workflows in the web console Query view.
3. [Unnesting arrays](./tutorial-unnest-arrays.md) — Flatten and query nested array columns using `UNNEST`.
4. [Query from deep storage](./tutorial-query-deep-storage.md) — Run asynchronous SQL queries that read segments directly from deep storage.
5. [Export results](./tutorial-extern.md) — Write query output to external destinations using `EXTERN`.

## 4. Manage and update data

Learn how to maintain datasources over their lifecycle:

1. [Configure data retention](./tutorial-retention.md) — Set load and drop rules to retain or expire segments automatically.
2. [Append data](./tutorial-append-data.md) — Add new data into an existing datasource without overwriting prior intervals.
3. [Update data](./tutorial-update-data.md) — Replace existing time intervals or overwrite rows cleanly.
4. [Compact segments](./tutorial-compaction.md) — Merge small segments into optimally sized segments to improve query performance.
5. [Deleting data](./tutorial-delete-data.md) — Drop segments or selectively delete records from a datasource.
6. [Query for latest values](./tutorial-latest-by.md) — Retrieve the most recent state per key with `LATEST_BY` or delta queries.

## 5. Advanced topics and integrations

1. [Approximations with Theta sketches](./tutorial-sketches-theta.md) — Compute fast approximate distinct counts and set operations using DataSketches.
2. [Use the JDBC driver to query Druid](./tutorial-jdbc.md) — Connect external tools and applications to Druid over JDBC.
3. [Kerberized HDFS deep storage](./tutorial-kerberos-hadoop.md) — Configure Druid to read and write segments on Kerberos-authenticated Hadoop.
