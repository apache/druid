---
id: http-compression
title: "HTTP compression"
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


Apache&circledR; Druid supports HTTP response compression and request decompression.

Druid compresses a response when the request's `Accept-Encoding` header lists an encoding that the server has enabled in `druid.server.http.compression.codecs`. If the client accepts more than one enabled encoding, the server uses the one listed first in `druid.server.http.compression.codecs`. Druid compresses responses to `GET` and `POST` requests.

Druid decompresses a request body when the request's `Content-Encoding` header is `gzip`, unless `druid.server.http.compression.gzip.inflateBufferSize` is 0.
Druid does not decompress `zstd` request bodies, even if `zstd` is in `druid.server.http.compression.codecs`.

|Property|Description|Default|
|--------|-----------|-------|
|`druid.server.http.compression.codecs`|Ordered list of response encodings the server may use, most preferred first. Supported values are `zstd` and `gzip`. Set to `["zstd", "gzip"]` to enable zstd. See [Enabling zstd](#enabling-zstd). Set to `[]` to disable response compression.|`["gzip"]`|
|`druid.server.http.compression.zstd.level`|zstd compression level, between 1 and 19. Higher levels produce smaller responses but use more CPU, and more memory for each response in flight on both the server and the client. See [Memory usage](#memory-usage).|1|
|`druid.server.http.compression.gzip.level`|gzip compression level, between 0 and 9. Higher levels produce smaller responses but use more CPU. 0 means no compression. -1 means the zlib default, which is level 6.|-1 (level 6)|
|`druid.server.http.compressionLevel`|Deprecated. Use `druid.server.http.compression.gzip.level` instead. Applies only when `druid.server.http.compression.gzip.level` is not set.|Not set|
|`druid.server.http.compression.gzip.inflateBufferSize`|The buffer size used by the gzip request decoder. Set to 0 to disable request decompression.|4096|
|`druid.server.http.inflateBufferSize`|Deprecated. Use `druid.server.http.compression.gzip.inflateBufferSize` instead. Applies only when `druid.server.http.compression.gzip.inflateBufferSize` is not set.|Not set|

Compression is negotiated for each request, so services that run different Druid versions can talk to each other during a rolling upgrade. A server with zstd enabled uses it with clients that accept it, and uses gzip with clients that do not.

Druid's internal HTTP client sends `Accept-Encoding: zstd, gzip;q=0.5` by default, independent of `druid.server.http.compression.codecs`. If the zstd native library cannot be loaded, it sends `Accept-Encoding: gzip` instead. To ask for a single encoding instead, set `druid.global.http.compressionCodec` or `druid.broker.http.compressionCodec` to `zstd`, `gzip`, or `identity`. Each service decodes `zstd`, `gzip`, and `deflate` responses.

## Enabling zstd

zstd is not enabled by default.
It compresses faster than gzip and produces smaller responses, but it uses much more memory for each response in flight. See [Memory usage](#memory-usage).

Each server decides which encoding it responds with, so enable zstd only on the servers whose responses benefit from it.
Druid's internal HTTP client already accepts zstd, so the clients need no change.
For example, to reduce the CPU that the Coordinator spends compressing the segment lists that Brokers poll, set the following on the Coordinator only:

```
druid.server.http.compression.codecs=["zstd", "gzip"]
```

Brokers then receive segment lists from the Coordinator compressed with zstd, while Historicals and real-time tasks keep responding to queries with gzip.

## Memory usage

zstd uses much more memory than gzip for each response in flight, on both the server that compresses it and the client that decodes it.
The memory is native memory, outside the JVM heap and outside `-XX:MaxDirectMemorySize`, so JVM memory limits do not cover it.
The following are approximate figures for one response larger than the zstd window, which is 512 KB at level 1, 2 MB at level 3, 4 MB at level 9, and 8 MB at level 19.
Smaller responses use less memory on the client.

|Side|gzip (level 6)|zstd level 1|zstd level 3|zstd level 9|zstd level 19|
|----|--------------|------------|------------|------------|-------------|
|Server (encoder)|250 KB|0.9 MB|3 MB|15 MB|90 MB|
|Client (decoder)|40 KB|0.8 MB|2.3 MB|4.5 MB|8.5 MB|

Each zstd decoder also allocates a 128 KB buffer on the heap.

The Broker is affected the most if zstd is enabled on Historicals or real-time tasks, because it decodes one response for each data server request in flight, up to `druid.broker.http.numConnections` for each data server.
For example, with 20 connections to each of 400 Historicals, zstd at level 1 can use up to about 6.5 GB of native memory, compared with about 320 MB with gzip.
If you enable zstd on data servers, leave enough memory outside the heap and direct memory for this, especially in containers with a fixed memory limit.
Alternatively, set `druid.broker.http.compressionCodec` to `gzip` on the Broker to keep its query traffic on gzip.
This does not affect the Broker's requests to the Coordinator, which use `druid.global.http.compressionCodec`.
Higher values of `druid.server.http.compression.zstd.level` increase memory further.
