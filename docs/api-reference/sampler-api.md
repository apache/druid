---
id: sampler-api
title: Sampler API
sidebar_label: Sampler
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

Use the sampler to preview how Druid parses input rows before submitting an ingestion task.
Sampling returns the preview in the response. It does not publish segments or create a datasource.

## Sample input rows

`POST` `/druid/indexer/v1/sampler`

Send a JSON [ingestion spec](../ingestion/ingestion-spec.md) inside the `spec` field.
For batch input, set the top-level `type` to `index`.
You can set `samplerConfig.numRows` to limit the size of the sample.
The default is 200 rows and the maximum is 5,000. The sampler can return fewer rows if the input ends
or the sampling timeout expires. To allow more time for sampling, increase
`samplerConfig.timeoutMs` from its default of 10,000 milliseconds.

On clusters with authorization enabled, the request requires `STATE WRITE` permission. If input
source security is enabled, it also requires read access to the input source type.

### Example

This request previews one JSON row with an [inline input source](../ingestion/input-sources.md#inline-input-source).
Run it against the Router in a local quickstart:

```bash
curl -X POST 'http://localhost:8888/druid/indexer/v1/sampler' \
  -H 'Content-Type: application/json' \
  --data-binary @- <<'JSON'
{
  "type": "index",
  "spec": {
    "dataSchema": {
      "dataSource": "sample",
      "timestampSpec": { "column": "observed", "format": "iso" },
      "dimensionsSpec": { "dimensions": ["city"] }
    },
    "ioConfig": {
      "type": "index",
      "inputSource": {
        "type": "inline",
        "data": "{\"observed\":\"2026-01-15T09:00:00Z\",\"city\":\"Denver\"}"
      },
      "inputFormat": { "type": "json" }
    }
  },
  "samplerConfig": { "numRows": 1 }
}
JSON
```

Compare `data[0].input` with `data[0].parsed` in the response. For this row, the input contains
the original `observed` string. The parsed row contains `city` and a `__time` value in milliseconds
since the Unix epoch. If a row cannot be parsed, check its `unparseable` and `error` fields instead.

The top-level `numRowsRead` and `numRowsIndexed` counts refer to the sample, not to rows stored in Druid.
