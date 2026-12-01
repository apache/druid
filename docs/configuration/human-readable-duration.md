---
id: human-readable-duration
title: "Human-readable Duration Configuration Reference"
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

This page documents human-readable durations used by supported Druid timeout settings.

## Supported formats

Druid accepts three duration representations:

1. A non-negative integer representing milliseconds, such as `30000`.
2. A non-negative integer followed by a lowercase unit, such as `30s`, `5m`, or `2h`.
3. A fixed-length ISO-8601 duration, such as `PT30S`, `PT5M`, or `P1W`.

For example:

```properties
druid.global.http.readTimeout=30s
druid.global.http.unusedConnectionTimeout=25s
druid.global.http.connectTimeout=PT10S
druid.server.http.defaultQueryTimeout=30000
```

## Supported unit suffixes

| Suffix | Unit |
|---|---|
| `ms` | Milliseconds |
| `s` | Seconds |
| `m` | Minutes |
| `h` | Hours |
| `d` | Days |

An optional leading plus sign is accepted for integer values (for example, `+30000` or `+30s`).
Suffixes are lowercase and must follow an integer directly. For example, `5m` is valid, while `5 m` and `1.5h` are not supported.

## ISO-8601 durations

Supported fixed-length ISO-8601 values include:

| Value | Meaning |
|---|---|
| `PT30S` | 30 seconds |
| `PT5M` | 5 minutes |
| `PT2H` | 2 hours |
| `P1D` | 1 day |
| `P1W` | 7 days |
| `P1W2D` | 9 days |
| `PT1.5S` | 1.5 seconds |

ISO weeks represent fixed seven-day intervals. ISO durations containing weeks require unsigned week and day components.
Calendar-based periods containing months or years, such as `P1M` or `P1Y`, are not supported, even when those components are zero (for example, `P0Y`).

## Precision and compatibility

Human-readable durations support millisecond precision. The smallest
supported unit is one millisecond (`ms`).

Fixed-length ISO-8601 durations may contain fractional seconds when
they represent a whole number of milliseconds. For example, `PT1.5S`
and `PT0.001S` are supported, while `PT0.000001S` is not.

Negative durations, fractional-millisecond durations, and durations
exceeding `Long.MAX_VALUE` milliseconds are rejected.
Empty duration strings are also rejected; use `0` for a zero duration where supported.

Existing numeric millisecond values remain supported across the full
non-negative long range, subject to individual timeout validation
constraints.

For the query context `timeout` parameter, use non-negative integer
milliseconds or one of the supported human-readable duration formats.
Legacy numeric multiplier strings such as `5M` and `10K`, decimal
numeric values, and scientific notation strings are not supported.

The lowercase `m` suffix now represents minutes rather than a numeric
multiplier. For example, `5m` previously represented 5,000,000
milliseconds in the query context, but now represents 300,000
milliseconds. Use integer milliseconds to preserve the previous timeout.

ISO-8601 duration parsing is case-insensitive.

Configuration duration values are serialized as numeric milliseconds.
Query context values retain their original representation.

Use human-readable query context timeout values only after all Druid
nodes have been upgraded to a version supporting this feature.
