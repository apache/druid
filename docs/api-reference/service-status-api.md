---
id: service-status-api
title: Service status API
sidebar_label: Service status
---
import Tabs from '@theme/Tabs';
import TabItem from '@theme/TabItem';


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


This document describes the API endpoints to retrieve service status, cluster information for Apache&circledR; Druid.

In this document, `http://SERVICE_IP:SERVICE_PORT` is a placeholder for the server address of deployment and the service port. For example, on the quickstart configuration, replace `http://ROUTER_IP:ROUTER_PORT` with `http://localhost:8888`.

## Common

All services support the following endpoints.

You can use each endpoint with the ports for each type of service. The following table contains port addresses for a local configuration:

|Service|Port address|
| ------ | ------------ |
| Coordinator|8081|
| Overlord|8081|
| Router|8888|
| Broker|8082|
| Historical|8083|
| Middle Manager|8091|

### Get service information

Retrieves the Druid version, loaded extensions, memory used, total memory, and other useful information about the individual service.

Modify the host and port for the endpoint to match the service to query. Refer to the [default service ports](#common) for the port numbers.

#### URL

`GET` `/status`

#### Responses

<Tabs>

<TabItem value="1" label="200 SUCCESS">


<br/>

*Successfully retrieved service information*

</TabItem>
</Tabs>

---

#### Sample request

<Tabs>

<TabItem value="2" label="cURL">


```shell
curl "http://ROUTER_IP:ROUTER_PORT/status"
```

</TabItem>
<TabItem value="3" label="HTTP">


```http
GET /status HTTP/1.1
Host: http://ROUTER_IP:ROUTER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "version": "26.0.0",
    "modules": [
        {
            "name": "org.apache.druid.common.aws.AWSModule",
            "artifact": "druid-aws-common",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.common.gcp.GcpModule",
            "artifact": "druid-gcp-common",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.storage.hdfs.HdfsStorageDruidModule",
            "artifact": "druid-hdfs-storage",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.indexing.kafka.KafkaIndexTaskModule",
            "artifact": "druid-kafka-indexing-service",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.query.aggregation.datasketches.theta.SketchModule",
            "artifact": "druid-datasketches",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.query.aggregation.datasketches.theta.oldapi.OldApiSketchModule",
            "artifact": "druid-datasketches",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.query.aggregation.datasketches.quantiles.DoublesSketchModule",
            "artifact": "druid-datasketches",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.query.aggregation.datasketches.tuple.ArrayOfDoublesSketchModule",
            "artifact": "druid-datasketches",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.query.aggregation.datasketches.hll.HllSketchModule",
            "artifact": "druid-datasketches",
            "version": "26.0.0"
        },
        {
            "name": "org.apache.druid.query.aggregation.datasketches.kll.KllSketchModule",
            "artifact": "druid-datasketches",
            "version": "26.0.0"
        }
    ],
    "memory": {
        "maxMemory": 268435456,
        "totalMemory": 268435456,
        "freeMemory": 139060688,
        "usedMemory": 129374768,
        "directMemory": 134217728
    }
  }
  ```
</details>

### Get service health

Retrieves the online status of the individual Druid service. It is a simple health check to determine if the service is running and accessible. If online, it will always return a boolean `true` value, indicating that the service can receive API calls. This endpoint is suitable for automated health checks.

Modify the host and port for the endpoint to match the service to query. Refer to the [default service ports](#common) for the port numbers.

Additional checks for readiness should use the [Historical segment readiness](#get-segment-readiness) and [Broker query readiness](#get-broker-query-readiness) endpoints.

#### URL

`GET` `/status/health`

#### Responses

<Tabs>

<TabItem value="4" label="200 SUCCESS">


<br/>

*Successfully retrieved service health*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="5" label="cURL">


```shell
curl "http://ROUTER_IP:ROUTER_PORT/status/health"
```

</TabItem>
<TabItem value="6" label="HTTP">


```http
GET /status/health HTTP/1.1
Host: http://ROUTER_IP:ROUTER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  true
  ```

</details>


### Get configuration properties

Retrieves the current configuration properties of the individual service queried.

Modify the host and port for the endpoint to match the service to query. Refer to the [default service ports](#common) for the port numbers.

#### URL

`GET` `/status/properties`

#### Responses

<Tabs>

<TabItem value="7" label="200 SUCCESS">


<br/>

*Successfully retrieved service configuration properties*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="8" label="cURL">


```shell
curl "http://ROUTER_IP:ROUTER_PORT/status/properties"
```

</TabItem>
<TabItem value="9" label="HTTP">


```http
GET /status/properties HTTP/1.1
Host: http://ROUTER_IP:ROUTER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
{
    "gopherProxySet": "false",
    "awt.toolkit": "sun.lwawt.macosx.LWCToolkit",
    "druid.monitoring.monitors": "[\"org.apache.druid.java.util.metrics.JvmMonitor\"]",
    "java.specification.version": "11",
    "sun.cpu.isalist": "",
    "druid.plaintextPort": "8888",
    "sun.jnu.encoding": "UTF-8",
    "druid.indexing.doubleStorage": "double",
    "druid.metadata.storage.connector.port": "1527",
    "java.class.path": "/Users/genericUserPath",
    "log4j.shutdownHookEnabled": "true",
    "java.vm.vendor": "Homebrew",
    "sun.arch.data.model": "64",
    "druid.extensions.loadList": "[\"druid-hdfs-storage\", \"druid-kafka-indexing-service\", \"druid-datasketches\"]",
    "java.vendor.url": "https://github.com/Homebrew/homebrew-core/issues",
    "druid.router.coordinatorServiceName": "druid/coordinator",
    "user.timezone": "UTC",
    "druid.global.http.eagerInitialization": "false",
    "os.name": "Mac OS X",
    "java.vm.specification.version": "11",
    "sun.java.launcher": "SUN_STANDARD",
    "user.country": "US",
    "sun.boot.library.path": "/opt/homebrew/Cellar/openjdk@11/11.0.19/libexec/openjdk.jdk/Contents/Home/lib",
    "sun.java.command": "org.apache.druid.cli.Main server router",
    "http.nonProxyHosts": "local|*.local|169.254/16|*.169.254/16",
    "jdk.debug": "release",
    "druid.metadata.storage.connector.host": "localhost",
    "sun.cpu.endian": "little",
    "druid.zk.paths.base": "/druid",
    "user.home": "/Users/genericUser",
    "user.language": "en",
    "java.specification.vendor": "Oracle Corporation",
    "java.version.date": "2023-04-18",
    "java.home": "/opt/homebrew/Cellar/openjdk@11/11.0.19/libexec/openjdk.jdk/Contents/Home",
    "druid.service": "druid/router",
    "druid.selectors.coordinator.serviceName": "druid/coordinator",
    "druid.metadata.storage.connector.connectURI": "jdbc:derby://localhost:1527/var/druid/metadata.db;create=true",
    "file.separator": "/",
    "druid.selectors.indexing.serviceName": "druid/overlord",
    "java.vm.compressedOopsMode": "Zero based",
    "druid.metadata.storage.type": "derby",
    "line.separator": "\n",
    "druid.log.path": "/Users/genericUserPath",
    "java.vm.specification.vendor": "Oracle Corporation",
    "java.specification.name": "Java Platform API Specification",
    "druid.indexer.logs.directory": "var/druid/indexing-logs",
    "java.awt.graphicsenv": "sun.awt.CGraphicsEnvironment",
    "druid.router.defaultBrokerServiceName": "druid/broker",
    "druid.storage.storageDirectory": "var/druid/segments",
    "sun.management.compiler": "HotSpot 64-Bit Tiered Compilers",
    "ftp.nonProxyHosts": "local|*.local|169.254/16|*.169.254/16",
    "java.runtime.version": "11.0.19+0",
    "user.name": "genericUser",
    "druid.indexer.logs.type": "file",
    "druid.host": "localhost",
    "log4j2.is.webapp": "false",
    "path.separator": ":",
    "os.version": "12.6.5",
    "druid.lookup.enableLookupSyncOnStartup": "false",
    "java.runtime.name": "OpenJDK Runtime Environment",
    "druid.zk.service.host": "localhost",
    "file.encoding": "UTF-8",
    "druid.sql.planner.useGroupingSetForExactDistinct": "true",
    "druid.router.managementProxy.enabled": "true",
    "java.vm.name": "OpenJDK 64-Bit Server VM",
    "java.vendor.version": "Homebrew",
    "druid.startup.logging.logProperties": "true",
    "java.vendor.url.bug": "https://github.com/Homebrew/homebrew-core/issues",
    "log4j.shutdownCallbackRegistry": "org.apache.druid.common.config.Log4jShutdown",
    "java.io.tmpdir": "var/tmp",
    "druid.sql.enable": "true",
    "druid.emitter.logging.logLevel": "info",
    "java.version": "11.0.19",
    "user.dir": "/Users/genericUser/Downloads/apache-druid-26.0.0",
    "os.arch": "aarch64",
    "java.vm.specification.name": "Java Virtual Machine Specification",
    "druid.node.type": "router",
    "java.awt.printerjob": "sun.lwawt.macosx.CPrinterJob",
    "sun.os.patch.level": "unknown",
    "java.util.logging.manager": "org.apache.logging.log4j.jul.LogManager",
    "java.library.path": "/Users/genericUserPath",
    "java.vendor": "Homebrew",
    "java.vm.info": "mixed mode",
    "java.vm.version": "11.0.19+0",
    "druid.emitter": "noop",
    "sun.io.unicode.encoding": "UnicodeBig",
    "druid.storage.type": "local",
    "java.class.version": "55.0",
    "socksNonProxyHosts": "local|*.local|169.254/16|*.169.254/16",
    "druid.server.hiddenProperties": "[\"druid.s3.accessKey\",\"druid.s3.secretKey\",\"druid.metadata.storage.connector.password\", \"password\", \"key\", \"token\", \"pwd\", \"secret\", \"passphrase\", \"basicAuthentication\", \"druid.emitter.kafka.producer.hiddenProperties\"]"
}
```

</details>

### Get node discovery status and cluster integration confirmation

Retrieves a JSON map of the form `{"selfDiscovered": true/false}`, indicating whether the node has received a confirmation from the central node discovery mechanism (currently ZooKeeper) of the Druid cluster that the node has been added to the cluster.

Only consider a Druid node "healthy" or "ready" in automated deployment/container management systems when this endpoint returns `{"selfDiscovered": true}`. Nodes experiencing network issues may become isolated and are not healthy.

#### URL

`GET` `/status/selfDiscovered/status`

#### Responses

<Tabs>

<TabItem value="10" label="200 SUCCESS">


<br/>

*Node was successfully added to the cluster*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="11" label="cURL">


```shell
curl "http://ROUTER_IP:ROUTER_PORT/status/selfDiscovered/status"
```

</TabItem>
<TabItem value="12" label="HTTP">


```http
GET /status/selfDiscovered/status HTTP/1.1
Host: http://ROUTER_IP:ROUTER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "selfDiscovered": true
  }
  ```

</details>


### Get node self-discovery status

Returns an HTTP status code to indicate node discovery within the Druid cluster. This endpoint is similar to the `status/selfDiscovered/status` endpoint, but relies on HTTP status codes alone.
Use this endpoint for monitoring checks that are unable to examine the response body. For example, AWS load balancer health checks.

#### URL

`GET` `/status/selfDiscovered`

#### Responses

<Tabs>

<TabItem value="13" label="200 SUCCESS">


<br/>

*Successfully retrieved node status*

</TabItem>
<TabItem value="14" label="503 SERVICE UNAVAILABLE">


<br/>

*Unsuccessful node self-discovery*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="15" label="cURL">


```shell
curl "http://ROUTER_IP:ROUTER_PORT/status/selfDiscovered"
```

</TabItem>
<TabItem value="16" label="HTTP">


```http
GET /status/selfDiscovered HTTP/1.1
Host: http://ROUTER_IP:ROUTER_PORT
```

</TabItem>
</Tabs>

#### Sample response

A successful response to this endpoint results in an empty response body.

## Coordinator

### Get Coordinator leader address

Retrieves the address of the current leader Coordinator of the cluster. If any request is sent to a non-leader Coordinator, the request is automatically redirected to the leader Coordinator.

#### URL

`GET` `/druid/coordinator/v1/leader`

#### Responses

<Tabs>

<TabItem value="17" label="200 SUCCESS">


<br/>

*Successfully retrieved leader Coordinator address*

</TabItem>
</Tabs>

---

#### Sample request

<Tabs>

<TabItem value="18" label="cURL">


```shell
curl "http://ROUTER_IP:ROUTER_PORT/druid/coordinator/v1/leader"
```

</TabItem>
<TabItem value="19" label="HTTP">


```http
GET /druid/coordinator/v1/leader HTTP/1.1
Host: http://ROUTER_IP:ROUTER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  http://localhost:8081
  ```

</details>

### Get Coordinator leader status

Retrieves a JSON object with a `leader` key. Returns `true` if this server is the current leader Coordinator of the cluster. To get the individual address of the leader Coordinator node, see the [leader endpoint](#get-coordinator-leader-address).

Use this endpoint as a load balancer status check when you only want the active leader to be considered in-service at the load balancer.

#### URL

`GET` `/druid/coordinator/v1/isLeader`

#### Responses

<Tabs>

<TabItem value="20" label="200 SUCCESS">


<br/>

*Current server is the leader*

</TabItem>
<TabItem value="21" label="404 NOT FOUND">


<br/>

*Current server is not the leader*

</TabItem>
</Tabs>

---

#### Sample request

<Tabs>

<TabItem value="22" label="cURL">


```shell
curl "http://COORDINATOR_IP:COORDINATOR_PORT/druid/coordinator/v1/isLeader"
```

</TabItem>
<TabItem value="23" label="HTTP">


```http
GET /druid/coordinator/v1/isLeader HTTP/1.1
Host: http://COORDINATOR_IP:COORDINATOR_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "leader": true
  }
  ```

</details>


### Get Historical Cloning Status

Retrieves the current status of Historical cloning from the Coordinator.

#### URL

`GET` `/druid/coordinator/v1/config/cloneStatus`

#### Responses

<Tabs>

<TabItem value="56" label="200 SUCCESS">


<br/>

*Successfully retrieved cloning status*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="58" label="cURL">


```shell
curl "http://COORDINATOR_IP:COORDINATOR_PORT/druid/coordinator/v1/config/cloneStatus"
```

</TabItem>
<TabItem value="59" label="HTTP">


```http
GET /druid/coordinator/v1/config/cloneStatus HTTP/1.1
Host: http://COORDINATOR_IP:COORDINATOR_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

```json
{
  "cloneStatus": [
    {
      "sourceServer": "localhost:8089",
      "targetServer": "localhost:8083",
      "state": "IN_PROGRESS",
      "segmentLoadsRemaining": 0,
      "segmentDropsRemaining": 0,
      "bytesToLoad": 0
    }
  ]
}
```

</details>

### Get Historical replication status

Retrieves the replication status of the segments that are loaded on a Historical.
A segment is fully replicated if other Historicals have at least `minReplicas` loaded replicas of the segment.
The replica on the given Historical does not count. A replica in a drop queue does not count.

Use this endpoint to make sure that you can stop a Historical without loss of segment availability, for example during a rolling upgrade.

The Coordinator computes the replica counts in each Coordinator run. Thus, the result can be slightly stale.

#### URL

`GET` `/druid/coordinator/v1/replication/status`

#### Query parameters

|Parameter|Type|Description|
|---|---|---|
|`historical`|String|Required. The name of the Historical, in the format `{hostname}:{port}`. Use the name that [`GET /druid/coordinator/v1/servers`](./legacy-metadata-api.md#server-information) returns. If TLS is enabled, the port is the TLS port.|
|`minReplicas`|Integer|Optional. The minimum number of loaded replicas of each segment on other Historicals. The value must be at least 1. Defaults to 1.|

#### Responses

<Tabs>

<TabItem value="60" label="200 SUCCESS">


<br/>

*Successfully retrieved the replication status*

</TabItem>
<TabItem value="61" label="400 BAD REQUEST">


<br/>

*The `historical` parameter is missing, or the `minReplicas` parameter is less than 1*

</TabItem>
<TabItem value="62" label="404 NOT FOUND">


<br/>

*The server is not a known Historical, or the Coordinator has not computed the replica counts yet*

</TabItem>
</Tabs>

---

The response contains the following fields:

|Field|Description|
|-----|-----------|
|`fullyReplicated`|`true` if each segment on the Historical has at least `minReplicas` loaded replicas on other Historicals.|
|`loadedSegments`|The number of segments that are loaded on the Historical.|
|`underReplicatedSegments`|The number of segments on the Historical that have fewer than `minReplicas` loaded replicas on other Historicals.|

#### Sample request

The following example retrieves the replication status of the segments on the Historical `localhost:8083`:

<Tabs>

<TabItem value="63" label="cURL">


```shell
curl "http://COORDINATOR_IP:COORDINATOR_PORT/druid/coordinator/v1/replication/status?historical=localhost:8083&minReplicas=1"
```

</TabItem>
<TabItem value="64" label="HTTP">


```http
GET /druid/coordinator/v1/replication/status?historical=localhost:8083&minReplicas=1 HTTP/1.1
Host: http://COORDINATOR_IP:COORDINATOR_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

```json
{
  "fullyReplicated": false,
  "loadedSegments": 120,
  "underReplicatedSegments": 3
}
```

</details>

### Get Broker dynamic configuration view

Retrieves the list of Brokers which have an up-to-date view of Coordinator dynamic configuration.

#### URL

`GET` `/druid/coordinator/v1/config/syncedBrokers`

#### Responses

<Tabs>

<TabItem value="56" label="200 SUCCESS">


<br/>

*Successfully retrieved Broker Configuration view*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="58" label="cURL">


```shell
curl "http://COORDINATOR_IP:COORDINATOR_PORT/druid/coordinator/v1/config/syncedBrokers"
```

</TabItem>
<TabItem value="59" label="HTTP">


```http
GET /druid/coordinator/v1/config/syncedBrokers HTTP/1.1
Host: http://COORDINATOR_IP:COORDINATOR_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

```json
{
  "syncedBrokers": [
    {
      "host": "localhost",
      "port": 8082,
      "lastSyncTimestampMillis": 1745756337472
    }
  ]
}
```

</details>

## Overlord

### Get Overlord leader address

Retrieves the address of the current leader Overlord of the cluster. In a cluster of multiple Overlords, only one Overlord assumes the leading role, while the remaining Overlords remain on standby.

#### URL

`GET` `/druid/indexer/v1/leader`

#### Responses

<Tabs>

<TabItem value="24" label="200 SUCCESS">


<br/>

*Successfully retrieved leader Overlord address*

</TabItem>
</Tabs>

---

#### Sample request

<Tabs>

<TabItem value="25" label="cURL">


```shell
curl "http://ROUTER_IP:ROUTER_PORT/druid/indexer/v1/leader"
```

</TabItem>
<TabItem value="26" label="HTTP">


```http
GET /druid/indexer/v1/leader HTTP/1.1
Host: http://ROUTER_IP:ROUTER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  http://localhost:8081
  ```

</details>


### Get Overlord leader status

Retrieves a JSON object with a `leader` property. The value can be `true` or `false`, indicating if this server is the current leader Overlord of the cluster. To get the individual address of the leader Overlord node, see the [leader endpoint](#get-overlord-leader-address).

Use this endpoint as a load balancer status check when you only want the active leader to be considered in-service at the load balancer.

#### URL

`GET` `/druid/indexer/v1/isLeader`

#### Responses

<Tabs>

<TabItem value="27" label="200 SUCCESS">


<br/>

*Current server is the leader*

</TabItem>
<TabItem value="28" label="404 NOT FOUND">


<br/>

*Current server is not the leader*

</TabItem>
</Tabs>

---

#### Sample request

<Tabs>

<TabItem value="29" label="cURL">


```shell
curl "http://OVERLORD_IP:OVERLORD_PORT/druid/indexer/v1/isLeader"
```

</TabItem>
<TabItem value="30" label="HTTP">


```http
GET /druid/indexer/v1/isLeader HTTP/1.1
Host: http://OVERLORD_IP:OVERLORD_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "leader": true
  }
  ```

</details>


## Middle Manager

### Get Middle Manager state status

Retrieves the enabled state of the Middle Manager process. Returns JSON object keyed by the combined `druid.host` and `druid.port` with a boolean `true` or `false` state as the value.

#### URL

`GET` `/druid/worker/v1/enabled`

#### Responses

<Tabs>

<TabItem value="31" label="200 SUCCESS">


<br/>

*Successfully retrieved Middle Manager state*

</TabItem>
</Tabs>

---

#### Sample request

<Tabs>

<TabItem value="32" label="cURL">


```shell
curl "http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT/druid/worker/v1/enabled"
```

</TabItem>
<TabItem value="33" label="HTTP">


```http
GET /druid/worker/v1/enabled HTTP/1.1
Host: http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "localhost:8091": true
  }
  ```

</details>

### Get active tasks

Retrieves a list of active tasks being run on the Middle Manager. Returns JSON list of task ID strings. Note that for normal usage, you should use the `/druid/indexer/v1/tasks` [Tasks API](./tasks-api.md) endpoint or one of the task state specific variants instead.

#### URL

`GET` `/druid/worker/v1/tasks`

#### Responses

<Tabs>

<TabItem value="34" label="200 SUCCESS">


<br/>

*Successfully retrieved active tasks*

</TabItem>
</Tabs>

---

#### Sample request

<Tabs>

<TabItem value="35" label="cURL">


```shell
curl "http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT/druid/worker/v1/tasks"
```

</TabItem>
<TabItem value="36" label="HTTP">


```http
GET /druid/worker/v1/tasks HTTP/1.1
Host: http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  [
    "index_parallel_wikipedia_mgchefio_2023-06-13T22:18:05.360Z"
  ]
  ```

</details>

### Get task log

Retrieves task log output stream by task ID. For normal usage, you should use the `/druid/indexer/v1/task/{taskId}/log`
[Tasks API](./tasks-api.md) endpoint instead.

#### URL

`GET` `/druid/worker/v1/task/{taskId}/log`

### Shut down running task

Shuts down a running task by ID. For normal usage, you should use the `/druid/indexer/v1/task/{taskId}/shutdown`
[Tasks API](./tasks-api.md) endpoint instead.

#### URL

`POST` `/druid/worker/v1/task/{taskId}/shutdown`

#### Responses
<Tabs>

<TabItem value="37" label="200 SUCCESS">


<br/>

*Successfully shut down a task*

</TabItem>
</Tabs>

---

#### Sample request

The following example shuts down a task with specified ID `index_kafka_wikiticker_f7011f8ffba384b_fpeclode`.

<Tabs>

<TabItem value="38" label="cURL">


```shell
curl "http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT/druid/worker/v1/task/index_kafka_wikiticker_f7011f8ffba384b_fpeclode/shutdown"
```

</TabItem>
<TabItem value="39" label="HTTP">


```http
POST /druid/worker/v1/task/index_kafka_wikiticker_f7011f8ffba384b_fpeclode/shutdown HTTP/1.1
Host: http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "task":"index_kafka_wikiticker_f7011f8ffba384b_fpeclode"
  }
  ```

</details>

### Disable Middle Manager

Disables a Middle Manager, causing it to stop accepting new tasks but complete all existing tasks. Returns a JSON  object
keyed by the combined `druid.host` and `druid.port`.

#### URL

`POST` `/druid/worker/v1/disable`

#### Responses

<Tabs>

<TabItem value="40" label="200 SUCCESS">


<br/>

*Successfully disabled Middle Manager*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="41" label="cURL">


```shell
curl "http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT/druid/worker/v1/disable"
```

</TabItem>
<TabItem value="42" label="HTTP">


```http
POST /druid/worker/v1/disable HTTP/1.1
Host: http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "localhost:8091":"disabled"
  }
  ```

</details>

### Enable Middle Manager

Enables a Middle Manager, allowing it to accept new tasks again if it was previously disabled. Returns a JSON object keyed by the combined `druid.host` and `druid.port`.

#### URL

`POST` `/druid/worker/v1/enable`

#### Responses

<Tabs>

<TabItem value="43" label="200 SUCCESS">


<br/>

*Successfully enabled Middle Manager*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="44" label="cURL">


```shell
curl "http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT/druid/worker/v1/enable"
```

</TabItem>
<TabItem value="45" label="HTTP">


```http
POST /druid/worker/v1/enable HTTP/1.1
Host: http://MIDDLEMANAGER_IP:MIDDLEMANAGER_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "localhost:8091":"enabled"
  }
  ```

</details>

## Historical

### Get segment load status

Retrieves a JSON object of the form `{"cacheInitialized":value}`, where value is either `true` or `false` indicating if all segments in the local cache have been loaded.

Use this endpoint to know when a Broker service is ready to accept queries after a restart.

#### URL

`GET` `/druid/historical/v1/loadstatus`

#### Responses

<Tabs>

<TabItem value="46" label="200 SUCCESS">


<br/>

*Successfully retrieved status*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="47" label="cURL">


```shell
curl "http://HISTORICAL_IP:HISTORICAL_PORT/druid/historical/v1/loadstatus"
```

</TabItem>
<TabItem value="48" label="HTTP">


```http
GET /druid/historical/v1/loadstatus HTTP/1.1
Host: http://HISTORICAL_IP:HISTORICAL_PORT
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "cacheInitialized": true
  }
  ```

</details>

### Get segment readiness

Retrieves a status code to indicate if all segments in the local cache have been loaded. Similar to `/druid/historical/v1/loadstatus`, but instead of returning JSON with a flag, it returns status codes.

#### URL

`GET` `/druid/historical/v1/readiness`

#### Responses

<Tabs>

<TabItem value="49" label="200 SUCCESS">


<br/>

*Segments in local cache successfully loaded*

</TabItem>
<TabItem value="50" label="503 SERVICE UNAVAILABLE">


<br/>

*Segments in local cache have not been loaded*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="51" label="cURL">


```shell
curl "http://HISTORICAL_IP:HISTORICAL_PORT/druid/historical/v1/readiness"
```

</TabItem>
<TabItem value="52" label="HTTP">


```http
GET /druid/historical/v1/readiness HTTP/1.1
Host: http://HISTORICAL_IP:HISTORICAL_PORT
```

</TabItem>
</Tabs>

#### Sample response

A successful response to this endpoint results in an empty response body.

## Load Status

### Get Broker query load status

Retrieves a flag indicating if the Broker knows about all segments in the cluster. Use this endpoint to know when a Broker service is ready to accept queries after a restart.

#### URL

`GET` `/druid/broker/v1/loadstatus`

#### Responses

<Tabs>

<TabItem value="53" label="200 SUCCESS">


<br/>

*Segments successfully loaded*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="54" label="cURL">


```shell
curl "http://BROKER_IP:BROKER_PORT/druid/broker/v1/loadstatus"
```

</TabItem>
<TabItem value="55" label="HTTP">


```http
GET /druid/broker/v1/loadstatus HTTP/1.1
Host: http://<BROKER_IP>:<BROKER_PORT>
```

</TabItem>
</Tabs>

#### Sample response

<details>
  <summary>View the response</summary>

  ```json
  {
    "inventoryInitialized": true
  }
  ```

</details>

### Get Broker query readiness

Retrieves a status code to indicate Broker readiness. Readiness signifies the Broker knows about all segments in the cluster and is ready to accept queries after a restart. Similar to `/druid/broker/v1/loadstatus`, but instead of returning a JSON, it returns status codes.

#### URL

`GET` `/druid/broker/v1/readiness`

#### Responses

<Tabs>

<TabItem value="56" label="200 SUCCESS">


<br/>

*Segments successfully loaded*

</TabItem>
<TabItem value="57" label="503 SERVICE UNAVAILABLE">


<br/>

*Segments have not been loaded*

</TabItem>
</Tabs>

#### Sample request

<Tabs>

<TabItem value="58" label="cURL">


```shell
curl "http://BROKER_IP:BROKER_PORT/druid/broker/v1/readiness"
```

</TabItem>
<TabItem value="59" label="HTTP">


```http
GET /druid/broker/v1/readiness HTTP/1.1
Host: http://BROKER_IP:BROKER_PORT
```

</TabItem>
</Tabs>

#### Sample response

A successful response to this endpoint results in an empty response body.
