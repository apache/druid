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

package org.apache.druid.storage.s3;

import com.sun.net.httpserver.HttpServer;
import org.apache.druid.common.aws.AWSClientConfig;
import org.apache.druid.common.aws.AWSEndpointConfig;
import org.apache.druid.data.input.s3.S3InputSourceConfig;
import org.apache.druid.guice.StartupInjectorBuilder;
import org.apache.druid.query.context.RequestHeaderContextConfig;
import org.apache.druid.query.context.RequestHeaders;
import org.easymock.Capture;
import org.easymock.EasyMock;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import software.amazon.awssdk.auth.credentials.AnonymousCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.retries.api.RetryStrategy;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.Grant;
import software.amazon.awssdk.services.s3.model.Grantee;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.auth.StsCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.services.sts.model.AssumeRoleResponse;
import software.amazon.awssdk.services.sts.model.Credentials;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.transfer.s3.model.CompletedFileUpload;
import software.amazon.awssdk.transfer.s3.model.FileUpload;
import software.amazon.awssdk.transfer.s3.model.UploadFileRequest;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.file.Files;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;


public class ServerSideEncryptingAmazonS3Test
{
  private static final String INTERMEDIATE_ROLE_ARN = "arn:aws:iam::123456789012:role/intermediate";
  private static final String TARGET_ROLE_ARN = "arn:aws:iam::123456789012:role/target";

  private static final AWSEndpointConfig REGION_CONFIG = new AWSEndpointConfig()
  {
    @Override
    public String getSigningRegion()
    {
      return "us-east-1";
    }
  };

  private static final AWSEndpointConfig INTERMEDIATE_REGION_CONFIG = new AWSEndpointConfig()
  {
    @Override
    public String getSigningRegion()
    {
      return "eu-south-1";
    }
  };

  @TempDir
  public File temporaryFolder;

  private S3Client mockS3Client;
  private ServerSideEncryption mockServerSideEncryption;
  private S3TransferConfig mockTransferConfig;


  @BeforeEach
  public void setup()
  {
    mockS3Client = EasyMock.createMock(S3Client.class);
    mockServerSideEncryption = EasyMock.createMock(ServerSideEncryption.class);
    mockTransferConfig = EasyMock.createMock(S3TransferConfig.class);
  }

  @Test
  public void testSignedSyncAndAsyncRequestsRetainTraceAcrossRetries() throws Exception
  {
    for (final boolean propagationEnabled : new boolean[]{true, false}) {
      checkSignedRequests(propagationEnabled);
    }
  }

  private void checkSignedRequests(final boolean propagationEnabled) throws Exception
  {
    final boolean previous = RequestHeaders.isEnabled();
    final Properties properties = new Properties();
    if (!propagationEnabled) {
      properties.setProperty("druid.request.headers.headerToContextKey", "{}");
    }
    final List<String> received = Collections.synchronizedList(new ArrayList<>());
    final List<String> signatures = Collections.synchronizedList(new ArrayList<>());
    final List<List<String>> grants = Collections.synchronizedList(new ArrayList<>());
    final AtomicInteger attempts = new AtomicInteger();
    final HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    server.createContext("/", exchange -> {
      received.add(exchange.getRequestHeaders().getFirst("X-Druid-Trace-Id"));
      signatures.add(exchange.getRequestHeaders().getFirst("Authorization"));
      grants.add(exchange.getRequestHeaders().get("x-amz-grant-full-control"));
      exchange.getRequestBody().readAllBytes();
      exchange.sendResponseHeaders(attempts.getAndIncrement() == 0 ? 503 : 200, -1);
      exchange.close();
    });
    server.start();
    final URI endpoint = URI.create("http://127.0.0.1:" + server.getAddress().getPort());
    final StaticCredentialsProvider credentials = StaticCredentialsProvider.create(AwsBasicCredentials.create("test", "test"));
    final RequestHeaderContextConfig headers = new RequestHeaderContextConfig(Map.of("X-Druid-Trace-Id", "traceId"));
    try (S3Client sync = S3Client.builder()
                                 .credentialsProvider(credentials)
                                 .region(Region.US_EAST_1)
                                 .endpointOverride(endpoint)
                                 .forcePathStyle(true)
                                 .overrideConfiguration(config -> config.addExecutionInterceptor(new S3RequestHeaderInterceptor()))
                                 .build();
         S3AsyncClient async = S3AsyncClient.builder()
                                            .credentialsProvider(credentials)
                                            .region(Region.US_EAST_1)
                                            .endpointOverride(endpoint)
                                            .forcePathStyle(true)
                                            .overrideConfiguration(config -> config.addExecutionInterceptor(new S3RequestHeaderInterceptor()))
                                            .build()) {
      new StartupInjectorBuilder().withProperties(properties).forTests().build();
      Assertions.assertEquals(propagationEnabled, RequestHeaders.isEnabled());
      try (RequestHeaders.Scope ignored = RequestHeaders.open(headers, Map.of("traceId", "sync-trace"))) {
        sync.headObject(request -> request.bucket("bucket").key("key"));
      }
      final CompletableFuture<HeadObjectResponse> response;
      try (RequestHeaders.Scope ignored = RequestHeaders.open(headers, Map.of("traceId", "async-trace"))) {
        response = async.headObject(request -> request.bucket("bucket").key("key"));
      }
      response.get(10, TimeUnit.SECONDS);
      try (RequestHeaders.Scope ignored = RequestHeaders.open(headers, Map.of("traceId", "scope-trace"))) {
        sync.headObject(request -> request.bucket("bucket").key("key")
                                          .overrideConfiguration(config -> config.putHeader("x-druid-trace-id", "explicit")));
      }
      sync.headObject(request -> request.bucket("bucket").key("key"));
      Assertions.assertEquals(5, received.size());
      if (RequestHeaders.isEnabled()) {
        Assertions.assertEquals(List.of("sync-trace", "sync-trace", "async-trace"), received.subList(0, 3));
      } else {
        Assertions.assertEquals(Collections.nCopies(3, null), received.subList(0, 3));
      }
      Assertions.assertEquals("explicit", received.get(3));
      Assertions.assertNull(received.get(4));
      for (int i = 0; i < 4; i++) {
        Assertions.assertEquals(RequestHeaders.isEnabled() || i == 3, signatures.get(i).contains("x-druid-trace-id"));
      }
      final File file = File.createTempFile("trace-upload", ".txt", temporaryFolder);
      Files.writeString(file.toPath(), "upload content");
      final S3TransferConfig transferConfig = new S3TransferConfig();
      transferConfig.setUseTransferManager(true);
      final ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
          sync,
          async,
          new NoopServerSideEncryption(),
          transferConfig,
          ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
      );
      try (RequestHeaders.Scope ignored = RequestHeaders.open(
          new RequestHeaderContextConfig(Map.of("X-Druid-Trace-Id", "traceId", "X-Amz-Grant-Full-Control", "requestGrant")),
          Map.of("traceId", "transfer-trace", "requestGrant", "id=\"propagated\"")
      )) {
        s3.upload("bucket", "key", file, Grant.builder().grantee(Grantee.builder().id("owner").build()).build());
      }
      finally {
        s3.close();
      }
      Assertions.assertEquals(6, received.size());
      Assertions.assertEquals(propagationEnabled ? "transfer-trace" : null, received.get(5));
      Assertions.assertEquals(List.of("id=\"owner\""), grants.get(5));
      Assertions.assertTrue(RequestHeaders.current().isEmpty());
    }
    finally {
      server.stop(0);
      if (previous) {
        properties.remove("druid.request.headers.headerToContextKey");
      } else {
        properties.setProperty("druid.request.headers.headerToContextKey", "{}");
      }
      new StartupInjectorBuilder().withProperties(properties).forTests().build();
    }
  }

  @Test
  public void testConstructor_TransferManagerNullWithoutAsyncClient() throws NoSuchFieldException, IllegalAccessException
  {
    // When no async client is provided, transferManager should be null
    // isUseTransferManager is called in constructor, so we need to set up expectation
    EasyMock.expect(mockTransferConfig.isUseTransferManager()).andReturn(true).anyTimes();
    EasyMock.replay(mockTransferConfig);

    ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        mockS3Client,
        null,  // no async client
        mockServerSideEncryption,
        mockTransferConfig,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
    );

    Field transferManagerField = ServerSideEncryptingAmazonS3.class.getDeclaredField("transferManager");
    transferManagerField.setAccessible(true);
    Object transferManager = transferManagerField.get(s3);

    Assertions.assertNull(transferManager, "TransferManager should be null when no async client provided");
    Assertions.assertNotNull(s3);
    Assertions.assertEquals(mockS3Client, s3.getS3Client());
  }

  @Test
  public void testUpload() throws IOException
  {
    File testFile = File.createTempFile("test-upload", ".txt", temporaryFolder);

    PutObjectResponse mockResponse = PutObjectResponse.builder().build();

    // Set up transfer config to return false for useTransferManager
    EasyMock.expect(mockTransferConfig.isUseTransferManager()).andReturn(false).anyTimes();
    EasyMock.replay(mockTransferConfig);

    // decorate method takes a Builder and returns a Builder
    EasyMock.expect(mockServerSideEncryption.decorate(EasyMock.anyObject(PutObjectRequest.Builder.class)))
        .andAnswer(() -> (PutObjectRequest.Builder) EasyMock.getCurrentArguments()[0]);
    EasyMock.replay(mockServerSideEncryption);

    // The actual call is putObject(PutObjectRequest, RequestBody)
    EasyMock.expect(mockS3Client.putObject(EasyMock.anyObject(PutObjectRequest.class), EasyMock.anyObject(RequestBody.class)))
        .andReturn(mockResponse).once();
    EasyMock.replay(mockS3Client);

    ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        mockS3Client,
        null,
        mockServerSideEncryption,
        mockTransferConfig,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
    );
    s3.upload("bucket", "key", testFile, null);

    EasyMock.verify(mockServerSideEncryption);
    EasyMock.verify(mockS3Client);
  }

  @Test
  public void testUpload_WithGrantFullControlHeaderFormatted() throws IOException
  {
    final File testFile = File.createTempFile("test-upload-acl", ".txt", temporaryFolder);
    PutObjectResponse mockResponse = PutObjectResponse.builder().build();

    // Set up transfer config to return false for useTransferManager
    EasyMock.expect(mockTransferConfig.isUseTransferManager()).andReturn(false).anyTimes();
    EasyMock.replay(mockTransferConfig);

    EasyMock.expect(mockServerSideEncryption.decorate(EasyMock.anyObject(PutObjectRequest.Builder.class)))
            .andAnswer(() -> (PutObjectRequest.Builder) EasyMock.getCurrentArguments()[0]);
    EasyMock.replay(mockServerSideEncryption);

    final org.easymock.Capture<PutObjectRequest> requestCapture = EasyMock.newCapture();
    EasyMock.expect(mockS3Client.putObject(EasyMock.capture(requestCapture), EasyMock.anyObject(RequestBody.class)))
            .andReturn(mockResponse).once();
    EasyMock.replay(mockS3Client);

    final Grant grant = Grant.builder()
                             .grantee(Grantee.builder().id("canonical-id").build())
                             .build();

    ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        mockS3Client,
        null,
        mockServerSideEncryption,
        mockTransferConfig,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
    );
    s3.upload("bucket", "key", testFile, grant);

    Assertions.assertEquals("id=\"canonical-id\"", requestCapture.getValue().grantFullControl());
    EasyMock.verify(mockServerSideEncryption);
    EasyMock.verify(mockS3Client);
  }

  @Test
  public void testPutObjectWithFile() throws IOException
  {
    File testFile = File.createTempFile("test-put-object", ".txt", temporaryFolder);

    PutObjectResponse mockResponse = PutObjectResponse.builder().build();

    // Set up transfer config to return false for useTransferManager
    EasyMock.expect(mockTransferConfig.isUseTransferManager()).andReturn(false).anyTimes();
    EasyMock.replay(mockTransferConfig);

    // decorate method takes a Builder and returns a Builder
    EasyMock.expect(mockServerSideEncryption.decorate(EasyMock.anyObject(PutObjectRequest.Builder.class)))
        .andAnswer(() -> (PutObjectRequest.Builder) EasyMock.getCurrentArguments()[0]);
    EasyMock.replay(mockServerSideEncryption);

    EasyMock.expect(mockS3Client.putObject(EasyMock.anyObject(PutObjectRequest.class), EasyMock.anyObject(RequestBody.class)))
        .andReturn(mockResponse).once();
    EasyMock.replay(mockS3Client);

    ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        mockS3Client,
        null,
        mockServerSideEncryption,
        mockTransferConfig,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
    );
    PutObjectResponse response = s3.putObject("bucket", "key", testFile);

    Assertions.assertNotNull(response);
    EasyMock.verify(mockServerSideEncryption);
    EasyMock.verify(mockS3Client);
  }

  @Test
  public void testConstructor_TransferManagerCreatedWithAsyncClient() throws NoSuchFieldException, IllegalAccessException
  {
    // When async client is provided and useTransferManager is true, transferManager should be created
    S3AsyncClient mockAsyncClient = EasyMock.createMock(S3AsyncClient.class);
    EasyMock.replay(mockAsyncClient);

    EasyMock.expect(mockTransferConfig.isUseTransferManager()).andReturn(true).anyTimes();
    EasyMock.replay(mockTransferConfig);

    ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        mockS3Client,
        mockAsyncClient,
        mockServerSideEncryption,
        mockTransferConfig,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
    );

    Field transferManagerField = ServerSideEncryptingAmazonS3.class.getDeclaredField("transferManager");
    transferManagerField.setAccessible(true);
    Object transferManager = transferManagerField.get(s3);

    Assertions.assertNotNull(transferManager, "TransferManager should be created when async client is provided");
    Assertions.assertTrue(
        transferManager instanceof S3TransferManager,
        "TransferManager should be S3TransferManager instance"
    );
  }

  @Test
  public void testConstructor_TransferManagerNotCreatedWhenDisabled() throws NoSuchFieldException, IllegalAccessException
  {
    // When useTransferManager is false, transferManager should be null even with async client
    S3AsyncClient mockAsyncClient = EasyMock.createMock(S3AsyncClient.class);
    EasyMock.replay(mockAsyncClient);

    EasyMock.expect(mockTransferConfig.isUseTransferManager()).andReturn(false).anyTimes();
    EasyMock.replay(mockTransferConfig);

    ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        mockS3Client,
        mockAsyncClient,
        mockServerSideEncryption,
        mockTransferConfig,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
    );

    Field transferManagerField = ServerSideEncryptingAmazonS3.class.getDeclaredField("transferManager");
    transferManagerField.setAccessible(true);
    Object transferManager = transferManagerField.get(s3);

    Assertions.assertNull(transferManager, "TransferManager should be null when disabled");
  }

  @Test
  public void testBuilder()
  {
    S3Client builtClient = EasyMock.createMock(S3Client.class);
    EasyMock.replay(builtClient);

    ServerSideEncryptingAmazonS3.Builder builder = ServerSideEncryptingAmazonS3.builder()
        .setS3ClientSupplier(() -> builtClient)
        .setS3StorageConfig(new S3StorageConfig(new NoopServerSideEncryption(), null));

    ServerSideEncryptingAmazonS3 s3 = builder.build();

    Assertions.assertNotNull(s3);
    Assertions.assertEquals(builtClient, s3.getS3Client());
  }

  @Test
  public void testEachClientGetsItsOwnRetryStrategy() throws Exception
  {
    final AWSClientConfig clientConfig = new AWSClientConfig()
    {
      @Override
      public RetryStrategy getRetryStrategy()
      {
        return super.getRetryStrategy().toBuilder().maxAttempts(1).build();
      }
    };

    final ServerSideEncryptingAmazonS3 s3 = ServerSideEncryptingAmazonS3.builder(
        AnonymousCredentialsProvider.create(),
        new S3StorageConfig(new NoopServerSideEncryption(), new S3TransferConfig()),
        null,
        REGION_CONFIG,
        clientConfig,
        null,
        null,
        null,
        null
    ).build();

    try (StsAssumeRoleCredentialsProvider provider = assumeRoleProvider(
        ServerSideEncryptingAmazonS3.createAssumeRoleCredentialsProvider(
            TARGET_ROLE_ARN,
            null,
            REGION_CONFIG,
            AnonymousCredentialsProvider.create(),
            clientConfig
        ),
        "the STS client should assume a role"
    )) {
      final Field asyncClientField = ServerSideEncryptingAmazonS3.class.getDeclaredField("s3AsyncClient");
      asyncClientField.setAccessible(true);
      final S3AsyncClient async = (S3AsyncClient) asyncClientField.get(s3);
      final Field stsClientField = StsCredentialsProvider.class.getDeclaredField("stsClient");
      stsClientField.setAccessible(true);
      try (StsClient sts = (StsClient) stsClientField.get(provider)) {
        final List<ClientOverrideConfiguration> overrides = List.of(
            s3.getS3Client().serviceClientConfiguration().overrideConfiguration(),
            async.serviceClientConfiguration().overrideConfiguration(),
            sts.serviceClientConfiguration().overrideConfiguration()
        );
        final List<RetryStrategy> strategies = overrides.stream().map(config -> config.retryStrategy().orElseThrow()).toList();
        Assertions.assertNotSame(strategies.get(0), strategies.get(1));
        Assertions.assertNotSame(strategies.get(0), strategies.get(2));
        Assertions.assertNotSame(strategies.get(1), strategies.get(2));
        for (final ClientOverrideConfiguration config : overrides) {
          Assertions.assertEquals(1, config.retryStrategy().orElseThrow().maxAttempts());
          Assertions.assertEquals(
              1,
              config.executionInterceptors().stream().filter(S3RequestHeaderInterceptor.class::isInstance).count()
          );
        }
      }
    }
    finally {
      s3.close();
    }
  }

  @Test
  public void testSpecCredentialsAssumeTheRoleTheSpecNamesDirectly() throws Exception
  {
    final ServerSideEncryptingAmazonS3 s3 = ServerSideEncryptingAmazonS3.builder(
        AnonymousCredentialsProvider.create(),
        new S3StorageConfig(new NoopServerSideEncryption(), new S3TransferConfig()),
        null,
        REGION_CONFIG,
        new AWSClientConfig(),
        new S3InputSourceConfig(() -> "specAccessKey", () -> "specSecretKey", TARGET_ROLE_ARN, null, null),
        null,
        new S3IntermediateRoleConfig(INTERMEDIATE_ROLE_ARN),
        null
    ).build();

    final StsAssumeRoleCredentialsProvider target = assumeRoleProvider(
        s3.getS3Client().serviceClientConfiguration().credentialsProvider(),
        "the S3 client should assume a role"
    );
    final Field stsClientField = StsCredentialsProvider.class.getDeclaredField("stsClient");
    stsClientField.setAccessible(true);
    final StsClient targetStsClient = (StsClient) stsClientField.get(target);

    try {
      Assertions.assertEquals(TARGET_ROLE_ARN, roleArnRequestedBy(target));
      Assertions.assertFalse(
          targetStsClient.serviceClientConfiguration().credentialsProvider() instanceof StsAssumeRoleCredentialsProvider,
          "the spec's own credentials assume the spec's role without the intermediate role"
      );
      Assertions.assertEquals(
          "specAccessKey",
          targetStsClient.serviceClientConfiguration().credentialsProvider().resolveIdentity().join().accessKeyId()
      );
    }
    finally {
      target.close();
    }
  }

  @Test
  public void testIntermediateRoleIsAssumedBeforeTheRoleTheSpecNames() throws Exception
  {
    final ServerSideEncryptingAmazonS3 s3 = ServerSideEncryptingAmazonS3.builder(
        AnonymousCredentialsProvider.create(),
        new S3StorageConfig(new NoopServerSideEncryption(), new S3TransferConfig()),
        null,
        REGION_CONFIG,
        new AWSClientConfig(),
        new S3InputSourceConfig(null, null, TARGET_ROLE_ARN, null, null),
        null,
        new S3IntermediateRoleConfig(INTERMEDIATE_ROLE_ARN),
        INTERMEDIATE_REGION_CONFIG
    ).build();

    final StsAssumeRoleCredentialsProvider target = assumeRoleProvider(
        s3.getS3Client().serviceClientConfiguration().credentialsProvider(),
        "the S3 client should assume a role"
    );
    // The STS client the target provider calls out with carries the credentials of the previous link in the chain.
    final Field stsClientField = StsCredentialsProvider.class.getDeclaredField("stsClient");
    stsClientField.setAccessible(true);
    final StsClient targetStsClient = (StsClient) stsClientField.get(target);

    final StsAssumeRoleCredentialsProvider intermediate = assumeRoleProvider(
        targetStsClient.serviceClientConfiguration().credentialsProvider(),
        "the STS client should itself assume the intermediate role"
    );

    try {
      Assertions.assertEquals(
          TARGET_ROLE_ARN,
          roleArnRequestedBy(target),
          "the S3 client assumes the role the spec named"
      );
      Assertions.assertEquals(
          INTERMEDIATE_ROLE_ARN,
          roleArnRequestedBy(intermediate),
          "and it does so with credentials from assuming the intermediate role first"
      );
      Assertions.assertEquals(Region.US_EAST_1, targetStsClient.serviceClientConfiguration().region());
      Assertions.assertEquals(
          Region.EU_SOUTH_1,
          ((StsClient) stsClientField.get(intermediate)).serviceClientConfiguration().region()
      );
    }
    finally {
      target.close();
      intermediate.close();
    }
  }

  private static StsAssumeRoleCredentialsProvider assumeRoleProvider(Object provider, String message)
  {
    return Assertions.assertInstanceOf(StsAssumeRoleCredentialsProvider.class, provider, message);
  }

  private static String roleArnRequestedBy(StsAssumeRoleCredentialsProvider provider) throws Exception
  {
    final Capture<AssumeRoleRequest> requested = EasyMock.newCapture();
    final StsClient stsClient = EasyMock.createMock(StsClient.class);
    final AssumeRoleResponse response = AssumeRoleResponse.builder()
        .credentials(
            Credentials.builder()
                       .accessKeyId("accessKey")
                       .secretAccessKey("secretKey")
                       .sessionToken("sessionToken")
                       .expiration(Instant.now().plus(Duration.ofHours(1)))
                       .build()
        )
        .build();
    EasyMock.expect(stsClient.assumeRole(EasyMock.capture(requested))).andReturn(response);
    EasyMock.replay(stsClient);

    final Method getUpdatedCredentials =
        StsAssumeRoleCredentialsProvider.class.getDeclaredMethod("getUpdatedCredentials", StsClient.class);
    getUpdatedCredentials.setAccessible(true);
    getUpdatedCredentials.invoke(provider, stsClient);

    EasyMock.verify(stsClient);
    return requested.getValue().roleArn();
  }

  @Test
  public void testBuilderWithAsyncClient() throws NoSuchFieldException, IllegalAccessException
  {
    S3Client builtClient = EasyMock.createMock(S3Client.class);
    EasyMock.replay(builtClient);

    S3AsyncClient builtAsyncClient = EasyMock.createMock(S3AsyncClient.class);
    EasyMock.replay(builtAsyncClient);

    S3TransferConfig transferConfig = new S3TransferConfig();
    transferConfig.setUseTransferManager(true);

    ServerSideEncryptingAmazonS3.Builder builder = ServerSideEncryptingAmazonS3.builder()
        .setS3ClientSupplier(() -> builtClient)
        .setS3AsyncClientSupplier(() -> builtAsyncClient)
        .setS3StorageConfig(new S3StorageConfig(new NoopServerSideEncryption(), transferConfig));

    ServerSideEncryptingAmazonS3 s3 = builder.build();

    Assertions.assertNotNull(s3);
    Assertions.assertEquals(builtClient, s3.getS3Client());

    // Verify transfer manager was created
    Field transferManagerField = ServerSideEncryptingAmazonS3.class.getDeclaredField("transferManager");
    transferManagerField.setAccessible(true);
    Object transferManager = transferManagerField.get(s3);

    Assertions.assertNotNull(transferManager, "TransferManager should be created with async client");
  }

  @Test
  public void testUpload_UsesTransferManagerWhenAvailable() throws IOException, NoSuchFieldException, IllegalAccessException
  {
    File testFile = File.createTempFile("test-async-upload", ".txt", temporaryFolder);

    // Set up transfer config to return true for useTransferManager
    EasyMock.expect(mockTransferConfig.isUseTransferManager()).andReturn(true).anyTimes();
    EasyMock.replay(mockTransferConfig);

    // Set up server side encryption mock
    EasyMock.expect(mockServerSideEncryption.decorate(EasyMock.anyObject(PutObjectRequest.Builder.class)))
        .andAnswer(() -> (PutObjectRequest.Builder) EasyMock.getCurrentArguments()[0]);
    EasyMock.replay(mockServerSideEncryption);

    // Create a mock S3AsyncClient
    S3AsyncClient mockAsyncClient = EasyMock.createMock(S3AsyncClient.class);
    EasyMock.replay(mockAsyncClient);

    // Create a mock TransferManager
    S3TransferManager mockTransferManager = EasyMock.createMock(S3TransferManager.class);

    // Create a mock FileUpload that returns a completed future
    FileUpload mockFileUpload = EasyMock.createMock(FileUpload.class);
    CompletedFileUpload completedUpload = CompletedFileUpload.builder()
        .response(PutObjectResponse.builder().build())
        .build();
    CompletableFuture<CompletedFileUpload> completedFuture = CompletableFuture.completedFuture(completedUpload);

    // Set up expectations for transfer manager
    Capture<UploadFileRequest> uploadRequestCapture = EasyMock.newCapture();
    EasyMock.expect(mockTransferManager.uploadFile(EasyMock.capture(uploadRequestCapture)))
        .andReturn(mockFileUpload);
    EasyMock.expect(mockFileUpload.completionFuture()).andReturn(completedFuture);
    EasyMock.replay(mockTransferManager, mockFileUpload);

    // Don't set up any expectations on mockS3Client - it should NOT be called for putObject
    // (the sync path should not be used)

    // Create the ServerSideEncryptingAmazonS3 instance
    ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        mockS3Client,
        mockAsyncClient,
        mockServerSideEncryption,
        mockTransferConfig,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
    );

    // Inject the mock transfer manager
    Field transferManagerField = ServerSideEncryptingAmazonS3.class.getDeclaredField("transferManager");
    transferManagerField.setAccessible(true);
    transferManagerField.set(s3, mockTransferManager);

    // Call upload
    try (RequestHeaders.Scope ignored = RequestHeaders.open(
        new RequestHeaderContextConfig(Map.of("X-Druid-Trace-Id", "traceId")),
        Map.of("traceId", "transfer-trace")
    )) {
      s3.upload("test-bucket", "test-key", testFile, null);
    }

    // Verify the transfer manager was used
    EasyMock.verify(mockTransferManager, mockFileUpload);

    // Verify the upload request has correct bucket and key
    UploadFileRequest capturedRequest = uploadRequestCapture.getValue();
    Assertions.assertEquals("test-bucket", capturedRequest.putObjectRequest().bucket());
    Assertions.assertEquals("test-key", capturedRequest.putObjectRequest().key());
    Assertions.assertEquals(testFile.toPath(), capturedRequest.source());
    Assertions.assertEquals(
        Map.of("X-Druid-Trace-Id", "transfer-trace"),
        capturedRequest.putObjectRequest().overrideConfiguration().orElseThrow()
                       .executionAttributes().getAttribute(S3RequestHeaderInterceptor.HEADERS)
    );
    Assertions.assertTrue(RequestHeaders.current().isEmpty());
  }

  @Test
  public void testUpload_UsesTransferManagerWithAclGrant() throws IOException, NoSuchFieldException, IllegalAccessException
  {
    File testFile = File.createTempFile("test-async-upload-acl", ".txt", temporaryFolder);

    // Set up transfer config
    EasyMock.expect(mockTransferConfig.isUseTransferManager()).andReturn(true).anyTimes();
    EasyMock.replay(mockTransferConfig);

    // Set up server side encryption mock
    EasyMock.expect(mockServerSideEncryption.decorate(EasyMock.anyObject(PutObjectRequest.Builder.class)))
        .andAnswer(() -> (PutObjectRequest.Builder) EasyMock.getCurrentArguments()[0]);
    EasyMock.replay(mockServerSideEncryption);

    S3AsyncClient mockAsyncClient = EasyMock.createMock(S3AsyncClient.class);
    EasyMock.replay(mockAsyncClient);

    S3TransferManager mockTransferManager = EasyMock.createMock(S3TransferManager.class);
    FileUpload mockFileUpload = EasyMock.createMock(FileUpload.class);
    CompletedFileUpload completedUpload = CompletedFileUpload.builder()
        .response(PutObjectResponse.builder().build())
        .build();
    CompletableFuture<CompletedFileUpload> completedFuture = CompletableFuture.completedFuture(completedUpload);

    Capture<UploadFileRequest> uploadRequestCapture = EasyMock.newCapture();
    EasyMock.expect(mockTransferManager.uploadFile(EasyMock.capture(uploadRequestCapture)))
        .andReturn(mockFileUpload);
    EasyMock.expect(mockFileUpload.completionFuture()).andReturn(completedFuture);
    EasyMock.replay(mockTransferManager, mockFileUpload);

    ServerSideEncryptingAmazonS3 s3 = new ServerSideEncryptingAmazonS3(
        mockS3Client,
        mockAsyncClient,
        mockServerSideEncryption,
        mockTransferConfig,
        ServerSideEncryptingAmazonS3.S3ClientOrigin.DEFAULT
    );

    // Inject mock transfer manager
    Field transferManagerField = ServerSideEncryptingAmazonS3.class.getDeclaredField("transferManager");
    transferManagerField.setAccessible(true);
    transferManagerField.set(s3, mockTransferManager);

    // Create a grant
    Grant grant = Grant.builder()
        .grantee(Grantee.builder().id("test-canonical-id").build())
        .build();

    // Call upload with ACL grant
    s3.upload("test-bucket", "test-key", testFile, grant);

    // Verify transfer manager was used
    EasyMock.verify(mockTransferManager, mockFileUpload);

    // Verify the ACL grant was applied
    UploadFileRequest capturedRequest = uploadRequestCapture.getValue();
    Assertions.assertEquals("id=\"test-canonical-id\"", capturedRequest.putObjectRequest().grantFullControl());
  }
}
