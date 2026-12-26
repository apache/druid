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

import com.google.common.base.Strings;
import org.apache.druid.common.aws.AWSClientConfig;
import org.apache.druid.common.aws.AWSEndpointConfig;
import org.apache.druid.common.aws.AWSProxyConfig;
import org.apache.druid.data.input.s3.S3InputSourceConfig;
import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.ISE;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.query.context.RequestHeaders;
import org.apache.druid.storage.s3.S3StorageDruidModule.AsyncHttpClientType;
import org.apache.druid.storage.s3.output.S3ExportStorageProvider;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.AwsCredentialsProvider;
import software.amazon.awssdk.auth.credentials.AwsSessionCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.ResponseInputStream;
import software.amazon.awssdk.core.client.builder.SdkClientBuilder;
import software.amazon.awssdk.core.client.config.ClientOverrideConfiguration;
import software.amazon.awssdk.core.exception.SdkClientException;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.http.apache.ApacheHttpClient;
import software.amazon.awssdk.http.apache.ProxyConfiguration;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3AsyncClient;
import software.amazon.awssdk.services.s3.S3AsyncClientBuilder;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.S3ClientBuilder;
import software.amazon.awssdk.services.s3.S3Configuration;
import software.amazon.awssdk.services.s3.model.AbortMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CompleteMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.CopyObjectRequest;
import software.amazon.awssdk.services.s3.model.CopyObjectResponse;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadRequest;
import software.amazon.awssdk.services.s3.model.CreateMultipartUploadResponse;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsRequest;
import software.amazon.awssdk.services.s3.model.DeleteObjectsResponse;
import software.amazon.awssdk.services.s3.model.GetBucketAclResponse;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectResponse;
import software.amazon.awssdk.services.s3.model.Grant;
import software.amazon.awssdk.services.s3.model.Grantee;
import software.amazon.awssdk.services.s3.model.HeadObjectRequest;
import software.amazon.awssdk.services.s3.model.HeadObjectResponse;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Request;
import software.amazon.awssdk.services.s3.model.ListObjectsV2Response;
import software.amazon.awssdk.services.s3.model.Permission;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectResponse;
import software.amazon.awssdk.services.s3.model.S3Exception;
import software.amazon.awssdk.services.s3.model.Type;
import software.amazon.awssdk.services.s3.model.UploadPartRequest;
import software.amazon.awssdk.services.s3.model.UploadPartResponse;
import software.amazon.awssdk.services.s3.multipart.MultipartConfiguration;
import software.amazon.awssdk.services.sts.StsClient;
import software.amazon.awssdk.services.sts.StsClientBuilder;
import software.amazon.awssdk.services.sts.auth.StsAssumeRoleCredentialsProvider;
import software.amazon.awssdk.services.sts.model.AssumeRoleRequest;
import software.amazon.awssdk.transfer.s3.S3TransferManager;
import software.amazon.awssdk.transfer.s3.model.FileUpload;
import software.amazon.awssdk.transfer.s3.model.UploadFileRequest;

import javax.annotation.Nonnull;
import javax.annotation.Nullable;
import java.io.File;
import java.io.InputStream;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Supplier;

/**
 * {@link S3Client} wrapper with {@link ServerSideEncryption}. Every putObject,
 * copyObject, getObject, and headObject, createMultipartUpload, uploadPart methods
 * should be wrapped using ServerSideEncryption.
 * <p>
 * AWS SDK v2 uses immutable request objects with builders, so the decorator
 * pattern works with builders rather than modifying requests in place.
 */
public class ServerSideEncryptingAmazonS3
{
  private static final Logger log = new Logger(ServerSideEncryptingAmazonS3.class);

  /**
   * Where the S3 client was created. {@link #toString()} gives the value of the {@code origin} metric dimension.
   */
  public enum S3ClientOrigin
  {
    DEFAULT("default"),
    INPUT_SOURCE("inputSource"),
    EXPORT("export");

    private final String value;

    S3ClientOrigin(String value)
    {
      this.value = value;
    }

    @Override
    public String toString()
    {
      return value;
    }
  }

  /**
   * The counts of the created and the closed S3 clients since the start of the process. The key is the origin and the
   * client type. {@link S3ClientMonitor} emits these counts.
   */
  static final ConcurrentHashMap<List<String>, AtomicLong> CREATED_CLIENTS = new ConcurrentHashMap<>();
  static final ConcurrentHashMap<List<String>, AtomicLong> CLOSED_CLIENTS = new ConcurrentHashMap<>();

  public static Builder builder()
  {
    return new Builder();
  }

  private final S3Client s3Client;
  private final ServerSideEncryption serverSideEncryption;
  @Nullable
  private final S3TransferManager transferManager;
  @Nullable
  private final S3AsyncClient s3AsyncClient;
  private final S3ClientOrigin origin;
  private final AtomicBoolean closed = new AtomicBoolean();

  public ServerSideEncryptingAmazonS3(
      S3Client s3Client,
      @Nullable S3AsyncClient s3AsyncClient,
      ServerSideEncryption serverSideEncryption,
      S3TransferConfig transferConfig,
      S3ClientOrigin origin
  )
  {
    this.s3Client = s3Client;
    this.s3AsyncClient = s3AsyncClient;
    this.serverSideEncryption = serverSideEncryption;
    this.origin = origin;
    countClients(CREATED_CLIENTS);

    if (transferConfig != null && transferConfig.isUseTransferManager() && s3AsyncClient != null) {
      log.info("Initializing S3TransferManager with async client for multipart uploads");
      this.transferManager = S3TransferManager.builder()
          .s3Client(s3AsyncClient)
          .build();
    } else {
      if (transferConfig != null && transferConfig.isUseTransferManager() && s3AsyncClient == null) {
        log.warn("TransferManager requested but no async client provided, falling back to sync uploads");
      }
      this.transferManager = null;
    }
  }

  /**
   * Closes the transfer manager and the S3 clients. A second call does nothing.
   */
  public void close()
  {
    if (!closed.compareAndSet(false, true)) {
      return;
    }
    if (transferManager != null) {
      transferManager.close();
    }
    if (s3AsyncClient != null) {
      s3AsyncClient.close();
    }
    s3Client.close();
    countClients(CLOSED_CLIENTS);
  }

  private void countClients(ConcurrentHashMap<List<String>, AtomicLong> counts)
  {
    counts.computeIfAbsent(List.of(origin.toString(), "sync"), k -> new AtomicLong()).incrementAndGet();
    if (s3AsyncClient != null) {
      counts.computeIfAbsent(List.of(origin.toString(), "async"), k -> new AtomicLong()).incrementAndGet();
    }
  }

  public S3Client getS3Client()
  {
    return s3Client;
  }

  public boolean doesObjectExist(String bucket, String objectName)
  {
    try {
      // Ignore return value, just want to see if we can get the metadata at all.
      getObjectMetadata(bucket, objectName);
      return true;
    }
    catch (S3Exception e) {
      if (e.statusCode() == 404) {
        // Object not found.
        return false;
      } else {
        // Some other error: re-throw.
        throw e;
      }
    }
  }

  public ListObjectsV2Response listObjectsV2(ListObjectsV2Request request)
  {
    return s3Client.listObjectsV2(request);
  }

  public GetBucketAclResponse getBucketAcl(String bucket)
  {
    return s3Client.getBucketAcl(builder -> builder.bucket(bucket));
  }

  public Grant getBucketOwnerGrant(String bucket)
  {
    final String ownerId = getBucketAcl(bucket).owner().id();
    return Grant.builder()
                .grantee(Grantee.builder().type(Type.CANONICAL_USER).id(ownerId).build())
                .permission(Permission.FULL_CONTROL)
                .build();
  }

  public HeadObjectResponse getObjectMetadata(String bucket, String key)
  {
    HeadObjectRequest.Builder requestBuilder = HeadObjectRequest.builder()
        .bucket(bucket)
        .key(key);
    HeadObjectRequest request = serverSideEncryption.decorate(requestBuilder).build();
    return s3Client.headObject(request);
  }

  public ResponseInputStream<GetObjectResponse> getObject(String bucket, String key)
  {
    GetObjectRequest.Builder requestBuilder = GetObjectRequest.builder()
        .bucket(bucket)
        .key(key);
    return getObject(requestBuilder);
  }

  public ResponseInputStream<GetObjectResponse> getObject(GetObjectRequest.Builder requestBuilder)
  {
    GetObjectRequest request = serverSideEncryption.decorate(requestBuilder).build();
    return s3Client.getObject(request);
  }

  public PutObjectResponse putObject(String bucket, String key, File file)
  {
    PutObjectRequest.Builder requestBuilder = PutObjectRequest.builder()
        .bucket(bucket)
        .key(key);
    return putObject(requestBuilder, RequestBody.fromFile(file));
  }

  public PutObjectResponse putObject(PutObjectRequest.Builder requestBuilder, RequestBody requestBody)
  {
    PutObjectRequest request = serverSideEncryption.decorate(requestBuilder).build();
    return s3Client.putObject(request, requestBody);
  }

  public PutObjectResponse putObject(String bucket, String key, InputStream inputStream, long contentLength)
  {
    PutObjectRequest.Builder requestBuilder = PutObjectRequest.builder()
        .bucket(bucket)
        .key(key)
        .contentLength(contentLength);
    return putObject(requestBuilder, RequestBody.fromInputStream(inputStream, contentLength));
  }

  public CopyObjectResponse copyObject(CopyObjectRequest.Builder requestBuilder)
  {
    CopyObjectRequest request = serverSideEncryption.decorate(requestBuilder).build();
    return s3Client.copyObject(request);
  }

  public void deleteObject(String bucket, String key)
  {
    DeleteObjectRequest request = DeleteObjectRequest.builder()
        .bucket(bucket)
        .key(key)
        .build();
    s3Client.deleteObject(request);
  }

  public DeleteObjectsResponse deleteObjects(DeleteObjectsRequest request)
  {
    return s3Client.deleteObjects(request);
  }

  public CreateMultipartUploadResponse createMultipartUpload(CreateMultipartUploadRequest.Builder requestBuilder)
      throws SdkClientException
  {
    CreateMultipartUploadRequest request = serverSideEncryption.decorate(requestBuilder).build();
    return s3Client.createMultipartUpload(request);
  }

  public UploadPartResponse uploadPart(UploadPartRequest.Builder requestBuilder, RequestBody requestBody)
      throws SdkClientException
  {
    UploadPartRequest request = serverSideEncryption.decorate(requestBuilder).build();
    return s3Client.uploadPart(request, requestBody);
  }

  public void abortMultipartUpload(AbortMultipartUploadRequest request)
      throws SdkClientException
  {
    s3Client.abortMultipartUpload(request);
  }

  public CompleteMultipartUploadResponse completeMultipartUpload(CompleteMultipartUploadRequest request)
      throws SdkClientException
  {
    return s3Client.completeMultipartUpload(request);
  }

  /**
   * Upload a file to S3, optionally using the transfer manager for large files.
   *
   * @param bucket    the S3 bucket
   * @param key       the S3 key
   * @param file      the file to upload
   * @param aclGrant  optional ACL grant to apply (may be null)
   */
  public void upload(String bucket, String key, File file, @Nullable Grant aclGrant)
  {
    if (transferManager == null) {
      PutObjectRequest.Builder requestBuilder = PutObjectRequest.builder()
          .bucket(bucket)
          .key(key);
      if (aclGrant != null) {
        final String headerValue = S3Utils.grantFullControlHeaderValue(aclGrant);
        if (headerValue != null) {
          requestBuilder.grantFullControl(headerValue);
        }
      }
      putObject(requestBuilder, RequestBody.fromFile(file));
    } else {
      PutObjectRequest.Builder requestBuilder = PutObjectRequest.builder()
          .bucket(bucket)
          .key(key);
      if (aclGrant != null) {
        final String headerValue = S3Utils.grantFullControlHeaderValue(aclGrant);
        if (headerValue != null) {
          requestBuilder.grantFullControl(headerValue);
        }
      }
      final Map<String, String> headers = RequestHeaders.current();
      if (!headers.isEmpty()) {
        requestBuilder.overrideConfiguration(
            overrides -> overrides.putExecutionAttribute(S3RequestHeaderInterceptor.HEADERS, headers)
        );
      }
      PutObjectRequest decoratedRequest = serverSideEncryption.decorate(requestBuilder).build();

      UploadFileRequest uploadFileRequest = UploadFileRequest.builder()
          .putObjectRequest(decoratedRequest)
          .source(file)
          .build();

      FileUpload fileUpload = transferManager.uploadFile(uploadFileRequest);
      fileUpload.completionFuture().join();
    }
  }

  public static ServerSideEncryptingAmazonS3.Builder builder(
      AwsCredentialsProvider awsCredentialsProvider,
      S3StorageConfig s3StorageConfig,
      @Nullable AWSProxyConfig awsProxyConfig,
      @Nullable AWSEndpointConfig awsEndpointConfig,
      @Nullable AWSClientConfig awsClientConfig,
      @Nullable S3InputSourceConfig s3InputSourceConfig,
      @Nullable S3ExportStorageProvider s3ExportStorageProvider,
      @Nullable S3IntermediateRoleConfig intermediateRoleConfig,
      @Nullable AWSEndpointConfig intermediateRoleEndpointConfig
  )
  {
    if (s3InputSourceConfig != null && s3ExportStorageProvider != null) {
      throw DruidException.defensive("Cannot set both s3InputSourceConfig and s3ExportStorageProvider!");
    }
    final String assumeRoleArn;
    final String assumeRoleExternalId;
    final S3ClientOrigin origin;
    if (s3InputSourceConfig != null) {
      assumeRoleArn = s3InputSourceConfig.getAssumeRoleArn();
      assumeRoleExternalId = s3InputSourceConfig.getAssumeRoleExternalId();
      origin = S3ClientOrigin.INPUT_SOURCE;
    } else if (s3ExportStorageProvider != null) {
      assumeRoleArn = s3ExportStorageProvider.getAssumeRoleArn();
      assumeRoleExternalId = s3ExportStorageProvider.getAssumeRoleExternalId();
      origin = S3ClientOrigin.EXPORT;
    } else {
      assumeRoleArn = null;
      assumeRoleExternalId = null;
      origin = S3ClientOrigin.DEFAULT;
    }

    // Build a custom S3Client with the provided configuration
    S3ClientBuilder clientBuilder = S3Client.builder();
    S3AsyncClientBuilder asyncClientBuilder = S3AsyncClient.builder();

    // Configure endpoint and region
    if (awsEndpointConfig != null) {
      if (!Strings.isNullOrEmpty(awsEndpointConfig.getUrl())) {
        String endpointUrl = awsEndpointConfig.getUrl();
        // Ensure endpoint URL has a scheme
        if (!endpointUrl.startsWith("http://") && !endpointUrl.startsWith("https://")) {
          boolean useHttps = S3Utils.useHttps(awsClientConfig, awsEndpointConfig);
          endpointUrl = S3Utils.ensureEndpointHasScheme(endpointUrl, useHttps);
        }
        URI endpointOverride = URI.create(endpointUrl);
        clientBuilder.endpointOverride(endpointOverride);
        asyncClientBuilder.endpointOverride(endpointOverride);
      }
      if (!Strings.isNullOrEmpty(awsEndpointConfig.getSigningRegion())) {
        Region region = Region.of(awsEndpointConfig.getSigningRegion());
        clientBuilder.region(region);
        asyncClientBuilder.region(region);
      }
    }

    ApacheHttpClient.Builder httpClientBuilder = ApacheHttpClient.builder();

    // Configure S3-specific settings
    if (awsClientConfig != null) {
      httpClientBuilder.connectionTimeout(Duration.ofMillis(awsClientConfig.getConnectionTimeoutMillis()))
                       .socketTimeout(Duration.ofMillis(awsClientConfig.getSocketTimeoutMillis()))
                       .maxConnections(awsClientConfig.getMaxConnections());
      S3Configuration s3Config = S3Configuration.builder()
                                                .chunkedEncodingEnabled(!awsClientConfig.isDisableChunkedEncoding())
                                                .build();
      clientBuilder.serviceConfiguration(s3Config)
                   .forcePathStyle(awsClientConfig.isEnablePathStyleAccess())
                   .crossRegionAccessEnabled(awsClientConfig.isCrossRegionAccessEnabled())
                   .overrideConfiguration(retryOverride(awsClientConfig));
      final S3TransferConfig transferConfig = s3StorageConfig.getS3TransferConfig();
      asyncClientBuilder.overrideConfiguration(retryOverride(awsClientConfig))
                        .forcePathStyle(awsClientConfig.isEnablePathStyleAccess())
                        .crossRegionAccessEnabled(awsClientConfig.isCrossRegionAccessEnabled())
                        .httpClientBuilder(AsyncHttpClientType.fromString(transferConfig.getAsyncHttpClientType()).buildBuilder(awsClientConfig))
                        .multipartEnabled(true)
                        .multipartConfiguration(
                            MultipartConfiguration.builder().minimumPartSizeInBytes(transferConfig.getMinimumUploadPartSize())
                                .thresholdInBytes(transferConfig.getMultipartUploadThreshold())
                                .build());
      S3Utils.configureLegacyMd5(awsClientConfig, clientBuilder, asyncClientBuilder);
    }
    S3Utils.configureAccessPointArnRegion(clientBuilder, asyncClientBuilder);

    // Configure HTTP client with proxy if needed
    if (awsProxyConfig != null) {
      ProxyConfiguration proxyConfig = S3Utils.buildProxyConfiguration(awsProxyConfig);
      if (proxyConfig != null) {
        httpClientBuilder.proxyConfiguration(proxyConfig);
      }
    }
    clientBuilder.httpClientBuilder(httpClientBuilder);

    // Configure credentials
    AwsCredentialsProvider credentialsProvider;
    if (s3InputSourceConfig != null && s3InputSourceConfig.isCredentialsConfigured()) {
      credentialsProvider = createStaticCredentialsProvider(s3InputSourceConfig);
    } else {
      credentialsProvider = awsCredentialsProvider;
    }

    // Apply assume role if configured
    if (!Strings.isNullOrEmpty(assumeRoleArn)) {
      if (s3InputSourceConfig == null || !s3InputSourceConfig.isCredentialsConfigured()) {
        credentialsProvider = maybeAssumeIntermediateRole(
            credentialsProvider,
            intermediateRoleConfig,
            intermediateRoleEndpointConfig,
            awsClientConfig
        );
      }

      credentialsProvider = createAssumeRoleCredentialsProvider(
          assumeRoleArn,
          assumeRoleExternalId,
          awsEndpointConfig,
          credentialsProvider,
          awsClientConfig
      );
    }

    clientBuilder.credentialsProvider(credentialsProvider);
    asyncClientBuilder.credentialsProvider(credentialsProvider);
    addRequestHeaderInterceptor(clientBuilder);
    addRequestHeaderInterceptor(asyncClientBuilder);

    // Build and wrap in ServerSideEncryptingAmazonS3
    return ServerSideEncryptingAmazonS3.builder()
                                       .setS3ClientSupplier(clientBuilder::build)
                                       .setS3AsyncClientSupplier(asyncClientBuilder::build)
                                       .setS3StorageConfig(s3StorageConfig)
                                       .setIntermediateRoleConfig(intermediateRoleConfig)
                                       .setIntermediateRoleEndpointConfig(intermediateRoleEndpointConfig)
                                       .setOrigin(origin);
  }

  private static void addRequestHeaderInterceptor(final SdkClientBuilder<?, ?> builder)
  {
    if (RequestHeaders.isEnabled()) {
      // The consumer overload replaces existing overrides, including the retry strategy.
      builder.overrideConfiguration(
          builder.overrideConfiguration().toBuilder().addExecutionInterceptor(new S3RequestHeaderInterceptor()).build()
      );
    }
  }

  /**
   * Builds the retry override for a single client. Every client needs its own {@code RetryStrategy} instance: the
   * standard strategy holds its circuit-breaker token bucket on the instance, and the adaptive strategy additionally
   * holds its client-side rate limiter there. Sharing one instance would let throttled TransferManager uploads drain
   * the quota of, or throttle, synchronous reads and listings.
   */
  private static ClientOverrideConfiguration retryOverride(AWSClientConfig awsClientConfig)
  {
    return ClientOverrideConfiguration.builder().retryStrategy(awsClientConfig.getRetryStrategy()).build();
  }

  @Nonnull
  private static StaticCredentialsProvider createStaticCredentialsProvider(S3InputSourceConfig s3InputSourceConfig)
  {
    if (s3InputSourceConfig.getSessionToken() != null) {
      AwsSessionCredentials sessionCredentials = AwsSessionCredentials.create(
          s3InputSourceConfig.getAccessKeyId().getPassword(),
          s3InputSourceConfig.getSecretAccessKey().getPassword(),
          s3InputSourceConfig.getSessionToken().getPassword()
      );
      return StaticCredentialsProvider.create(sessionCredentials);
    } else {
      return StaticCredentialsProvider.create(
          AwsBasicCredentials.create(
              s3InputSourceConfig.getAccessKeyId().getPassword(),
              s3InputSourceConfig.getSecretAccessKey().getPassword()
          )
      );
    }
  }

  /**
   * Assumes an intermediate role if one is configured.
   */
  private static AwsCredentialsProvider maybeAssumeIntermediateRole(
      AwsCredentialsProvider baseCredentialsProvider,
      @Nullable S3IntermediateRoleConfig intermediateRoleConfig,
      @Nullable AWSEndpointConfig intermediateRoleEndpointConfig,
      @Nullable AWSClientConfig awsClientConfig
  )
  {
    final String intermediateAssumeRoleArn =
        intermediateRoleConfig == null ? null : intermediateRoleConfig.getIntermediateAssumeRoleArn();
    if (Strings.isNullOrEmpty(intermediateAssumeRoleArn)) {
      return baseCredentialsProvider;
    }

    return createAssumeRoleCredentialsProvider(
        intermediateAssumeRoleArn,
        null,
        intermediateRoleEndpointConfig,
        baseCredentialsProvider,
        awsClientConfig
    );
  }

  public static AwsCredentialsProvider createAssumeRoleCredentialsProvider(
      String assumeRoleArn,
      @Nullable String assumeRoleExternalId,
      @Nullable AWSEndpointConfig awsEndpointConfig,
      AwsCredentialsProvider baseCredentialsProvider,
      @Nullable AWSClientConfig awsClientConfig
  )
  {
    String roleSessionName = StringUtils.format("druid-s3-%s", UUID.randomUUID().toString());

    StsClientBuilder stsBuilder = StsClient.builder().credentialsProvider(baseCredentialsProvider);
    // If we have endpoint config, use its region for STS too
    if (awsEndpointConfig != null && awsEndpointConfig.getSigningRegion() != null) {
      stsBuilder.region(Region.of(awsEndpointConfig.getSigningRegion()));
    }
    if (awsClientConfig != null) {
      stsBuilder.overrideConfiguration(retryOverride(awsClientConfig));
    }

    addRequestHeaderInterceptor(stsBuilder);

    AssumeRoleRequest.Builder assumeRoleRequestBuilder =
        AssumeRoleRequest.builder().roleArn(assumeRoleArn).roleSessionName(roleSessionName).durationSeconds(3600);
    if (assumeRoleExternalId != null) {
      assumeRoleRequestBuilder.externalId(assumeRoleExternalId);
    }

    return StsAssumeRoleCredentialsProvider.builder()
                                           .stsClient(stsBuilder.build())
                                           .refreshRequest(assumeRoleRequestBuilder.build())
                                           .asyncCredentialUpdateEnabled(true)
                                           .staleTime(Duration.ofMinutes(3))
                                           .build();
  }

  public static class Builder
  {
    private Supplier<S3Client> s3ClientSupplier;
    @Nullable
    private Supplier<S3AsyncClient> s3AsyncClientSupplier;
    private S3StorageConfig s3StorageConfig = new S3StorageConfig(new NoopServerSideEncryption(), null);
    @Nullable
    private S3IntermediateRoleConfig intermediateRoleConfig;
    @Nullable
    private AWSEndpointConfig intermediateRoleEndpointConfig;
    private S3ClientOrigin origin = S3ClientOrigin.DEFAULT;

    public Builder setS3ClientSupplier(Supplier<S3Client> s3ClientSupplier)
    {
      this.s3ClientSupplier = s3ClientSupplier;
      return this;
    }

    public Builder setS3AsyncClientSupplier(@Nullable Supplier<S3AsyncClient> s3AsyncClientSupplier)
    {
      this.s3AsyncClientSupplier = s3AsyncClientSupplier;
      return this;
    }

    public Builder setS3StorageConfig(S3StorageConfig s3StorageConfig)
    {
      this.s3StorageConfig = s3StorageConfig;
      return this;
    }

    public S3StorageConfig getS3StorageConfig()
    {
      return this.s3StorageConfig;
    }

    public Builder setIntermediateRoleConfig(@Nullable S3IntermediateRoleConfig intermediateRoleConfig)
    {
      this.intermediateRoleConfig = intermediateRoleConfig;
      return this;
    }

    @Nullable
    public S3IntermediateRoleConfig getIntermediateRoleConfig()
    {
      return this.intermediateRoleConfig;
    }

    public Builder setIntermediateRoleEndpointConfig(@Nullable AWSEndpointConfig intermediateRoleEndpointConfig)
    {
      this.intermediateRoleEndpointConfig = intermediateRoleEndpointConfig;
      return this;
    }

    @Nullable
    public AWSEndpointConfig getIntermediateRoleEndpointConfig()
    {
      return this.intermediateRoleEndpointConfig;
    }

    public Builder setOrigin(S3ClientOrigin origin)
    {
      this.origin = origin;
      return this;
    }

    /**
     * Builds a new {@link ServerSideEncryptingAmazonS3} instance.
     *
     * <p><b>Resource leak warning:</b> Each instance created by this method holds internal resources such as thread
     * pools and connection pools. {@link ServerSideEncryptingAmazonS3} is not {@link java.io.Closeable}, so there is
     * currently no way for callers to release these resources when the instance is no longer needed. Avoid calling
     * this method repeatedly (e.g., once per file or per task) when a single shared instance would suffice. Consider
     * memoizing the result, as {@link org.apache.druid.data.input.s3.S3InputSource} does, to ensure the client is
     * created at most once per configuration.
     *
     * <p>The long-term fix is to make {@link ServerSideEncryptingAmazonS3} implement {@link java.io.Closeable} and
     * arrange for {@code close()} to be called appropriately, but that is a larger change deferred for the future.
     */
    public ServerSideEncryptingAmazonS3 build()
    {
      if (s3ClientSupplier == null) {
        throw new ISE("S3Client supplier cannot be null!");
      }
      if (s3StorageConfig == null) {
        throw new ISE("S3StorageConfig cannot be null!");
      }

      S3Client s3Client;
      try {
        s3Client = S3Utils.retryS3Operation(s3ClientSupplier::get);
      }
      catch (Exception e) {
        throw new RuntimeException(e);
      }

      S3AsyncClient s3AsyncClient = null;
      if (s3AsyncClientSupplier != null) {
        try {
          s3AsyncClient = S3Utils.retryS3Operation(s3AsyncClientSupplier::get);
        }
        catch (Exception e) {
          log.warn(e, "Failed to create S3AsyncClient, falling back to sync uploads");
        }
      }

      return new ServerSideEncryptingAmazonS3(
          s3Client,
          s3AsyncClient,
          s3StorageConfig.getServerSideEncryption(),
          s3StorageConfig.getS3TransferConfig(),
          origin
      );
    }
  }
}
