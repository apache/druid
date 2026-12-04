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

package org.apache.druid.java.util.http.client;

import com.github.luben.zstd.util.Native;
import com.google.common.base.Supplier;
import com.google.common.base.Suppliers;
import com.google.common.base.Throwables;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import io.netty.bootstrap.Bootstrap;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.ChannelOption;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.internal.logging.InternalLoggerFactory;
import io.netty.util.internal.logging.Slf4JLoggerFactory;
import org.apache.druid.java.util.common.lifecycle.Lifecycle;
import org.apache.druid.java.util.common.logger.Logger;
import org.apache.druid.java.util.http.client.netty.HttpClientChannelInitializer;
import org.apache.druid.java.util.http.client.pool.ChannelResourceFactory;
import org.apache.druid.java.util.http.client.pool.ResourcePool;
import org.apache.druid.java.util.http.client.pool.ResourcePoolConfig;

import javax.net.ssl.SSLContext;
import javax.net.ssl.TrustManagerFactory;
import java.io.FileInputStream;
import java.security.KeyStore;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 *
 */
public class HttpClientInit
{
  private static final Logger log = new Logger(HttpClientInit.class);

  public static final String WORKER_THREAD_NAME_PREFIX = "HttpClient-Netty-Worker-";

  /**
   * The event loop groups that were created and are not terminated yet.
   */
  private static final AtomicInteger LIVE_EVENT_LOOP_GROUPS = new AtomicInteger();

  /**
   * {@link #defaultAcceptEncoding}, checking once whether the zstd native library can be loaded.
   */
  private static final Supplier<String> DEFAULT_ACCEPT_ENCODING =
      Suppliers.memoize(() -> defaultAcceptEncoding(isZstdAvailable()));

  public static int liveEventLoopGroups()
  {
    return LIVE_EVENT_LOOP_GROUPS.get();
  }

  public static HttpClient createClient(HttpClientConfig config, Lifecycle lifecycle)
  {
    return createNettyClient(config, lifecycle);
  }

  public static NettyHttpClient createNettyClient(HttpClientConfig config, Lifecycle lifecycle)
  {
    try {
      return lifecycle.addMaybeStartManagedInstance(
          new NettyHttpClient(
              new ResourcePool<>(
                  new ChannelResourceFactory(
                      createBootstrap(
                          lifecycle,
                          config.getWorkerPoolSize(),
                          config.getConnectTimeout(),
                          config.getByteBufAllocator()
                      ),
                      config.getSslContext(),
                      config.getProxyConfig(),
                      config.getSslHandshakeTimeout() == null ? -1 : config.getSslHandshakeTimeout().toMillis()
                  ),
                  new ResourcePoolConfig(
                      config.getNumConnections(),
                      config.getUnusedConnectionTimeoutDuration().toMillis(),
                      config.getPoolImplementation()
                  ),
                  config.isEagerInitialization()
              ),
              config.getReadTimeout(),
              config.getCompressionCodec() == null
              ? DEFAULT_ACCEPT_ENCODING.get()
              : config.getCompressionCodec().getEncodingString()
          )
      );
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * The {@code Accept-Encoding} header the client sends when {@link HttpClientConfig#getCompressionCodec()} is null.
   * It prefers zstd, and accepts gzip from servers that do not support zstd or have it disabled.
   * zstd is left out if it is not available, because Netty cannot decode zstd responses without its native library.
   */
  static String defaultAcceptEncoding(final boolean zstdAvailable)
  {
    return zstdAvailable ? "zstd, gzip;q=0.5" : "gzip";
  }

  private static boolean isZstdAvailable()
  {
    try {
      Native.load();
      return true;
    }
    catch (Throwable t) {
      log.warn(t, "Cannot load the zstd native library. The HTTP client will not ask for zstd responses.");
      return false;
    }
  }

  public static SSLContext sslContextWithTrustedKeyStore(final String keyStorePath, final String keyStorePassword)
  {
    try (FileInputStream in = new FileInputStream(keyStorePath)) {
      final KeyStore ks = KeyStore.getInstance(KeyStore.getDefaultType());
      ks.load(in, keyStorePassword.toCharArray());
      in.close();

      final TrustManagerFactory tmf = TrustManagerFactory.getInstance(TrustManagerFactory.getDefaultAlgorithm());
      tmf.init(ks);
      final SSLContext sslContext = SSLContext.getInstance("TLS");
      sslContext.init(null, tmf.getTrustManagers(), null);

      return sslContext;
    }
    catch (Exception e) {
      Throwables.propagateIfPossible(e);
      throw new RuntimeException(e);
    }
  }

  private static Bootstrap createBootstrap(
      Lifecycle lifecycle,
      int workerPoolSize,
      Duration connectTimeout,
      ByteBufAllocator byteBufAllocator
  )
  {
    final NioEventLoopGroup eventLoopGroup = new NioEventLoopGroup(
        workerPoolSize,
        new ThreadFactoryBuilder()
            .setDaemon(true)
            .setNameFormat(WORKER_THREAD_NAME_PREFIX + "%s")
            .build()
    );
    LIVE_EVENT_LOOP_GROUPS.incrementAndGet();
    eventLoopGroup.terminationFuture().addListener(future -> LIVE_EVENT_LOOP_GROUPS.decrementAndGet());

    final Bootstrap bootstrap = new Bootstrap();
    bootstrap.group(eventLoopGroup)
             .channel(NioSocketChannel.class)
             .handler(new HttpClientChannelInitializer())
             .option(ChannelOption.SO_KEEPALIVE, true)
             .option(ChannelOption.CONNECT_TIMEOUT_MILLIS, Math.toIntExact(connectTimeout.toMillis()))
             .option(ChannelOption.ALLOCATOR, byteBufAllocator);

    InternalLoggerFactory.setDefaultFactory(Slf4JLoggerFactory.INSTANCE);

    try {
      lifecycle.addMaybeStartHandler(
          new Lifecycle.Handler()
          {
            @Override
            public void start()
            {
            }

            @Override
            public void stop()
            {
              eventLoopGroup.shutdownGracefully(0, 5, TimeUnit.SECONDS).awaitUninterruptibly();
            }
          }
      );
    }
    catch (Exception e) {
      throw new RuntimeException(e);
    }

    return bootstrap;
  }
}
