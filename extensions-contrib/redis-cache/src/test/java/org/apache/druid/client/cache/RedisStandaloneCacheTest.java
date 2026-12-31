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

package org.apache.druid.client.cache;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.github.fppt.jedismock.RedisServer;
import com.github.fppt.jedismock.operations.server.MockExecutor;
import com.github.fppt.jedismock.server.ServiceOptions;
import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableSet;
import com.google.common.collect.Lists;
import com.google.common.primitives.Ints;
import com.google.inject.Inject;
import com.google.inject.Injector;
import com.google.inject.name.Names;
import org.apache.druid.client.CacheUtil;
import org.apache.druid.guice.GuiceInjectors;
import org.apache.druid.guice.JsonConfigProvider;
import org.apache.druid.guice.ManageLifecycle;
import org.apache.druid.initialization.ServerInjectorBuilder;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.lifecycle.Lifecycle;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

public class RedisStandaloneCacheTest extends CacheTestBase<RedisStandaloneCache>
{
  private static final byte[] HI = StringUtils.toUtf8("hiiiiiiiiiiiiiiiiiii");
  private static final byte[] HO = StringUtils.toUtf8("hooooooooooooooooooo");

  private RedisServer server;
  private final AtomicInteger helloCount = new AtomicInteger();
  private final RedisCacheConfig cacheConfig = new RedisCacheConfig()
  {
    @Override
    public String getHost()
    {
      return server.getHost();
    }

    @Override
    public int getPort()
    {
      return server.getBindPort();
    }

    @Override
    public DurationConfig getTimeout()
    {
      return new DurationConfig("PT2S");
    }

    @Override
    public DurationConfig getExpiration()
    {
      return new DurationConfig("PT1H");
    }
  };

  @BeforeEach
  public void initializeCache() throws IOException
  {
    server = RedisServer.newRedisServer()
                        .setOptions(ServiceOptions.withInterceptor((state, name, params) -> {
                          if ("hello".equalsIgnoreCase(name)) {
                            helloCount.incrementAndGet();
                          }
                          return MockExecutor.proceed(state, name, params);
                        }))
                        .start();
    cache = (RedisStandaloneCache) RedisCacheFactory.create(cacheConfig);
  }

  @AfterEach
  public void closeCache() throws IOException
  {
    cache.close();
    server.stop();
  }

  @Test
  public void testDoesNotNegotiateProtocol()
  {
    put(cache, "a", HI, 1);
    Assertions.assertEquals(1, get(cache, "a", HI));
    Assertions.assertEquals(0, helloCount.get());
  }

  @Override
  @Test
  public void testKeyContainingNegativeBytes()
  {
    byte[] value = new byte[] {1, 0, -10, -55, 111};
    Cache.NamedKey key = CacheUtil.computeResultLevelCacheKey(new byte[] {1, 0, -10, 0});
    cache.put(key, value);
    Assertions.assertArrayEquals(value, cache.get(key));
  }

  @Test
  public void testBasicInjection() throws Exception
  {
    String json = "{ \"host\": \"localhost\", \"port\": 6379, \"expiration\": 3600}";
    final RedisCacheConfig config = new ObjectMapper().readValue(json, RedisCacheConfig.class);

    Injector injector = ServerInjectorBuilder.makeServerInjector(
        GuiceInjectors.makeStartupInjector(),
        ImmutableSet.of(), ImmutableList.of(
            binder -> {
              binder.bindConstant().annotatedWith(Names.named("serviceName")).to("druid/test/redis");
              binder.bindConstant().annotatedWith(Names.named("servicePort")).to(0);
              binder.bindConstant().annotatedWith(Names.named("tlsServicePort")).to(-1);

              binder.bindConstant().annotatedWith(Names.named("host")).to("localhost");
              binder.bindConstant().annotatedWith(Names.named("port")).to(6379);

              binder.bind(RedisCacheConfig.class).toInstance(config);
              binder.bind(Cache.class).toProvider(RedisCacheProviderWithConfig.class).in(ManageLifecycle.class);
            }
        )
    );
    Lifecycle lifecycle = injector.getInstance(Lifecycle.class);
    lifecycle.start();
    try {
      Cache cache = injector.getInstance(Cache.class);
      Assertions.assertEquals(RedisStandaloneCache.class, cache.getClass());
    }
    finally {
      lifecycle.stop();
    }
  }

  @Test
  public void testSimpleInjection()
  {
    final String uuid = UUID.randomUUID().toString();
    System.setProperty(uuid + ".type", "redis");
    final Injector injector = ServerInjectorBuilder.makeServerInjector(
        GuiceInjectors.makeStartupInjector(),
        ImmutableSet.of(), ImmutableList.of(
            binder -> {
              binder.bindConstant().annotatedWith(Names.named("serviceName")).to("druid/test/redis");
              binder.bindConstant().annotatedWith(Names.named("servicePort")).to(0);
              binder.bindConstant().annotatedWith(Names.named("tlsServicePort")).to(-1);

              binder.bind(Cache.class).toProvider(CacheProvider.class);
              JsonConfigProvider.bind(binder, uuid, CacheProvider.class);
            }
        )
    );
    final CacheProvider cacheProvider = injector.getInstance(CacheProvider.class);
    Assertions.assertNotNull(cacheProvider);
    Assertions.assertEquals(RedisCacheProvider.class, cacheProvider.getClass());
  }

  @Test
  public void testSanity()
  {
    Assertions.assertNull(cache.get(new Cache.NamedKey("a", HI)));
    put(cache, "a", HI, 0);
    Assertions.assertEquals(0, get(cache, "a", HI));
    Assertions.assertNull(cache.get(new Cache.NamedKey("the", HI)));

    put(cache, "the", HI, 1);
    Assertions.assertEquals(0, get(cache, "a", HI));
    Assertions.assertEquals(1, get(cache, "the", HI));

    put(cache, "the", HO, 10);
    Assertions.assertEquals(0, get(cache, "a", HI));
    Assertions.assertNull(cache.get(new Cache.NamedKey("a", HO)));
    Assertions.assertEquals(1, get(cache, "the", HI));
    Assertions.assertEquals(10, get(cache, "the", HO));

    cache.close("the");
    Assertions.assertEquals(0, get(cache, "a", HI));
    Assertions.assertNull(cache.get(new Cache.NamedKey("a", HO)));
  }

  @Test
  public void testGetBulk()
  {
    Assertions.assertNull(cache.get(new Cache.NamedKey("the", HI)));

    put(cache, "the", HI, 1);
    put(cache, "the", HO, 10);

    Cache.NamedKey key1 = new Cache.NamedKey("the", HI);
    Cache.NamedKey key2 = new Cache.NamedKey("the", HO);
    Cache.NamedKey key3 = new Cache.NamedKey("a", HI);

    Map<Cache.NamedKey, byte[]> result = cache.getBulk(
        Lists.newArrayList(
            key1,
            key2,
            key3
        )
    );

    Assertions.assertEquals(1, Ints.fromByteArray(result.get(key1)));
    Assertions.assertEquals(10, Ints.fromByteArray(result.get(key2)));
    Assertions.assertEquals(null, result.get(key3));
  }

  public void put(Cache cache, String namespace, byte[] key, Integer value)
  {
    cache.put(new Cache.NamedKey(namespace, key), Ints.toByteArray(value));
  }

  public int get(Cache cache, String namespace, byte[] key)
  {
    return Ints.fromByteArray(cache.get(new Cache.NamedKey(namespace, key)));
  }
}

class RedisCacheProviderWithConfig extends RedisCacheProvider
{
  private final RedisCacheConfig config;

  @Inject
  public RedisCacheProviderWithConfig(RedisCacheConfig config)
  {
    this.config = config;
  }

  @Override
  public Cache get()
  {
    return RedisCacheFactory.create(config);
  }
}
