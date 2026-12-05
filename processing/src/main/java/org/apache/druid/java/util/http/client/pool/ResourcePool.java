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

package org.apache.druid.java.util.http.client.pool;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonValue;
import com.google.common.base.Preconditions;
import com.google.common.base.Throwables;
import com.google.common.cache.CacheBuilder;
import com.google.common.cache.CacheLoader;
import com.google.common.cache.LoadingCache;
import com.google.common.cache.RemovalNotification;
import com.google.common.util.concurrent.RateLimiter;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.java.util.common.io.Closer;
import org.apache.druid.java.util.common.logger.Logger;

import javax.annotation.Nullable;
import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayDeque;
import java.util.Deque;
import java.util.HashMap;
import java.util.Iterator;
import java.util.Map;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Semaphore;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lends out at most {@link ResourcePoolConfig#getMaxPerKey()} resources per key, blocking further takers until one
 * comes back.
 *
 * A resource is discarded once it has gone {@link ResourcePoolConfig#getUnusedConnectionTimeoutMillis()} unused or
 * {@link ResourceFactory#isGood} rejects it. With eagerInitialization a key starts out full, otherwise empty.
 *
 * {@link ResourcePoolConfig#getPoolImplementation()} selects which {@link Implementation} does the pooling.
 */
public class ResourcePool<K, V> implements Closeable
{
  private static final Logger log = new Logger(ResourcePool.class);
  private final LoadingCache<K, PooledResources<V>> pool;
  private final AtomicBoolean closed = new AtomicBoolean(false);
  @Nullable
  private final Counters aggregateCounters;
  private final AtomicInteger aggregateUsed = new AtomicInteger();

  public ResourcePool(final ResourceFactory<K, V> factory, final ResourcePoolConfig config,
                      final boolean eagerInitialization)
  {
    this(factory, config, eagerInitialization, null);
  }

  /**
   * Optionally bounds the number of cached keys. Eviction closes idle resources for the key immediately and
   * closes lent resources when they are returned.
   */
  public ResourcePool(
      final ResourceFactory<K, V> factory,
      final ResourcePoolConfig config,
      final boolean eagerInitialization,
      @Nullable final Integer maxKeys
  )
  {
    // Keep event counts independent of evictable keys, including events from lent resources returned after eviction.
    this.aggregateCounters = maxKeys == null ? null : new Counters();
    final CacheBuilder<? super K, ? super PooledResources<V>> builder;
    if (maxKeys != null) {
      Preconditions.checkArgument(maxKeys > 0, "maxKeys must be positive");
      builder = CacheBuilder.newBuilder()
                            .concurrencyLevel(1)
                            .maximumSize(maxKeys)
                            .removalListener((RemovalNotification<K, PooledResources<V>> removal) -> {
                              if (removal.wasEvicted()) {
                                removal.getValue().close();
                              }
                            });
    } else {
      builder = CacheBuilder.newBuilder();
    }
    this.pool = builder.build(
        new CacheLoader<K, PooledResources<V>>()
        {
          @Override
          public PooledResources<V> load(K input)
          {
            return config.getPoolImplementation().create(
                config,
                input,
                factory,
                eagerInitialization,
                aggregateCounters == null ? new Counters() : aggregateCounters
            );
          }
        }
    );
  }

  /**
   * Drains per-key stats. Pools with bounded keys report through {@link #drainAggregateStats()}.
   * Meant for a single caller.
   */
  public Map<K, Stats> drainStats()
  {
    if (aggregateCounters != null) {
      return Map.of();
    }
    final Map<K, Stats> stats = new HashMap<>();
    for (Map.Entry<K, PooledResources<V>> e : pool.asMap().entrySet()) {
      stats.put(e.getKey(), e.getValue().drainStats());
    }
    return stats;
  }

  /**
   * Drains pool-wide stats when keys can be evicted, including events for keys already evicted.
   * Returns null for pools that report per-key stats. Meant for a single caller.
   */
  @Nullable
  public Stats drainAggregateStats()
  {
    if (aggregateCounters == null) {
      return null;
    }
    int idle = 0;
    for (PooledResources<V> holder : pool.asMap().values()) {
      idle += holder.getIdleCount();
    }
    return aggregateCounters.drain(aggregateUsed.get(), idle);
  }

  /**
   * Returns a {@link ResourceContainer} for the given key or null if this pool is already closed.
   */
  @Nullable
  public ResourceContainer<V> take(final K key)
  {
    if (closed.get()) {
      log.error(StringUtils.format("take(%s) called even though I'm closed.", key));
      return null;
    }

    final PooledResources<V> holder;
    try {
      holder = pool.get(key);
    }
    catch (ExecutionException e) {
      throw new RuntimeException(e);
    }
    final V value = holder.get();
    if (value == null) {
      return null;
    }
    holder.counters.taken.incrementAndGet();
    if (aggregateCounters != null) {
      aggregateUsed.incrementAndGet();
    }

    return new ResourceContainer<>()
    {
      private final AtomicBoolean returned = new AtomicBoolean(false);

      @Override
      public V get()
      {
        Preconditions.checkState(!returned.get(), "Resource for key[%s] has been returned, cannot get().", key);
        return value;
      }

      @Override
      public void returnResource()
      {
        if (returned.getAndSet(true)) {
          log.warn("Resource at key[%s] was returned multiple times?", key);
        } else {
          holder.counters.returned.incrementAndGet();
          if (aggregateCounters != null) {
            aggregateUsed.decrementAndGet();
          }
          holder.giveBack(value);
        }
      }

      @Override
      protected void finalize() throws Throwable
      {
        if (!returned.get()) {
          log.warn(
              StringUtils.format(
                  "Resource[%s] at key[%s] was not returned before Container was finalized, potential resource leak.",
                  value,
                  key
              )
          );
          returnResource();
        }
        super.finalize();
      }
    };
  }

  @Override
  public void close()
  {
    closed.set(true);
    final ConcurrentMap<K, PooledResources<V>> mapView = pool.asMap();
    Closer closer = Closer.create();
    for (Iterator<Map.Entry<K, PooledResources<V>>> iterator =
         mapView.entrySet().iterator(); iterator.hasNext(); ) {
      Map.Entry<K, PooledResources<V>> e = iterator.next();
      iterator.remove();
      closer.register(e.getValue());
    }
    try {
      closer.close();
    }
    catch (IOException e) {
      throw new RuntimeException(e);
    }
  }

  /**
   * Events since the previous stats drain and the current connection counts, for one key or the entire pool.
   *
   * @param errored  calls into the {@link ResourceFactory} that threw
   * @param timedOut resources discarded for going {@link ResourcePoolConfig#getUnusedConnectionTimeoutMillis()} unused
   * @param taken    resources handed to a caller by {@link #take}
   * @param returned resources given back through {@link ResourceContainer#returnResource()}
   * @param used     resources in the hands of callers at the time of the call
   * @param idle     resources waiting for the next caller at the time of the call
   */
  public record Stats(
      long opened,
      long closed,
      long errored,
      long timedOut,
      long taken,
      long returned,
      int used,
      int idle
  )
  {
  }

  /**
   * Counted events, drained on read.
   */
  private static class Counters
  {
    private final AtomicLong opened = new AtomicLong();
    private final AtomicLong closed = new AtomicLong();
    private final AtomicLong errored = new AtomicLong();
    private final AtomicLong timedOut = new AtomicLong();
    private final AtomicLong taken = new AtomicLong();
    private final AtomicLong returned = new AtomicLong();

    private Stats drain(int used, int idle)
    {
      return new Stats(
          opened.getAndSet(0),
          closed.getAndSet(0),
          errored.getAndSet(0),
          timedOut.getAndSet(0),
          taken.getAndSet(0),
          returned.getAndSet(0),
          used,
          idle
      );
    }
  }

  /**
   * Records on {@link Counters} what the {@link ResourceFactory} it wraps was asked to do, so that every
   * {@link Implementation} is counted the same way.
   */
  private static class CountingResourceFactory<K, V> implements ResourceFactory<K, V>
  {
    private final ResourceFactory<K, V> delegate;
    private final Counters counters;

    private CountingResourceFactory(ResourceFactory<K, V> delegate, Counters counters)
    {
      this.delegate = delegate;
      this.counters = counters;
    }

    @Override
    public V generate(K key)
    {
      final V resource;
      try {
        resource = delegate.generate(key);
      }
      catch (Throwable t) {
        counters.errored.incrementAndGet();
        throw t;
      }
      if (resource != null) {
        counters.opened.incrementAndGet();
      }
      return resource;
    }

    @Override
    public boolean isGood(V resource)
    {
      try {
        return delegate.isGood(resource);
      }
      catch (Throwable t) {
        counters.errored.incrementAndGet();
        throw t;
      }
    }

    @Override
    public void close(V resource)
    {
      try {
        delegate.close(resource);
      }
      catch (Throwable t) {
        counters.errored.incrementAndGet();
        throw t;
      }
      counters.closed.incrementAndGet();
    }
  }

  /**
   * Which implementation pools the resources of a key.
   */
  public enum Implementation
  {
    /**
     * Adaptively follows demand and maximizes active pool size.
     */
    ADAPTIVE {
      @Override
      <K, V> PooledResources<V> create(
          ResourcePoolConfig config,
          K key,
          ResourceFactory<K, V> factory,
          boolean eagerInitialization,
          Counters counters
      )
      {
        final AdaptiveResourceHolderPerKey<K, V> resources = new AdaptiveResourceHolderPerKey<>(
            config.getMaxPerKey(),
            config.getUnusedConnectionTimeoutMillis(),
            key,
            factory,
            counters
        );
        if (eagerInitialization) {
          resources.preload();
        }
        return resources;
      }
    },

    /**
     * Never gives up a resource it has opened: a stale or broken one is replaced by a fresh one, one for one, and only
     * once it has reached the front of the queue, so the pool stays at its high-water mark. Guards the resources of a
     * key with its monitor.
     */
    RETAINING {
      @Override
      <K, V> PooledResources<V> create(
          ResourcePoolConfig config,
          K key,
          ResourceFactory<K, V> factory,
          boolean eagerInitialization,
          Counters counters
      )
      {
        if (eagerInitialization) {
          return new EagerCreationResourceHolder<>(
              config.getMaxPerKey(),
              config.getUnusedConnectionTimeoutMillis(),
              key,
              factory,
              counters
          );
        }
        return new LazyCreationResourceHolder<>(
            config.getMaxPerKey(),
            config.getUnusedConnectionTimeoutMillis(),
            key,
            factory,
            counters
        );
      }
    };

    abstract <K, V> PooledResources<V> create(
        ResourcePoolConfig config,
        K key,
        ResourceFactory<K, V> factory,
        boolean eagerInitialization,
        Counters counters
    );

    @JsonValue
    @Override
    public String toString()
    {
      return StringUtils.toLowerCase(name());
    }

    @JsonCreator
    public static Implementation fromString(String name)
    {
      return valueOf(StringUtils.toUpperCase(name));
    }
  }

  /**
   * The resources of a single key.
   */
  private abstract static class PooledResources<V> implements Closeable
  {
    final Counters counters;

    PooledResources(Counters counters)
    {
      this.counters = counters;
    }

    /**
     * Takes a resource, blocking until one is free. Null if closed or interrupted.
     */
    @Nullable
    abstract V get();

    /**
     * Resources handed to a caller and not given back yet.
     */
    abstract int getUsedCount();

    /**
     * Resources parked for the next caller.
     */
    abstract int getIdleCount();

    final Stats drainStats()
    {
      return counters.drain(getUsedCount(), getIdleCount());
    }


    /**
     * Returns a resource taken from {@link #get()}, freeing the slot it occupied. An implementation may discard the
     * resource instead of pooling it.
     */
    abstract void giveBack(V object);

    /**
     * Discards every idle resource and releases every waiting taker. Lent resources are closed on {@link #giveBack}.
     */
    @Override
    public abstract void close();
  }

  private static class EagerCreationResourceHolder<K, V> extends LazyCreationResourceHolder<K, V>
  {
    private EagerCreationResourceHolder(
        int maxSize,
        long unusedResourceTimeoutMillis,
        K key,
        ResourceFactory<K, V> factory,
        Counters counters
    )
    {
      super(maxSize, unusedResourceTimeoutMillis, key, factory, counters);
      // Eagerly Instantiate
      for (int i = 0; i < maxSize; i++) {
        resourceHolderList.add(
            new ResourceHolder<>(
                System.currentTimeMillis(),
                Preconditions.checkNotNull(
                    this.factory.generate(key),
                    "factory.generate(key)"
                )
            )
        );
      }
    }
  }

  private static class LazyCreationResourceHolder<K, V> extends ResourceHolderPerKey<K, V>
  {
    private LazyCreationResourceHolder(
        int maxSize,
        long unusedResourceTimeoutMillis,
        K key,
        ResourceFactory<K, V> factory,
        Counters counters
    )
    {
      super(maxSize, unusedResourceTimeoutMillis, key, factory, counters);
    }
  }

  private static class ResourceHolderPerKey<K, V> extends PooledResources<V>
  {
    protected final int maxSize;
    protected final ResourceFactory<K, V> factory;
    private final K key;
    private final long unusedResourceTimeoutMillis;
    // Hold previously created / returned resources
    protected final ArrayDeque<ResourceHolder<V>> resourceHolderList;
    // To keep track of resources that have been successfully returned to caller.
    private int numLentResources = 0;
    private boolean closed = false;

    protected ResourceHolderPerKey(
        int maxSize,
        long unusedResourceTimeoutMillis,
        K key,
        ResourceFactory<K, V> factory,
        Counters counters
    )
    {
      super(counters);
      this.maxSize = maxSize;
      this.key = key;
      this.factory = new CountingResourceFactory<>(factory, counters);
      this.unusedResourceTimeoutMillis = unusedResourceTimeoutMillis;
      this.resourceHolderList = new ArrayDeque<>();
    }

    /**
     * Returns a resource or null if this holder is already closed or the current thread is interrupted.
     *
     * Try to return a previously created resource if it isGood(). Else, generate a new resource
     */
    @Nullable
    @Override
    V get()
    {
      final V poolVal;
      // resourceHolderList can't have nulls, so we'll use a null to signal that we need to create a new resource.
      boolean expired = false;
      synchronized (this) {
        while (!closed && (numLentResources == maxSize)) {
          try {
            this.wait();
          }
          catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return null;
          }
        }

        if (closed) {
          log.info(StringUtils.format("get() called even though I'm closed. key[%s]", key));
          return null;
        } else if (numLentResources < maxSize) {
          // Attempt to take an existing resource or create one if list is empty, and increment numLentResources
          if (resourceHolderList.isEmpty()) {
            poolVal = factory.generate(key);
          } else {
            ResourceHolder<V> holder = resourceHolderList.removeFirst();
            poolVal = holder.getResource();
            if (System.currentTimeMillis() - holder.getLastAccessedTime() > unusedResourceTimeoutMillis) {
              expired = true;
              counters.timedOut.incrementAndGet();
            }
          }
          numLentResources++;
        } else {
          throw new IllegalStateException("Unexpected state: More objects lent than permissible");
        }
      }

      final V retVal;
      // At this point, we must either return a valid resource. Or throw and exception decrement "numLentResources"
      try {
        if (poolVal != null && !expired && factory.isGood(poolVal)) {
          retVal = poolVal;
        } else {
          if (poolVal != null) {
            factory.close(poolVal);
          }
          retVal = factory.generate(key);
        }
      }
      catch (Throwable e) {
        synchronized (this) {
          numLentResources--;
          this.notifyAll();
        }
        Throwables.propagateIfPossible(e);
        throw new RuntimeException(e);
      }

      return retVal;
    }

    @Override
    void giveBack(V object)
    {
      Preconditions.checkNotNull(object, "object");

      synchronized (this) {
        if (closed) {
          log.info(StringUtils.format("giveBack called after being closed. key[%s]", key));
          factory.close(object);
          return;
        }

        if (resourceHolderList.size() >= maxSize) {
          if (holderListContains(object)) {
            log.warn(
                new Exception("Exception for stacktrace"),
                StringUtils.format(
                    "Returning object[%s] at key[%s] that has already been returned!? Skipping",
                    object,
                    key
                )
            );
          } else {
            log.warn(
                new Exception("Exception for stacktrace"),
                StringUtils.format(
                    "Returning object[%s] at key[%s] even though we already have all that we can hold[%s]!? Skipping",
                    object,
                    key,
                    resourceHolderList
                )
            );
          }
          return;
        }

        resourceHolderList.addLast(new ResourceHolder<>(System.currentTimeMillis(), object));
        numLentResources--;
        this.notifyAll();
      }
    }

    @Override
    synchronized int getUsedCount()
    {
      return numLentResources;
    }

    @Override
    synchronized int getIdleCount()
    {
      return resourceHolderList.size();
    }

    private boolean holderListContains(V object)
    {
      return resourceHolderList.stream().anyMatch(a -> a.getResource().equals(object));
    }

    @Override
    public void close()
    {
      synchronized (this) {
        closed = true;
        resourceHolderList.forEach(v -> factory.close(v.getResource()));
        resourceHolderList.clear();
        this.notifyAll();
      }
    }
  }

  private static class AdaptiveResourceHolderPerKey<K, V> extends PooledResources<V>
  {
    private static final double BAD_RESOURCE_WARN_PERIOD_SECONDS = 5;

    private final int maxSize;
    private final K key;
    private final ResourceFactory<K, V> factory;
    private final long unusedResourceTimeoutMillis;
    private final Semaphore permits;
    private final Deque<ResourceHolder<V>> idleResources = new ConcurrentLinkedDeque<>();
    private final AtomicBoolean closed = new AtomicBoolean(false);
    private final AtomicInteger lentResources = new AtomicInteger();
    private final RateLimiter badResourceWarnings = RateLimiter.create(1 / BAD_RESOURCE_WARN_PERIOD_SECONDS);

    private AdaptiveResourceHolderPerKey(
        int maxSize,
        long unusedResourceTimeoutMillis,
        K key,
        ResourceFactory<K, V> factory,
        Counters counters
    )
    {
      super(counters);
      this.maxSize = maxSize;
      this.key = key;
      this.factory = new CountingResourceFactory<>(factory, counters);
      this.unusedResourceTimeoutMillis = unusedResourceTimeoutMillis;
      this.permits = new Semaphore(maxSize);
    }

    /**
     * Fills the pool to its maximum size, closing what it created if that fails.
     */
    void preload()
    {
      try {
        for (int i = 0; i < maxSize; i++) {
          idleResources.addLast(new ResourceHolder<>(System.currentTimeMillis(), generate()));
        }
      }
      catch (Throwable t) {
        closeIdleResources();
        throw t;
      }
    }

    @Nullable
    @Override
    V get()
    {
      if (!acquirePermit()) {
        return null;
      }

      boolean lent = false;
      try {
        V resource = takeIdleResource();
        if (resource == null) {
          resource = createResource();
        }
        lent = true;
        lentResources.incrementAndGet();
        return resource;
      }
      finally {
        if (!lent) {
          permits.release();
        }
      }
    }

    @Override
    int getUsedCount()
    {
      return lentResources.get();
    }

    @Override
    int getIdleCount()
    {
      return idleResources.size();
    }

    @Override
    void giveBack(V object)
    {
      Preconditions.checkNotNull(object, "object");

      try {
        if (closed.get()) {
          log.info("giveBack called after being closed. key[%s]", key);
          closeQuietly(object);
          return;
        }
        if (!isGood(object)) {
          closeQuietly(object);
          return;
        }
        idleResources.addLast(new ResourceHolder<>(System.currentTimeMillis(), object));
      }
      finally {
        lentResources.decrementAndGet();
        permits.release();
      }

      if (closed.get()) {
        // close() may have drained the idle resources before this one was parked.
        closeIdleResources();
      }
    }

    @Override
    public void close()
    {
      if (closed.compareAndSet(false, true)) {
        permits.release(Integer.MAX_VALUE / 2);
        closeIdleResources();
      }
    }

    private boolean acquirePermit()
    {
      try {
        permits.acquire();
      }
      catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return false;
      }

      if (closed.get()) {
        log.info("get() called even though I'm closed. key[%s]", key);
        permits.release();
        return false;
      }
      return true;
    }

    @Nullable
    private V takeIdleResource()
    {
      final long expiredBefore = System.currentTimeMillis() - unusedResourceTimeoutMillis;
      for (ResourceHolder<V> holder = idleResources.pollFirst(); holder != null; holder = idleResources.pollFirst()) {
        final V resource = holder.getResource();
        if (holder.getLastAccessedTime() < expiredBefore) {
          counters.timedOut.incrementAndGet();
          closeQuietly(resource);
        } else if (isGood(resource)) {
          return resource;
        } else {
          closeQuietly(resource);
        }
      }
      return null;
    }

    private V createResource()
    {
      final V resource = generate();
      if (isGood(resource)) {
        return resource;
      }
      if (badResourceWarnings.tryAcquire()) {
        log.warn(
            "Handing over resource[%s] at key[%s] that failed its health check right after being created, it may be"
            + " bad. Further such warnings about this key are suppressed for [%s] seconds.",
            resource,
            key,
            BAD_RESOURCE_WARN_PERIOD_SECONDS
        );
      }
      return resource;
    }

    /**
     * The verdict of {@link ResourceFactory#isGood}, closing the resource if the check itself throws.
     */
    private boolean isGood(V resource)
    {
      try {
        return factory.isGood(resource);
      }
      catch (Throwable t) {
        closeQuietly(resource);
        throw t;
      }
    }

    private V generate()
    {
      return Preconditions.checkNotNull(factory.generate(key), "factory.generate(key)");
    }

    private void closeIdleResources()
    {
      for (ResourceHolder<V> holder = idleResources.pollFirst(); holder != null; holder = idleResources.pollFirst()) {
        closeQuietly(holder.getResource());
      }
    }

    private void closeQuietly(V resource)
    {
      try {
        factory.close(resource);
      }
      catch (Exception e) {
        log.warn(e, "Failed to close resource at key[%s]", key);
      }
    }
  }

  private static class ResourceHolder<V>
  {
    private final long lastAccessedTime;
    private final V resource;

    private ResourceHolder(long lastAccessedTime, V resource)
    {
      this.resource = resource;
      this.lastAccessedTime = lastAccessedTime;
    }

    private long getLastAccessedTime()
    {
      return lastAccessedTime;
    }

    public V getResource()
    {
      return resource;
    }

  }
}
