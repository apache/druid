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

package org.apache.druid.jackson;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.cfg.MapperBuilder;

/**
 * Exposes Jackson's builder configuration API for an existing mapper, including custom mapper subclasses.
 * In Jackson 2.x, configuration modifies the supplied mapper and {@link #build()} returns that same instance.
 * The mapper must not have been used for serialization or deserialization, or be in concurrent use.
 * Pass {@link ObjectMapper#copy()} when an independently configured mapper is needed.
 *
 * @param <M> type of the supplied mapper
 */
public final class ObjectMapperBuilder<M extends ObjectMapper> extends MapperBuilder<M, ObjectMapperBuilder<M>>
{
  public ObjectMapperBuilder(final M mapper)
  {
    super(mapper);
  }
}
