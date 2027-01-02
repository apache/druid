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

package org.apache.druid.data.input.impl;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.node.NullNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import com.jayway.jsonpath.spi.json.JacksonJsonNodeJsonProvider;

import java.util.Collection;
import java.util.Collections;

//
//

/**
 * Avoids json-path's exception path for missing map properties while retaining their positions in wildcard results.
 * See <a href="https://github.com/json-path/JsonPath/issues/396">JsonPath #396</a>.
 */
public class FastJacksonJsonNodeJsonProvider extends JacksonJsonNodeJsonProvider
{
  // A distinct null node lets us recognize an absent property without treating explicit JSON nulls as absent.
  private static final JsonNode MISSING_PROPERTY = new NullNode() {};

  @Override
  public boolean isMap(final Object obj)
  {
    return obj == null || obj == MISSING_PROPERTY || super.isMap(obj);
  }

  @Override
  public Object getMapValue(final Object obj, final String key)
  {
    if (obj == null || obj == MISSING_PROPERTY) {
      return MISSING_PROPERTY;
    }

    final JsonNode value = ((ObjectNode) obj).get(key);
    return value == null ? MISSING_PROPERTY : unwrap(value);
  }

  @Override
  public Collection<String> getPropertyKeys(final Object obj)
  {
    if (obj == null || obj == MISSING_PROPERTY) {
      return Collections.emptySet();
    }
    return super.getPropertyKeys(obj);
  }

  @Override
  public int length(final Object obj)
  {
    // Path functions see the same null value for missing properties.
    return super.length(obj == MISSING_PROPERTY ? null : obj);
  }

  @Override
  public Object getArrayIndex(final Object obj, final int index)
  {
    final Object value = super.getArrayIndex(obj, index);
    // json-path reads definite results from an array. Existence filters read the raw result and test for UNDEFINED.
    return value == MISSING_PROPERTY ? UNDEFINED : value;
  }

  @Override
  public Object unwrap(final Object obj)
  {
    // Comparison filters unwrap their results and treat missing properties as null.
    return obj == UNDEFINED ? null : super.unwrap(obj);
  }
}
