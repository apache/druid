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

package org.apache.druid.data.input.parquet;

import com.fasterxml.jackson.databind.InjectableValues;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.druid.data.input.InputFormat;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.apache.druid.java.util.common.parsers.JSONPathSpec;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

public class ParquetInputFormatTest
{
  @Test
  public void test_getWeightedSize_withoutCompression()
  {
    final ParquetInputFormat format = new ParquetInputFormat(JSONPathSpec.DEFAULT, false, new Configuration());
    long unweightedSize = 100L;
    Assertions.assertEquals(
        unweightedSize * ParquetInputFormat.SCALE_FACTOR,
        format.getWeightedSize("file.parquet", unweightedSize)
    );
  }

  @Test
  public void test_serde_pruneColumnsAndDirectRead() throws Exception
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    mapper.registerModules(new ParquetExtensionsModule().getJacksonModules());
    mapper.setInjectableValues(new InjectableValues.Std().addValue(Configuration.class, new Configuration()));

    final ParquetInputFormat enabled =
        (ParquetInputFormat) mapper.readValue(
            "{\"type\": \"parquet\", \"pruneColumns\": true, \"directRead\": true}",
            InputFormat.class
        );
    Assertions.assertTrue(enabled.getPruneColumns());
    Assertions.assertTrue(enabled.getDirectRead());
    Assertions.assertEquals(enabled, mapper.readValue(mapper.writeValueAsString(enabled), InputFormat.class));

    // Both are on if the spec doesn't set them.
    final ParquetInputFormat unset =
        (ParquetInputFormat) mapper.readValue("{\"type\": \"parquet\"}", InputFormat.class);
    Assertions.assertTrue(unset.getPruneColumns());
    Assertions.assertTrue(unset.getDirectRead());
    Assertions.assertEquals(enabled, unset);
    Assertions.assertEquals(unset, mapper.readValue(mapper.writeValueAsString(unset), InputFormat.class));

    // Turning them off must survive serialization, since tasks pass their spec to subtasks as JSON.
    final ParquetInputFormat disabled =
        (ParquetInputFormat) mapper.readValue(
            "{\"type\": \"parquet\", \"pruneColumns\": false, \"directRead\": false}",
            InputFormat.class
        );
    Assertions.assertFalse(disabled.getPruneColumns());
    Assertions.assertFalse(disabled.getDirectRead());
    Assertions.assertNotEquals(unset, disabled);
    Assertions.assertEquals(disabled, mapper.readValue(mapper.writeValueAsString(disabled), InputFormat.class));
  }
}
