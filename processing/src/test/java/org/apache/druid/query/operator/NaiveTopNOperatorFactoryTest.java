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

package org.apache.druid.query.operator;

import com.fasterxml.jackson.databind.ObjectMapper;
import nl.jqno.equalsverifier.EqualsVerifier;
import org.apache.druid.error.DruidException;
import org.apache.druid.jackson.DefaultObjectMapper;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.List;

public class NaiveTopNOperatorFactoryTest
{
  @Test
  public void testEquals()
  {
    EqualsVerifier.forClass(NaiveTopNOperatorFactory.class)
        .usingGetClass()
        .verify();
  }

  @Test
  public void testSerde() throws Exception
  {
    final ObjectMapper mapper = new DefaultObjectMapper();
    final NaiveTopNOperatorFactory factory = new NaiveTopNOperatorFactory(
        List.of(ColumnWithDirection.descending("c")),
        new OffsetLimit(5, 20)
    );

    final String json = mapper.writeValueAsString(factory);
    Assertions.assertTrue(json.contains("\"type\":\"naiveTopN\""), json);
    Assertions.assertEquals(factory, mapper.readValue(json, OperatorFactory.class));
  }

  @Test
  public void testRequiresOffsetLimit()
  {
    Assertions.assertThrows(
        DruidException.class,
        () -> new NaiveTopNOperatorFactory(List.of(ColumnWithDirection.ascending("c")), null)
    );
  }

  @Test
  public void testValidateEquivalentComparesOffsetLimit()
  {
    final List<ColumnWithDirection> sortColumns = List.of(ColumnWithDirection.ascending("c"));
    final NaiveTopNOperatorFactory factory = new NaiveTopNOperatorFactory(sortColumns, OffsetLimit.limit(5));

    Assertions.assertTrue(factory.validateEquivalent(new NaiveTopNOperatorFactory(sortColumns, OffsetLimit.limit(5))));
    Assertions.assertFalse(factory.validateEquivalent(new NaiveTopNOperatorFactory(sortColumns, OffsetLimit.limit(6))));
    Assertions.assertFalse(factory.validateEquivalent(new NaiveSortOperatorFactory(sortColumns)));
  }
}
