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

package org.apache.druid.java.util.common.guava;

import com.google.common.base.Function;
import com.google.common.base.Predicate;
import com.google.common.base.Splitter;
import com.google.common.collect.Lists;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 */
public class FunctionalIteratorTest
{
  @Test
  public void testTransform()
  {
    Assertions.assertEquals(
        Lists.newArrayList(
            FunctionalIterator.create(Arrays.asList("1", "2", "3").iterator())
                              .transform(
                                  new Function<String, Integer>()
                                  {
                                    @Override
                                    public Integer apply(String input)
                                    {
                                      return Integer.parseInt(input);
                                    }
                                  }
                              )
        ),
        Arrays.asList(1, 2, 3)
    );
  }

  @Test
  public void testTransformCat()
  {
    Assertions.assertEquals(
        Lists.newArrayList(
            FunctionalIterator.create(Arrays.asList("1,2", "3,4", "5,6").iterator())
                              .transformCat(
                                  new Function<String, Iterator<String>>()
                                  {
                                    @Override
                                    public Iterator<String> apply(String input)
                                    {
                                      return Splitter.on(",").split(input).iterator();
                                    }
                                  }
                              )
        ),
        Arrays.asList("1", "2", "3", "4", "5", "6")
    );
  }

  @Test
  public void testKeep()
  {
    Assertions.assertEquals(
        Lists.newArrayList(
            FunctionalIterator.create(Arrays.asList("1", "2", "3").iterator())
                              .keep(
                                  new Function<String, Integer>()
                                  {
                                    @Override
                                    public Integer apply(String input)
                                    {
                                      if ("2".equals(input)) {
                                        return null;
                                      }
                                      return Integer.parseInt(input);
                                    }
                                  }
                              )
        ),
        Arrays.asList(1, 3)
    );
  }

  @Test
  public void testFilter()
  {
    Assertions.assertEquals(
        Lists.newArrayList(
            FunctionalIterator.create(Arrays.asList("1", "2", "3").iterator())
                              .filter(
                                  new Predicate<>()
                                  {
                                    @Override
                                    public boolean apply(String input)
                                    {
                                      return !"2".equals(input);
                                    }
                                  }
                              )
        ),
        Arrays.asList("1", "3")
    );
  }

  @Test
  public void testDropPastEnd()
  {
    final Iterator<String> iter = FunctionalIterator.create(Collections.singleton("one").iterator()).drop(2);
    Assertions.assertFalse(iter.hasNext());
    Assertions.assertFalse(iter.hasNext());
    Assertions.assertThrows(NoSuchElementException.class, iter::next);
  }

  @Test
  public void testDropWhenNextCalledFirst()
  {
    final Iterator<String> iter = FunctionalIterator.create(Arrays.asList("one", "two", "three").iterator()).drop(1);
    Assertions.assertEquals("two", iter.next());
    Assertions.assertTrue(iter.hasNext());
    Assertions.assertEquals("three", iter.next());
    Assertions.assertFalse(iter.hasNext());
  }

  @Test
  public void testDrop()
  {
    Assertions.assertEquals(
        Lists.newArrayList(
            FunctionalIterator.create(Arrays.asList("1", "2", "3").iterator())
                              .drop(2)
        ),
        Collections.singletonList("3")
    );
  }
}
