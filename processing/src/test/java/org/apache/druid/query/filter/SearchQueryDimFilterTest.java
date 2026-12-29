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

package org.apache.druid.query.filter;

import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.query.extraction.RegexDimExtractionFn;
import org.apache.druid.query.search.ContainsSearchQuerySpec;
import org.apache.druid.query.search.InsensitiveContainsSearchQuerySpec;
import org.apache.druid.query.search.SearchQuerySpec;
import org.apache.druid.segment.column.ColumnIndexSupplier;
import org.apache.druid.segment.index.BitmapColumnIndex;
import org.apache.druid.segment.index.semantic.RegexMatchIndexes;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import java.util.Arrays;

public class SearchQueryDimFilterTest
{

  @Test
  public void testGetCacheKey()
  {
    SearchQueryDimFilter searchQueryDimFilter = new SearchQueryDimFilter(
        "dim",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("value");
          }
        },
        null
    );

    SearchQueryDimFilter searchQueryDimFilter2 = new SearchQueryDimFilter(
        "di",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("mvalue");
          }
        },
        null
    );
    Assertions.assertFalse(Arrays.equals(searchQueryDimFilter.getCacheKey(), searchQueryDimFilter2.getCacheKey()));

    RegexDimExtractionFn regexFn = new RegexDimExtractionFn(".*", false, null);
    SearchQueryDimFilter searchQueryDimFilter3 = new SearchQueryDimFilter(
        "dim",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("value");
          }
        },
        regexFn
    );
    Assertions.assertFalse(Arrays.equals(searchQueryDimFilter.getCacheKey(), searchQueryDimFilter3.getCacheKey()));
  }

  @Test
  public void testEquals()
  {
    SearchQueryDimFilter searchQueryDimFilter = new SearchQueryDimFilter(
        "dim",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("value");
          }
        },
        null
    );

    SearchQueryDimFilter searchQueryDimFilter2 = new SearchQueryDimFilter(
        "di",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("mvalue");
          }
        },
        null
    );
    Assertions.assertNotEquals(searchQueryDimFilter, searchQueryDimFilter2);

    RegexDimExtractionFn regexFn = new RegexDimExtractionFn(".*", false, null);
    SearchQueryDimFilter searchQueryDimFilter3 = new SearchQueryDimFilter(
        "dim",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("value");
          }
        },
        regexFn
    );
    Assertions.assertNotEquals(searchQueryDimFilter, searchQueryDimFilter3);
  }

  @Test
  public void testHashcode()
  {
    SearchQueryDimFilter searchQueryDimFilter = new SearchQueryDimFilter(
        "dim",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("value");
          }
        },
        null
    );

    SearchQueryDimFilter searchQueryDimFilter2 = new SearchQueryDimFilter(
        "di",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("mvalue");
          }
        },
        null
    );
    Assertions.assertNotEquals(searchQueryDimFilter.hashCode(), searchQueryDimFilter2.hashCode());

    RegexDimExtractionFn regexFn = new RegexDimExtractionFn(".*", false, null);
    SearchQueryDimFilter searchQueryDimFilter3 = new SearchQueryDimFilter(
        "dim",
        new SearchQuerySpec()
        {
          @Override
          public boolean accept(String dimVal)
          {
            return false;
          }

          @Override
          public byte[] getCacheKey()
          {
            return StringUtils.toUtf8("value");
          }
        },
        regexFn
    );
    Assertions.assertNotEquals(searchQueryDimFilter.hashCode(), searchQueryDimFilter3.hashCode());
  }

  @Test
  public void testContainsUsesRegexMatchIndex()
  {
    final ColumnIndexSelector selector = Mockito.mock(ColumnIndexSelector.class);
    final ColumnIndexSupplier supplier = Mockito.mock(ColumnIndexSupplier.class);
    final RegexMatchIndexes regexMatchIndexes = Mockito.mock(RegexMatchIndexes.class);
    final BitmapColumnIndex bitmapColumnIndex = Mockito.mock(BitmapColumnIndex.class);
    Mockito.when(selector.getIndexSupplier("dim")).thenReturn(supplier);
    Mockito.when(supplier.as(RegexMatchIndexes.class)).thenReturn(regexMatchIndexes);
    Mockito.when(regexMatchIndexes.forPattern(ArgumentMatchers.any(), ArgumentMatchers.any()))
           .thenReturn(bitmapColumnIndex);

    for (SearchQuerySpec spec : new SearchQuerySpec[]{
        new ContainsSearchQuerySpec("a", true),
        new InsensitiveContainsSearchQuerySpec("a")
    }) {
      Assertions.assertSame(
          bitmapColumnIndex,
          new SearchQueryDimFilter("dim", spec, null).toFilter().getBitmapColumnIndex(selector),
          spec.toString()
      );
    }

    new SearchQueryDimFilter(
        "dim",
        new ContainsSearchQuerySpec("a", true),
        new RegexDimExtractionFn(".*", false, null)
    ).toFilter().getBitmapColumnIndex(selector);
    Mockito.verify(regexMatchIndexes, Mockito.times(2)).forPattern(ArgumentMatchers.any(), ArgumentMatchers.any());
  }
}
