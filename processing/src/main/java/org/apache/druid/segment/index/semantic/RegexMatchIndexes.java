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

package org.apache.druid.segment.index.semantic;

import org.apache.druid.segment.index.BitmapColumnIndex;

import javax.annotation.Nullable;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Construct a {@link BitmapColumnIndex} for rows whose value matches a regular expression.
 */
public interface RegexMatchIndexes
{
  /**
   * Returns an index of rows whose value matches {@code pattern} under {@link Matcher#find()}, or null if this column
   * cannot index this pattern, in which case the caller must match rows another way.
   * <p>
   * If non-null, {@code predicate} must accept exactly the values {@code pattern} matches, and may be used in place of
   * {@code pattern} to test single values. It is never called with null, and may be called after this method returns
   * and from several threads at once, so it must be thread-safe.
   * <p>
   * Null values never match and are reported as unknown.
   * <p>
   * Implementations may return an index that is a superset of the matching rows. Such an index must report
   * {@code isExact() = false} and {@code isInvertible() = false} from
   * {@link BitmapColumnIndex#getIndexCapabilities()}.
   */
  @Nullable
  BitmapColumnIndex forPattern(Pattern pattern, @Nullable Predicate<String> predicate);
}
