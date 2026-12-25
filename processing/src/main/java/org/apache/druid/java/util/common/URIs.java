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

package org.apache.druid.java.util.common;

import com.google.common.base.Preconditions;

import java.net.MalformedURLException;
import java.net.URI;
import java.net.URL;
import java.util.regex.Pattern;

public final class URIs
{
  private static final Pattern SCHEME = Pattern.compile("^[a-zA-Z][a-zA-Z0-9+.-]*://");

  public static URI parse(String strUri, String defaultScheme)
  {
    Preconditions.checkNotNull(strUri, "strUri");
    Preconditions.checkNotNull(defaultScheme, "defaultScheme");
    if (!SCHEME.matcher(strUri).find()) {
      return URI.create(StringUtils.format("%s://%s", defaultScheme, strUri));
    } else {
      return URI.create(strUri);
    }
  }

  /**
   * Converts a string to a {@link URL}. This is the replacement for the deprecated {@code new URL(String)}
   * constructor: it reports every malformed input as a {@link MalformedURLException}, whereas
   * {@code URI.create(value).toURL()} throws an unchecked {@link IllegalArgumentException} for a string that is
   * not a valid URI.
   *
   * @throws MalformedURLException if the string is not a valid URI or cannot be converted to a URL. The cause is an
   *                               {@link IllegalArgumentException} when the string is not a valid URI.
   */
  public static URL toURL(final String value) throws MalformedURLException
  {
    try {
      return URI.create(value).toURL();
    }
    catch (IllegalArgumentException e) {
      final MalformedURLException exception = new MalformedURLException("Invalid URL [" + value + "]");
      exception.initCause(e);
      throw exception;
    }
  }

  private URIs()
  {
  }
}
