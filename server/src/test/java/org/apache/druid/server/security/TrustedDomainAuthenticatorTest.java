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

package org.apache.druid.server.security;

import org.easymock.EasyMock;
import org.junit.jupiter.api.Test;

import javax.servlet.Filter;
import javax.servlet.FilterChain;
import javax.servlet.ServletException;
import javax.servlet.http.HttpServletRequest;
import javax.servlet.http.HttpServletResponse;

import java.io.IOException;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

public class TrustedDomainAuthenticatorTest
{

  @Test
  public void testTrustedHost() throws IOException, ServletException
  {
    Authenticator authenticator = new TrustedDomainAuthenticator(
        "test-authenticator",
        "test.com",
        false,
        "my-auth",
        "myUser"
    );
    HttpServletRequest req = EasyMock.createMock(HttpServletRequest.class);
    EasyMock.expect(req.getRemoteAddr()).andReturn("serverA.test.com");
    req.setAttribute(
        AuthConfig.DRUID_AUTHENTICATION_RESULT,
        new AuthenticationResult("myUser", "my-auth", "test-authenticator", null)
    );
    EasyMock.expectLastCall().times(1);
    EasyMock.replay(req);

    HttpServletResponse resp = EasyMock.createMock(HttpServletResponse.class);
    EasyMock.replay(resp);

    FilterChain filterChain = EasyMock.createMock(FilterChain.class);
    filterChain.doFilter(req, resp);
    EasyMock.expectLastCall().times(1);
    EasyMock.replay(filterChain);

    Filter authenticatorFilter = authenticator.getFilter();
    authenticatorFilter.doFilter(req, resp, filterChain);

    EasyMock.verify(req, resp, filterChain);
  }

  @Test
  public void testNonTrustedHost() throws IOException, ServletException
  {
    Authenticator authenticator = new TrustedDomainAuthenticator(
        "test-authenticator",
        "test.com",
        false,
        "my-auth",
        "myUser"
    );
    HttpServletRequest req = EasyMock.createMock(HttpServletRequest.class);
    EasyMock.expect(req.getRemoteAddr()).andReturn("serverA.test2.com");
    EasyMock.replay(req);

    HttpServletResponse resp = EasyMock.createMock(HttpServletResponse.class);
    EasyMock.replay(resp);

    FilterChain filterChain = EasyMock.createMock(FilterChain.class);
    filterChain.doFilter(req, resp);
    EasyMock.expectLastCall().times(1);
    EasyMock.replay(filterChain);

    Filter authenticatorFilter = authenticator.getFilter();
    authenticatorFilter.doFilter(req, resp, filterChain);

    EasyMock.verify(req, resp, filterChain);
  }

  @Test
  public void testForwardedForTrustedHost() throws IOException, ServletException
  {
    Authenticator authenticator = new TrustedDomainAuthenticator(
        "test-authenticator",
        "test.com",
        true,
        "my-auth",
        "myUser"
    );
    HttpServletRequest req = EasyMock.createMock(HttpServletRequest.class);
    EasyMock.expect(req.getRemoteAddr()).andReturn("serverA.test2.com");
    EasyMock.expect(req.getHeaders("X-Forwarded-For")).andReturn(Collections.enumeration(List.of("serverA.test.com")));
    req.setAttribute(
        AuthConfig.DRUID_AUTHENTICATION_RESULT,
        new AuthenticationResult("myUser", "my-auth", "test-authenticator", null)
    );
    EasyMock.expectLastCall().times(1);
    EasyMock.replay(req);

    HttpServletResponse resp = EasyMock.createMock(HttpServletResponse.class);
    EasyMock.replay(resp);

    FilterChain filterChain = EasyMock.createMock(FilterChain.class);
    filterChain.doFilter(req, resp);
    EasyMock.expectLastCall().times(1);
    EasyMock.replay(filterChain);

    Filter authenticatorFilter = authenticator.getFilter();
    authenticatorFilter.doFilter(req, resp, filterChain);

    EasyMock.verify(req, resp, filterChain);
  }

  @Test
  public void testForwardedForTrustedHostMultiProxy() throws IOException, ServletException
  {
    // The rightmost entry is the one appended by the proxy closest to Druid; that is the one evaluated.
    Authenticator authenticator = new TrustedDomainAuthenticator(
        "test-authenticator",
        "test.com",
        true,
        "my-auth",
        "myUser"
    );
    HttpServletRequest req = EasyMock.createMock(HttpServletRequest.class);
    EasyMock.expect(req.getRemoteAddr()).andReturn("serverA.test2.com");
    EasyMock.expect(req.getHeaders("X-Forwarded-For"))
        .andReturn(Collections.enumeration(List.of("client.other.com, proxy-1.other.com, proxy-2.test.com")));
    req.setAttribute(
        AuthConfig.DRUID_AUTHENTICATION_RESULT,
        new AuthenticationResult("myUser", "my-auth", "test-authenticator", null)
    );
    EasyMock.expectLastCall().times(1);
    EasyMock.replay(req);

    HttpServletResponse resp = EasyMock.createMock(HttpServletResponse.class);
    EasyMock.replay(resp);

    FilterChain filterChain = EasyMock.createMock(FilterChain.class);
    filterChain.doFilter(req, resp);
    EasyMock.expectLastCall().times(1);
    EasyMock.replay(filterChain);

    Filter authenticatorFilter = authenticator.getFilter();
    authenticatorFilter.doFilter(req, resp, filterChain);

    EasyMock.verify(req, resp, filterChain);
  }

  @Test
  public void testForwardedForSpoofedLeftmostEntryIsIgnored() throws IOException, ServletException
  {
    // A client-supplied leftmost value must not be trusted when the proxy-appended entry is untrusted.
    assertNotAuthenticated("test.com", true, "serverA.test2.com", "evil.test.com, proxy-1.other.com");
  }

  @Test
  public void testForwardedForWhitespaceIsTrimmed() throws IOException, ServletException
  {
    assertAuthenticated("test.com", true, "serverA.test2.com", "client.other.com,  proxy.test.com ");
  }

  @Test
  public void testDomainMatchRequiresLabelBoundary() throws IOException, ServletException
  {
    assertNotAuthenticated("test.com", false, "nottest.com");
    assertNotAuthenticated("internal.example.com", false, "notinternal.example.com");
  }

  @Test
  public void testForwardedForDomainMatchRequiresLabelBoundary() throws IOException, ServletException
  {
    assertNotAuthenticated("test.com", true, "serverA.test2.com", "nottest.com");
  }

  @Test
  public void testExactDomainMatch() throws IOException, ServletException
  {
    assertAuthenticated("test.com", false, "test.com");
  }

  @Test
  public void testForwardedForTrailingEmptyEntryFallsBackToRemoteAddress() throws IOException, ServletException
  {
    // "evil.test.com," has an empty rightmost entry: it must not be read as "evil.test.com".
    assertNotAuthenticated("test.com", true, "serverA.test2.com", "evil.test.com,");
    assertAuthenticated("test.com", true, "serverA.test.com", "evil.other.com,");
  }

  @Test
  public void testForwardedForAllEmptyEntriesFallsBackToRemoteAddress() throws IOException, ServletException
  {
    assertNotAuthenticated("test.com", true, "serverA.test2.com", ",,");
    assertAuthenticated("test.com", true, "serverA.test.com", ",,");
  }

  @Test
  public void testForwardedForUsesLastOfMultipleHeaders() throws IOException, ServletException
  {
    // A proxy that adds its own header line (e.g. HAProxy "option forwardfor") puts it after the client's.
    assertNotAuthenticated("test.com", true, "serverA.test2.com", "spoofed.test.com", "client.other.com");
    assertAuthenticated("test.com", true, "serverA.test2.com", "spoofed.other.com", "client.other.com, proxy.test.com");
  }

  @Test
  public void testForwardedForNoHeaderFallsBackToRemoteAddress() throws IOException, ServletException
  {
    assertAuthenticated("test.com", true, "serverA.test.com");
    assertNotAuthenticated("test.com", true, "serverA.test2.com");
  }

  private static void assertAuthenticated(String domain, boolean useForwarded, String remoteAddr, String... xff)
      throws IOException, ServletException
  {
    runFilter(domain, useForwarded, remoteAddr, xff, true);
  }

  private static void assertNotAuthenticated(String domain, boolean useForwarded, String remoteAddr, String... xff)
      throws IOException, ServletException
  {
    runFilter(domain, useForwarded, remoteAddr, xff, false);
  }

  private static void runFilter(
      String domain,
      boolean useForwarded,
      String remoteAddr,
      String[] xff,
      boolean expectAuthenticated
  ) throws IOException, ServletException
  {
    Authenticator authenticator = new TrustedDomainAuthenticator("test-authenticator", domain, useForwarded, "my-auth", "myUser");
    HttpServletRequest req = EasyMock.createMock(HttpServletRequest.class);
    EasyMock.expect(req.getRemoteAddr()).andReturn(remoteAddr);
    if (useForwarded) {
      EasyMock.expect(req.getHeaders("X-Forwarded-For"))
          .andReturn(Collections.enumeration(xff == null ? List.<String>of() : Arrays.asList(xff)));
    }
    if (expectAuthenticated) {
      req.setAttribute(
          AuthConfig.DRUID_AUTHENTICATION_RESULT,
          new AuthenticationResult("myUser", "my-auth", "test-authenticator", null)
      );
      EasyMock.expectLastCall().times(1);
    }
    EasyMock.replay(req);

    HttpServletResponse resp = EasyMock.createMock(HttpServletResponse.class);
    EasyMock.replay(resp);

    FilterChain filterChain = EasyMock.createMock(FilterChain.class);
    filterChain.doFilter(req, resp);
    EasyMock.expectLastCall().times(1);
    EasyMock.replay(filterChain);

    authenticator.getFilter().doFilter(req, resp, filterChain);

    EasyMock.verify(req, resp, filterChain);
  }
}
