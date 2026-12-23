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

package org.apache.druid.security.authentication.validator;

import org.apache.druid.error.DruidException;
import org.apache.druid.java.util.common.StringUtils;
import org.apache.druid.metadata.DefaultPasswordProvider;
import org.apache.druid.security.basic.BasicAuthLDAPConfig;
import org.apache.druid.security.basic.BasicAuthUtils;
import org.apache.druid.security.basic.authentication.validator.LDAPCredentialsValidator;
import org.apache.druid.server.security.AuthenticationResult;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentMatchers;
import org.mockito.Mockito;

import javax.naming.Context;
import javax.naming.NamingEnumeration;
import javax.naming.NamingException;
import javax.naming.directory.Attribute;
import javax.naming.directory.BasicAttributes;
import javax.naming.directory.SearchControls;
import javax.naming.directory.SearchResult;
import javax.naming.ldap.LdapContext;
import javax.naming.spi.InitialContextFactory;
import java.util.Arrays;
import java.util.Collections;
import java.util.Hashtable;
import java.util.Iterator;
import java.util.List;
import java.util.Properties;

public class LDAPCredentialsValidatorTest
{
  private static final BasicAuthLDAPConfig LDAP_CONFIG = new BasicAuthLDAPConfig(
      "ldaps://my-ldap-url",
      "bindUser",
      new DefaultPasswordProvider("bindPassword"),
      "",
      "",
      "",
      BasicAuthUtils.DEFAULT_KEY_ITERATIONS,
      BasicAuthUtils.DEFAULT_CREDENTIAL_VERIFY_DURATION_SECONDS,
      BasicAuthUtils.DEFAULT_CREDENTIAL_MAX_DURATION_SECONDS,
      BasicAuthUtils.DEFAULT_CREDENTIAL_CACHE_SIZE);

  @Test
  public void testEncodeForLDAP_noSpecialChars()
  {
    String input = "user1";
    String encoded = LDAPCredentialsValidator.encodeForLDAP(input, true);
    Assertions.assertEquals(input, encoded);
  }

  @Test
  public void testEncodeForLDAP_specialChars()
  {
    String input = "user1\\*()\0/user1";
    String encodedWildcardTrue = LDAPCredentialsValidator.encodeForLDAP(input, true);
    String encodedWildcardFalse = LDAPCredentialsValidator.encodeForLDAP(input, false);
    String expectedWildcardTrue = "user1\\5c\\2a\\28\\29\\00\\2fuser1";
    String expectedWildcardFalse = "user1\\5c*\\28\\29\\00\\2fuser1";
    Assertions.assertEquals(expectedWildcardTrue, encodedWildcardTrue);
    Assertions.assertEquals(expectedWildcardFalse, encodedWildcardFalse);
  }

  /**
   * This doesn't test password validation.
   */
  @Test
  public void testValidateCredentials()
  {
    Properties properties = new Properties();
    properties.setProperty(Context.INITIAL_CONTEXT_FACTORY, MockContextFactory.class.getName());
    LDAPCredentialsValidator validator = new LDAPCredentialsValidator(
        LDAP_CONFIG,
        new LDAPCredentialsValidator.LruBlockCache(
            3600,
            3600,
            100
        ),
        properties
    );
    validator.validateCredentials("ldap", "ldap", "validUser", "password".toCharArray());
    validator.validateCredentials("ldap", "ldap", "validUser", "password".toCharArray());
  }

  private static final BasicAuthLDAPConfig LDAP_CONFIG_WITH_GROUP_SEARCH = new BasicAuthLDAPConfig(
      "ldaps://my-ldap-url",
      "bindUser",
      new DefaultPasswordProvider("bindPassword"),
      "",
      "",
      "",
      BasicAuthUtils.DEFAULT_KEY_ITERATIONS,
      BasicAuthUtils.DEFAULT_CREDENTIAL_VERIFY_DURATION_SECONDS,
      BasicAuthUtils.DEFAULT_CREDENTIAL_MAX_DURATION_SECONDS,
      BasicAuthUtils.DEFAULT_CREDENTIAL_CACHE_SIZE,
      "ou=Groups,dc=example,dc=org",
      "(uniqueMember=%s)"
  );

  @Test
  public void testValidateCredentialsWithGroupSearch()
  {
    Properties properties = new Properties();
    properties.setProperty(Context.INITIAL_CONTEXT_FACTORY, MockGroupSearchContextFactory.class.getName());
    LDAPCredentialsValidator validator = new LDAPCredentialsValidator(
        LDAP_CONFIG_WITH_GROUP_SEARCH,
        new LDAPCredentialsValidator.LruBlockCache(
            3600,
            3600,
            100
        ),
        properties
    );
    final AuthenticationResult result =
        validator.validateCredentials("ldap", "ldap", "validUser", "password".toCharArray());
    Assertions.assertNotNull(result);
    Assertions.assertNotNull(result.getContext());

    final Object searchResultObj = result.getContext().get(BasicAuthUtils.SEARCH_RESULT_CONTEXT_KEY);
    Assertions.assertNotNull(searchResultObj);
    Assertions.assertInstanceOf(SearchResult.class, searchResultObj);

    final SearchResult sr = (SearchResult) searchResultObj;
    final Attribute memberOf = sr.getAttributes().get("memberOf");
    Assertions.assertNotNull(memberOf, "memberOf should be populated by reverse group search");
    Assertions.assertEquals(2, memberOf.size());
  }

  @Test
  public void testGroupSearchWithoutUserDnPlaceholderIsRejected()
  {
    // Filters without an unescaped %s, including escaped sequences that String.format emits literally
    final List<String> invalidFilters = Arrays.asList(
        "(uniqueMember=*)",
        "(uniqueMember=%%s*)",
        "(uniqueMember=%%%%s)",
        "(uniqueMember=%d)"
    );
    for (String groupSearch : invalidFilters) {
      final DruidException e = Assertions.assertThrows(
          DruidException.class,
          () -> configWithGroupSearch(groupSearch),
          groupSearch
      );
      Assertions.assertEquals(DruidException.Category.INVALID_INPUT, e.getCategory());
      Assertions.assertEquals(
          StringUtils.format("groupSearch filter[%s] must contain the placeholder[%%s] for the user DN.", groupSearch),
          e.getMessage()
      );
    }
  }

  @Test
  public void testGroupSearchWithUserDnPlaceholderIsAccepted()
  {
    final List<String> validFilters = Arrays.asList(
        "(uniqueMember=%s)",
        "(member=%s)",
        "(&(uniqueMember=%s)(cn=%%s))",
        "(uniqueMember=%%%s)"
    );
    for (String groupSearch : validFilters) {
      Assertions.assertEquals(groupSearch, configWithGroupSearch(groupSearch).getGroupSearch());
    }
  }

  private static BasicAuthLDAPConfig configWithGroupSearch(String groupSearch)
  {
    return new BasicAuthLDAPConfig(
        "ldaps://my-ldap-url",
        "bindUser",
        new DefaultPasswordProvider("bindPassword"),
        "",
        "",
        "",
        BasicAuthUtils.DEFAULT_KEY_ITERATIONS,
        BasicAuthUtils.DEFAULT_CREDENTIAL_VERIFY_DURATION_SECONDS,
        BasicAuthUtils.DEFAULT_CREDENTIAL_MAX_DURATION_SECONDS,
        BasicAuthUtils.DEFAULT_CREDENTIAL_CACHE_SIZE,
        "ou=Groups,dc=example,dc=org",
        groupSearch
    );
  }

  public static class MockGroupSearchContextFactory implements InitialContextFactory
  {
    @SuppressWarnings("BanJNDI")
    @Override
    public Context getInitialContext(Hashtable<?, ?> environment) throws NamingException
    {
      final LdapContext context = Mockito.mock(LdapContext.class);

      // User search result with no memberOf attribute
      final String encodedUsername = LDAPCredentialsValidator.encodeForLDAP("validUser", true);
      final BasicAttributes userAttrs = new BasicAttributes(true);
      userAttrs.put("uid", "validUser");
      final SearchResult userResult = new SearchResult(
          "uid=validUser,ou=Users,dc=example,dc=org",
          null,
          userAttrs
      );
      userResult.setNameInNamespace("uid=validUser,ou=Users,dc=example,dc=org");
      final Iterator<SearchResult> userResults = Collections.singletonList(userResult).iterator();

      Mockito.when(
          context.search(
              ArgumentMatchers.eq(LDAP_CONFIG_WITH_GROUP_SEARCH.getBaseDn()),
              ArgumentMatchers.eq(StringUtils.format(LDAP_CONFIG_WITH_GROUP_SEARCH.getUserSearch(), encodedUsername)),
              ArgumentMatchers.any(SearchControls.class))
      ).thenReturn(makeNamingEnum(userResults));

      final SearchResult group1 = new SearchResult("cn=admins,ou=Groups,dc=example,dc=org", null, new BasicAttributes(true));
      group1.setNameInNamespace("cn=admins,ou=Groups,dc=example,dc=org");
      final SearchResult group2 = new SearchResult("cn=developers,ou=Groups,dc=example,dc=org", null, new BasicAttributes(true));
      group2.setNameInNamespace("cn=developers,ou=Groups,dc=example,dc=org");
      final List<SearchResult> groupList = Arrays.asList(group1, group2);
      final Iterator<SearchResult> groupResults = groupList.iterator();

      final String escapedDn = LDAPCredentialsValidator.encodeForLDAP("uid=validUser,ou=Users,dc=example,dc=org", true);
      Mockito.when(
          context.search(
              ArgumentMatchers.eq(LDAP_CONFIG_WITH_GROUP_SEARCH.getGroupBaseDn()),
              ArgumentMatchers.eq(StringUtils.format(LDAP_CONFIG_WITH_GROUP_SEARCH.getGroupSearch(), escapedDn)),
              ArgumentMatchers.any(SearchControls.class))
      ).thenReturn(makeNamingEnum(groupResults));

      return context;
    }
  }

  private static NamingEnumeration<SearchResult> makeNamingEnum(final Iterator<SearchResult> iter)
  {
    return new NamingEnumeration<SearchResult>()
    {
      @Override
      public SearchResult next()
      {
        return iter.next();
      }

      @Override
      public boolean hasMore()
      {
        return iter.hasNext();
      }

      @Override
      public void close()
      {
      }

      @Override
      public boolean hasMoreElements()
      {
        return iter.hasNext();
      }

      @Override
      public SearchResult nextElement()
      {
        return iter.next();
      }
    };
  }

  public static class MockContextFactory implements InitialContextFactory
  {
    @SuppressWarnings("BanJNDI")
    @Override
    public Context getInitialContext(Hashtable<?, ?> environment) throws NamingException
    {
      final LdapContext context = Mockito.mock(LdapContext.class);

      final String encodedUsername = LDAPCredentialsValidator.encodeForLDAP("validUser", true);
      final SearchResult result = Mockito.mock(SearchResult.class);
      Mockito.when(result.getNameInNamespace()).thenReturn("uid=user,ou=Users,dc=example,dc=org");
      final Iterator<SearchResult> results = Collections.singletonList(result).iterator();

      Mockito.when(
          context.search(
              ArgumentMatchers.eq(LDAP_CONFIG.getBaseDn()),
              ArgumentMatchers.eq(StringUtils.format(LDAP_CONFIG.getUserSearch(), encodedUsername)),
              ArgumentMatchers.any(SearchControls.class))
      ).thenReturn(makeNamingEnum(results));

      return context;
    }
  }


}
