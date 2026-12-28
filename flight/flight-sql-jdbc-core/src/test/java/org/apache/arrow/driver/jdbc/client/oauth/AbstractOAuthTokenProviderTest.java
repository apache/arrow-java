/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.arrow.driver.jdbc.client.oauth;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for {@link AbstractOAuthTokenProvider}. */
public class AbstractOAuthTokenProviderTest {

  private static final String CLIENT_ID = "test-client-id";
  private static final String CLIENT_SECRET = "test-client-secret";

  @ParameterizedTest
  @ValueSource(
      strings = {
        "http://auth.example.com/token",
        "http://auth.example.com:8080/token",
        "HTTP://auth.example.com/token",
        "http://localhost.example.com/token",
        "http://127.0.0.1.example.com/token"
      })
  public void testClientCredentialsRejectsCleartextTokenEndpoint(String tokenUri) {
    OAuthTokenProvider provider =
        OAuthTokenProviders.clientCredentials()
            .tokenUri(tokenUri)
            .clientId(CLIENT_ID)
            .clientSecret(CLIENT_SECRET)
            .build();

    SQLException exception = assertThrows(SQLException.class, provider::getValidToken);
    assertTrue(exception.getMessage().contains("must use https"), exception.getMessage());
  }

  @Test
  public void testTokenExchangeRejectsCleartextTokenEndpoint() {
    OAuthTokenProvider provider =
        OAuthTokenProviders.tokenExchange()
            .tokenUri("http://auth.example.com/token")
            .subjectToken("subject-token-value")
            .subjectTokenType("urn:ietf:params:oauth:token-type:access_token")
            .build();

    SQLException exception = assertThrows(SQLException.class, provider::getValidToken);
    assertTrue(exception.getMessage().contains("must use https"), exception.getMessage());
  }

  @ParameterizedTest
  @ValueSource(strings = {"http://localhost:1/token", "http://127.0.0.1:1/token"})
  public void testLoopbackTokenEndpointIsAllowed(String tokenUri) {
    OAuthTokenProvider provider =
        OAuthTokenProviders.clientCredentials()
            .tokenUri(tokenUri)
            .clientId(CLIENT_ID)
            .clientSecret(CLIENT_SECRET)
            .build();

    // Nothing is listening on port 1, so the request fails to send rather than being refused
    // for its scheme.
    SQLException exception = assertThrows(SQLException.class, provider::getValidToken);
    assertFalse(exception.getMessage().contains("must use https"), exception.getMessage());
  }
}
