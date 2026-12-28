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

import com.nimbusds.oauth2.sdk.ParseException;
import com.nimbusds.oauth2.sdk.Scope;
import com.nimbusds.oauth2.sdk.TokenErrorResponse;
import com.nimbusds.oauth2.sdk.TokenRequest;
import com.nimbusds.oauth2.sdk.TokenResponse;
import com.nimbusds.oauth2.sdk.auth.ClientAuthentication;
import com.nimbusds.oauth2.sdk.token.AccessToken;
import java.io.IOException;
import java.net.URI;
import java.sql.SQLException;
import java.time.Instant;
import java.util.regex.Pattern;
import org.apache.arrow.util.VisibleForTesting;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * Abstract base class for OAuth token providers that handles token caching, refresh logic, and
 * common request/response handling.
 */
public abstract class AbstractOAuthTokenProvider implements OAuthTokenProvider {
  /**
   * Matches an address in 127.0.0.0/8, so a host named "127.0.0.1.example.com" does not pass for
   * one.
   */
  private static final Pattern IPV4_LOOPBACK =
      Pattern.compile("127(\\.(25[0-5]|2[0-4][0-9]|1[0-9][0-9]|[1-9]?[0-9])){3}");

  protected static final int EXPIRATION_BUFFER_SECONDS = 30;
  protected static final int DEFAULT_EXPIRATION_SECONDS = 3600;

  private final Object tokenLock = new Object();
  private volatile @Nullable TokenInfo cachedToken;

  @VisibleForTesting URI tokenUri;

  @VisibleForTesting @Nullable ClientAuthentication clientAuth;

  @VisibleForTesting @Nullable Scope scope;

  @Override
  public String getValidToken() throws SQLException {
    TokenInfo token = cachedToken;
    if (token != null && !token.isExpired(EXPIRATION_BUFFER_SECONDS)) {
      return token.getAccessToken();
    }

    synchronized (tokenLock) {
      token = cachedToken;
      if (token != null && !token.isExpired(EXPIRATION_BUFFER_SECONDS)) {
        return token.getAccessToken();
      }
      cachedToken = fetchNewToken();
      return cachedToken.getAccessToken();
    }
  }

  /**
   * Fetches a new token from the authorization server. This method handles the common
   * request/response logic while delegating flow-specific request building to subclasses.
   *
   * @return the new token information
   * @throws SQLException if token cannot be obtained
   */
  protected TokenInfo fetchNewToken() throws SQLException {
    try {
      TokenRequest request = buildTokenRequest();
      checkTokenEndpointIsSecure(request.getEndpointURI());
      TokenResponse response = TokenResponse.parse(request.toHTTPRequest().send());

      if (!response.indicatesSuccess()) {
        TokenErrorResponse errorResponse = response.toErrorResponse();
        String errorMsg =
            String.format(
                "OAuth request failed: %s - %s",
                errorResponse.getErrorObject().getCode(),
                errorResponse.getErrorObject().getDescription());
        throw new SQLException(errorMsg);
      }

      AccessToken accessToken = response.toSuccessResponse().getTokens().getAccessToken();
      long expiresIn =
          accessToken.getLifetime() > 0 ? accessToken.getLifetime() : DEFAULT_EXPIRATION_SECONDS;
      Instant expiresAt = Instant.now().plusSeconds(expiresIn);

      return new TokenInfo(accessToken.getValue(), expiresAt);
    } catch (ParseException e) {
      throw new SQLException("Failed to parse OAuth token response", e);
    } catch (IOException e) {
      throw new SQLException("Failed to send OAuth token request", e);
    }
  }

  /**
   * Rejects a token endpoint that is not reached over TLS, as RFC 6749 Section 3.2 requires. A
   * loopback endpoint is allowed, since nothing leaves the machine.
   *
   * @param tokenUri the endpoint of the request about to be sent
   * @throws SQLException if the endpoint would carry the credentials in cleartext
   */
  private static void checkTokenEndpointIsSecure(URI tokenUri) throws SQLException {
    final String scheme = tokenUri.getScheme();
    if ("https".equalsIgnoreCase(scheme)) {
      return;
    }
    if ("http".equalsIgnoreCase(scheme) && isLoopbackHost(tokenUri.getHost())) {
      return;
    }
    throw new SQLException(
        "OAuth token endpoint must use https, or http on a loopback host: " + tokenUri);
  }

  private static boolean isLoopbackHost(final @Nullable String host) {
    if (host == null) {
      return false;
    }
    // URI.getHost keeps the brackets around an IPv6 literal.
    final String bare =
        host.length() > 1 && host.charAt(0) == '[' && host.charAt(host.length() - 1) == ']'
            ? host.substring(1, host.length() - 1)
            : host;
    return bare.equalsIgnoreCase("localhost")
        || bare.equals("::1")
        || bare.equals("0:0:0:0:0:0:0:1")
        || IPV4_LOOPBACK.matcher(bare).matches();
  }

  /**
   * Builds the flow-specific token request.
   *
   * @return the token request to send to the authorization server
   */
  protected abstract TokenRequest buildTokenRequest();
}
