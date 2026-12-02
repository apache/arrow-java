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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.arrow.driver.jdbc.client.utils.FlightProxyDetector;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/** Tests that the OAuth token requests honor the proxy configuration. */
public class OAuthTokenProviderProxyTest {

  private static final String TOKEN_RESPONSE =
      "{\"access_token\":\"proxied-token\",\"token_type\":\"Bearer\",\"expires_in\":3600}";

  private HttpServer server;
  private final List<String> requests = new CopyOnWriteArrayList<>();
  private final List<String> proxyAuthorizations = new CopyOnWriteArrayList<>();

  @BeforeEach
  public void setUp() throws IOException {
    server = HttpServer.create(new InetSocketAddress(InetAddress.getLoopbackAddress(), 0), 0);
    server.createContext(
        "/",
        exchange -> {
          requests.add(exchange.getRequestMethod() + " " + exchange.getRequestURI());
          final String proxyAuthorization =
              exchange.getRequestHeaders().getFirst("Proxy-Authorization");
          if (proxyAuthorization != null) {
            proxyAuthorizations.add(proxyAuthorization);
          }
          exchange.getRequestBody().readAllBytes();
          final byte[] response = TOKEN_RESPONSE.getBytes(StandardCharsets.UTF_8);
          exchange.getResponseHeaders().add("Content-Type", "application/json");
          exchange.sendResponseHeaders(200, response.length);
          try (OutputStream out = exchange.getResponseBody()) {
            out.write(response);
          }
          exchange.close();
        });
    server.start();
  }

  @AfterEach
  public void tearDown() {
    server.stop(0);
  }

  private int serverPort() {
    return server.getAddress().getPort();
  }

  @Test
  public void testClientCredentialsTokenRequestThroughProxy() throws Exception {
    final OAuthTokenProvider provider =
        OAuthTokenProviders.clientCredentials()
            .tokenUri("http://oauth.invalid/token")
            .clientId("client")
            .clientSecret("secret")
            .proxyDetector(FlightProxyDetector.create("127.0.0.1", serverPort(), null, null, null))
            .build();

    assertEquals("proxied-token", provider.getValidToken());

    assertTrue(
        requests.stream().allMatch(r -> r.equals("POST http://oauth.invalid/token")),
        requests.toString());
  }

  @Test
  public void testTokenExchangeTokenRequestThroughProxy() throws Exception {
    final OAuthTokenProvider provider =
        OAuthTokenProviders.tokenExchange()
            .tokenUri("http://oauth.invalid/token")
            .subjectToken("subject")
            .subjectTokenType("urn:ietf:params:oauth:token-type:access_token")
            .proxyDetector(FlightProxyDetector.create("127.0.0.1", serverPort(), null, null, null))
            .build();

    assertEquals("proxied-token", provider.getValidToken());

    assertTrue(
        requests.stream().allMatch(r -> r.equals("POST http://oauth.invalid/token")),
        requests.toString());
  }

  @Test
  public void testProxyCredentialsAreNotSentInTokenRequests() throws Exception {
    final OAuthTokenProvider provider =
        OAuthTokenProviders.clientCredentials()
            .tokenUri("http://oauth.invalid/token")
            .clientId("client")
            .clientSecret("secret")
            .proxyDetector(
                FlightProxyDetector.create(
                    "127.0.0.1", serverPort(), "proxyUser", "proxyPassword", null))
            .build();

    assertEquals("proxied-token", provider.getValidToken());

    assertEquals(List.of("POST http://oauth.invalid/token"), requests);
    assertTrue(proxyAuthorizations.isEmpty(), proxyAuthorizations.toString());
  }

  @Test
  public void testTokenRequestToNonProxyHostIsDirect() throws Exception {
    // The proxy is unreachable, so the request only succeeds if it bypasses the proxy.
    final OAuthTokenProvider provider =
        OAuthTokenProviders.clientCredentials()
            .tokenUri(String.format("http://localhost:%d/token", serverPort()))
            .clientId("client")
            .clientSecret("secret")
            .proxyDetector(FlightProxyDetector.create("127.0.0.1", 1, null, null, "localhost"))
            .build();

    assertEquals("proxied-token", provider.getValidToken());

    assertEquals(List.of("POST /token"), requests);
  }
}
