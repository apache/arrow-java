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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.util.Base64;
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
  private static final String PROXY_USER = "proxyUser";
  private static final String PROXY_PASSWORD = "proxyPassword";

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
          exchange.getRequestBody().readAllBytes();
          final byte[] response = TOKEN_RESPONSE.getBytes(StandardCharsets.UTF_8);
          final boolean proxyRequest = exchange.getRequestURI().isAbsolute();
          if (proxyRequest) {
            proxyAuthorizations.add(String.valueOf(proxyAuthorization));
          }
          if (proxyRequest && proxyAuthorization == null) {
            exchange.getResponseHeaders().add("Proxy-Authenticate", "Basic realm=\"test\"");
            exchange.sendResponseHeaders(407, -1);
          } else {
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, response.length);
            try (OutputStream out = exchange.getResponseBody()) {
              out.write(response);
            }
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

  private static String expectedProxyAuthorization() {
    return "Basic "
        + Base64.getEncoder()
            .encodeToString((PROXY_USER + ":" + PROXY_PASSWORD).getBytes(StandardCharsets.UTF_8));
  }

  @Test
  public void testClientCredentialsTokenRequestThroughProxy() throws Exception {
    final OAuthTokenProvider provider =
        OAuthTokenProviders.clientCredentials()
            .tokenUri("http://oauth.invalid/token")
            .clientId("client")
            .clientSecret("secret")
            .proxyDetector(
                FlightProxyDetector.create(
                    "127.0.0.1", serverPort(), PROXY_USER, PROXY_PASSWORD, null))
            .build();

    assertEquals("proxied-token", provider.getValidToken());

    assertTrue(
        requests.stream().allMatch(r -> r.equals("POST http://oauth.invalid/token")),
        requests.toString());
    assertTrue(
        proxyAuthorizations.contains(expectedProxyAuthorization()), proxyAuthorizations.toString());
  }

  @Test
  public void testTokenExchangeTokenRequestThroughProxy() throws Exception {
    final OAuthTokenProvider provider =
        OAuthTokenProviders.tokenExchange()
            .tokenUri("http://oauth.invalid/token")
            .subjectToken("subject")
            .subjectTokenType("urn:ietf:params:oauth:token-type:access_token")
            .proxyDetector(
                FlightProxyDetector.create(
                    "127.0.0.1", serverPort(), PROXY_USER, PROXY_PASSWORD, null))
            .build();

    assertEquals("proxied-token", provider.getValidToken());

    assertTrue(
        requests.stream().allMatch(r -> r.equals("POST http://oauth.invalid/token")),
        requests.toString());
    assertTrue(
        proxyAuthorizations.contains(expectedProxyAuthorization()), proxyAuthorizations.toString());
  }

  @Test
  public void testHttpsTokenRequestSendsProxyCredentialsInConnect() throws Exception {
    final List<String> connectRequests = new CopyOnWriteArrayList<>();
    try (ServerSocket proxy = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
      final Thread proxyThread =
          new Thread(
              () -> {
                try (Socket socket = proxy.accept()) {
                  final BufferedReader reader =
                      new BufferedReader(
                          new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
                  final StringBuilder request = new StringBuilder();
                  String line;
                  while ((line = reader.readLine()) != null && !line.isEmpty()) {
                    request.append(line).append('\n');
                  }
                  connectRequests.add(request.toString());
                  socket
                      .getOutputStream()
                      .write(
                          "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n"
                              .getBytes(StandardCharsets.UTF_8));
                } catch (IOException e) {
                  // The test asserts on the recorded requests.
                }
              });
      proxyThread.setDaemon(true);
      proxyThread.start();

      final OAuthTokenProvider provider =
          OAuthTokenProviders.clientCredentials()
              .tokenUri("https://oauth.invalid:9031/token")
              .clientId("client")
              .clientSecret("secret")
              .proxyDetector(
                  FlightProxyDetector.create(
                      "127.0.0.1", proxy.getLocalPort(), PROXY_USER, PROXY_PASSWORD, null))
              .build();

      assertThrows(SQLException.class, provider::getValidToken);
      proxyThread.join(5000);
    }

    assertEquals(1, connectRequests.size(), connectRequests.toString());
    final String connect = connectRequests.get(0);
    assertTrue(connect.startsWith("CONNECT oauth.invalid:9031 "), connect);
    assertTrue(connect.contains("Proxy-Authorization: " + expectedProxyAuthorization()), connect);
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
    assertTrue(proxyAuthorizations.isEmpty());
  }
}
