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
package org.apache.arrow.driver.jdbc;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Base64;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import org.apache.arrow.driver.jdbc.authentication.UserPasswordAuthentication;
import org.apache.arrow.driver.jdbc.utils.MockFlightSqlProducer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

/**
 * Tests the proxy connection properties. The proxy is a minimal HTTP CONNECT server that records
 * the requests it receives, so the tests can check which connections went through it.
 */
public class ConnectionProxyTest {

  private static final String HOST = "localhost";
  private static final String PROXY_HOST = "127.0.0.1";
  private static final String USER = "user1";
  private static final String PASSWORD = "pass1";

  private static BufferAllocator allocator;
  private static FlightServer server;

  private ConnectProxyServer proxy;

  @BeforeAll
  public static void setUpServer() throws Exception {
    DriverManager.registerDriver(new ArrowFlightJdbcDriver());
    allocator = new RootAllocator(Long.MAX_VALUE);
    server =
        FlightServer.builder(
                allocator, Location.forGrpcInsecure(HOST, 0), new MockFlightSqlProducer())
            .headerAuthenticator(
                new UserPasswordAuthentication.Builder()
                    .user(USER, PASSWORD)
                    .build()
                    .authenticate())
            .build()
            .start();
  }

  @AfterAll
  public static void tearDownServer() throws Exception {
    server.close();
    allocator.close();
  }

  @BeforeEach
  public void setUp() throws Exception {
    proxy = new ConnectProxyServer();
  }

  @AfterEach
  public void tearDown() throws Exception {
    proxy.close();
  }

  private static String url(final String proxyParameters) {
    return String.format(
        "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false&user=%s&password=%s%s",
        HOST, server.getPort(), USER, PASSWORD, proxyParameters);
  }

  private String proxyParameters() {
    return String.format("&useProxy=true&proxyHost=%s&proxyPort=%d", PROXY_HOST, proxy.getPort());
  }

  private static void connect(final String url) throws SQLException {
    try (Connection connection = DriverManager.getConnection(url)) {
      assertTrue(connection.isValid(0));
    }
  }

  @Test
  public void testConnectionThroughProxy() throws Exception {
    connect(url(proxyParameters()));

    assertFalse(proxy.requests.isEmpty());
    for (final String request : proxy.requests) {
      assertTrue(request.startsWith("CONNECT "), request);
      assertTrue(request.contains(":" + server.getPort() + " "), request);
    }
  }

  @Test
  public void testProxyIsNotUsedByDefault() throws Exception {
    // The proxy properties are ignored unless useProxy is enabled.
    connect(url(String.format("&proxyHost=%s&proxyPort=%d", PROXY_HOST, proxy.getPort())));

    assertTrue(proxy.requests.isEmpty());
  }

  @Test
  public void testNonProxyHostsConnectDirectly() throws Exception {
    connect(url(proxyParameters() + "&nonProxyHosts=" + HOST));

    assertTrue(proxy.requests.isEmpty());
  }

  @Test
  public void testNonProxyHostsDoNotMatchOtherHosts() throws Exception {
    connect(url(proxyParameters() + "&nonProxyHosts=*.internal%7Cother.example.com"));

    assertFalse(proxy.requests.isEmpty());
  }

  @Test
  public void testAllHostsConnectDirectly() throws Exception {
    // Without a proxy host, "*" disables the proxy for every host.
    connect(url("&useProxy=true&nonProxyHosts=*"));

    assertTrue(proxy.requests.isEmpty());
  }

  @Test
  public void testProxyCredentialsAreSent() throws Exception {
    connect(url(proxyParameters() + "&proxyUser=proxy-user&proxyPassword=proxy-secret"));

    final String expected =
        "Basic "
            + Base64.getEncoder()
                .encodeToString("proxy-user:proxy-secret".getBytes(StandardCharsets.UTF_8));
    assertFalse(proxy.authorizations.isEmpty());
    assertEquals(expected, proxy.authorizations.get(0));
  }

  @Test
  public void testNoCredentialsAreSentWithoutProxyUser() throws Exception {
    connect(url(proxyParameters()));

    assertTrue(proxy.authorizations.isEmpty());
  }

  @Test
  public void testProxyInProperties() throws Exception {
    final java.util.Properties properties = new java.util.Properties();
    properties.setProperty("useProxy", "true");
    properties.setProperty("proxyHost", PROXY_HOST);
    properties.setProperty("proxyPort", String.valueOf(proxy.getPort()));

    try (Connection connection = DriverManager.getConnection(url(""), properties)) {
      assertTrue(connection.isValid(0));
    }

    assertFalse(proxy.requests.isEmpty());
  }

  @Test
  public void testUnreachableProxyFailsConnection() throws Exception {
    final int unusedPort;
    try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getByName(PROXY_HOST))) {
      unusedPort = socket.getLocalPort();
    }

    // The connection would succeed if the proxy were bypassed.
    assertThrows(
        SQLException.class,
        () ->
            connect(
                url(
                    String.format(
                        "&useProxy=true&proxyHost=%s&proxyPort=%d", PROXY_HOST, unusedPort))));
  }

  @Test
  public void testInvalidProxyPortFailsConnection() {
    assertThrows(
        SQLException.class,
        () -> connect(url("&useProxy=true&proxyHost=" + PROXY_HOST + "&proxyPort=not-a-port")));
  }

  @Test
  public void testMissingProxyHostFailsConnection() {
    assertThrows(SQLException.class, () -> connect(url("&useProxy=true")));
  }

  /** A minimal HTTP CONNECT proxy that records the requests and credentials it receives. */
  private static final class ConnectProxyServer implements AutoCloseable {
    final List<String> requests = new CopyOnWriteArrayList<>();
    final List<String> authorizations = new CopyOnWriteArrayList<>();
    private final List<Socket> sockets = new CopyOnWriteArrayList<>();
    private final ServerSocket serverSocket;

    ConnectProxyServer() throws IOException {
      serverSocket = new ServerSocket(0, 50, InetAddress.getByName(PROXY_HOST));
      startThread(
          () -> {
            while (!serverSocket.isClosed()) {
              final Socket client = serverSocket.accept();
              sockets.add(client);
              startThread(() -> handle(client));
            }
          });
    }

    int getPort() {
      return serverSocket.getLocalPort();
    }

    private void handle(final Socket client) throws IOException {
      final InputStream in = client.getInputStream();
      final String requestLine = readLine(in);
      String line = readLine(in);
      while (line != null && !line.isEmpty()) {
        if (line.toLowerCase(java.util.Locale.ROOT).startsWith("proxy-authorization:")) {
          authorizations.add(line.substring(line.indexOf(':') + 1).trim());
        }
        line = readLine(in);
      }
      requests.add(requestLine);

      // CONNECT host:port HTTP/1.1
      final String authority = requestLine.split(" ")[1];
      final int separator = authority.lastIndexOf(':');
      final Socket target =
          new Socket(
              authority.substring(0, separator),
              Integer.parseInt(authority.substring(separator + 1)));
      sockets.add(target);

      final OutputStream out = client.getOutputStream();
      out.write("HTTP/1.1 200 Connection established\r\n\r\n".getBytes(StandardCharsets.US_ASCII));
      out.flush();

      startThread(() -> pipe(target, client));
      pipe(client, target);
    }

    private static void pipe(final Socket from, final Socket to) throws IOException {
      final byte[] buffer = new byte[8192];
      final InputStream in = from.getInputStream();
      final OutputStream out = to.getOutputStream();
      try {
        int read;
        while ((read = in.read(buffer)) != -1) {
          out.write(buffer, 0, read);
          out.flush();
        }
      } finally {
        from.close();
        to.close();
      }
    }

    /** Reads a line byte by byte, so no data after the headers is consumed. */
    private static String readLine(final InputStream in) throws IOException {
      final ByteArrayOutputStream line = new ByteArrayOutputStream();
      int b;
      while ((b = in.read()) != -1 && b != '\n') {
        if (b != '\r') {
          line.write(b);
        }
      }
      return b == -1 && line.size() == 0 ? null : line.toString("US-ASCII");
    }

    private interface ThrowingRunnable {
      void run() throws Exception;
    }

    private static void startThread(final ThrowingRunnable runnable) {
      final Thread thread =
          new Thread(
              () -> {
                try {
                  runnable.run();
                } catch (Exception e) {
                  // The sockets are closed when the test ends or the peer disconnects.
                }
              });
      thread.setDaemon(true);
      thread.start();
    }

    @Override
    public void close() throws IOException {
      serverSocket.close();
      for (final Socket socket : sockets) {
        socket.close();
      }
    }
  }
}
