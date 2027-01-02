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
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Attributes;
import io.grpc.MethodDescriptor;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerTransportFilter;
import java.io.IOException;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.arrow.driver.jdbc.authentication.UserPasswordAuthentication;
import org.apache.arrow.driver.jdbc.utils.MockFlightSqlProducer;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.auth2.CallHeaderAuthenticator;
import org.apache.arrow.flight.impl.FlightServiceGrpc;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.parallel.ResourceLock;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

/** Tests for {@link ArrowFlightJdbcDataSource}. */
public class ArrowFlightJdbcDataSourceTest {

  @RegisterExtension public static final FlightServerTestExtension FLIGHT_SERVER_TEST_EXTENSION;
  private static final MockFlightSqlProducer PRODUCER = new MockFlightSqlProducer();

  static {
    UserPasswordAuthentication authentication =
        new UserPasswordAuthentication.Builder()
            .user("user1", "pass1")
            .user("user2", "pass2")
            .build();

    FLIGHT_SERVER_TEST_EXTENSION =
        new FlightServerTestExtension.Builder()
            .authentication(authentication)
            .producer(PRODUCER)
            .build();
  }

  @FunctionalInterface
  private interface ConnectionAction {
    void connect(ArrowFlightJdbcDataSource dataSource) throws SQLException;
  }

  private static Properties baseProperties(final int port) {
    final Properties properties = new Properties();
    properties.put("host", "localhost");
    properties.put("port", port);
    properties.put("useEncryption", false);
    return properties;
  }

  private static Server startStalledLoginServer(
      final MethodDescriptor<?, ?> loginMethod,
      final CountDownLatch loginRpcStarted,
      final CountDownLatch loginRpcCancelled,
      final CountDownLatch transportClosed)
      throws IOException {
    return ServerBuilder.forPort(0)
        .addTransportFilter(
            new ServerTransportFilter() {
              @Override
              public void transportTerminated(Attributes transportAttributes) {
                transportClosed.countDown();
              }
            })
        .addService(
            ArrowFlightJdbcDriverTest.stalledLoginService(
                loginMethod, loginRpcStarted, loginRpcCancelled))
        .build()
        .start();
  }

  private static void assertLoginTimeoutCancels(
      final MethodDescriptor<?, ?> loginMethod,
      final Consumer<Properties> configureProperties,
      final ConnectionAction connectAction)
      throws Exception {
    final CountDownLatch loginRpcStarted = new CountDownLatch(1);
    final CountDownLatch loginRpcCancelled = new CountDownLatch(1);
    final CountDownLatch transportClosed = new CountDownLatch(1);
    final Server server =
        startStalledLoginServer(loginMethod, loginRpcStarted, loginRpcCancelled, transportClosed);
    try {
      final Properties properties = baseProperties(server.getPort());
      configureProperties.accept(properties);
      final ArrowFlightJdbcDataSource dataSource =
          ArrowFlightJdbcDataSource.createNewDataSource(properties);
      dataSource.setLoginTimeout(2);

      assertThrows(SQLTimeoutException.class, () -> connectAction.connect(dataSource));
      assertEquals(0, loginRpcStarted.getCount(), "The server should have received the login RPC");
      assertTrue(loginRpcCancelled.await(5, TimeUnit.SECONDS), "The login RPC should be cancelled");
      assertTrue(transportClosed.await(5, TimeUnit.SECONDS), "The client channel should close");
    } finally {
      server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  // JDBC CommonDataSource#getLoginTimeout defaults to 0, stores non-negative timeouts per
  // DataSource instance independently of DriverManager, and rejects negative values (issue 1267).
  @Test
  @ResourceLock("DriverManager.loginTimeout")
  public void testDefaultLoginTimeoutAndConfiguration() throws Exception {
    final int previousDriverManagerTimeout = DriverManager.getLoginTimeout();
    try {
      DriverManager.setLoginTimeout(9);
      final ArrowFlightJdbcDataSource dataSource =
          ArrowFlightJdbcDataSource.createNewDataSource(
              baseProperties(FLIGHT_SERVER_TEST_EXTENSION.getPort()));
      final ArrowFlightJdbcDataSource otherDataSource =
          ArrowFlightJdbcDataSource.createNewDataSource(
              baseProperties(FLIGHT_SERVER_TEST_EXTENSION.getPort()));

      assertEquals(0, dataSource.getLoginTimeout());
      assertEquals(0, otherDataSource.getLoginTimeout());

      dataSource.setLoginTimeout(5);
      assertEquals(5, dataSource.getLoginTimeout());
      assertEquals(0, otherDataSource.getLoginTimeout());
      assertEquals(9, DriverManager.getLoginTimeout());

      assertThrows(SQLException.class, () -> dataSource.setLoginTimeout(-1));
      assertEquals(5, dataSource.getLoginTimeout());

      dataSource.setLoginTimeout(0);
      assertEquals(0, dataSource.getLoginTimeout());
    } finally {
      DriverManager.setLoginTimeout(previousDriverManagerTimeout);
    }
  }

  // JDBC DataSource#getConnection must cancel stalled authentication or catalog session setup
  // when loginTimeout expires, close client transport/resources, and throw SQLTimeoutException
  // (issue 1267).
  @ParameterizedTest(name = "connection setup with catalog={0}")
  @ValueSource(booleans = {false, true})
  @Timeout(15)
  public void testDataSourceLoginTimeoutCancelsConnectionSetup(boolean catalog) throws Exception {
    final MethodDescriptor<?, ?> loginMethod =
        catalog ? FlightServiceGrpc.getDoActionMethod() : FlightServiceGrpc.getHandshakeMethod();
    assertLoginTimeoutCancels(
        loginMethod,
        properties -> {
          if (catalog) {
            properties.setProperty("catalog", "test");
          } else {
            properties.setProperty("user", "user");
            properties.setProperty("password", "pass");
          }
        },
        ArrowFlightJdbcDataSource::getConnection);
  }

  // JDBC DataSource#getConnection(String, String) must enforce the same loginTimeout, cancel the
  // pending login RPC, clean up transport resources, and throw SQLTimeoutException (issue 1267).
  @Test
  @Timeout(15)
  public void testDataSourceLoginTimeoutWithCredentialsOverload() throws Exception {
    assertLoginTimeoutCancels(
        FlightServiceGrpc.getHandshakeMethod(),
        properties -> {
          properties.setProperty("user", "initial");
          properties.setProperty("password", "initial");
        },
        dataSource -> dataSource.getConnection("user", "pass"));
  }

  // When a login attempt is cancelled on timeout, ArrowFlightConnection#createNewConnection must
  // close both the ArrowFlightSqlClientHandler child allocator and the root allocator without
  // leaking child allocators or throwing suppressed IllegalStateException (issue 1267).
  @Test
  @Timeout(15)
  public void testCancelledConnectionSetupClosesRootAndChildAllocators() throws Exception {
    final CountDownLatch loginRpcStarted = new CountDownLatch(1);
    final CountDownLatch loginRpcCancelled = new CountDownLatch(1);
    final CountDownLatch transportClosed = new CountDownLatch(1);
    final CountDownLatch allocatorClosed = new CountDownLatch(1);
    final CountDownLatch connectAttemptFinished = new CountDownLatch(1);
    final AtomicReference<Throwable> connectFailure = new AtomicReference<>();
    final Server server =
        startStalledLoginServer(
            FlightServiceGrpc.getHandshakeMethod(),
            loginRpcStarted,
            loginRpcCancelled,
            transportClosed);
    final RootAllocator allocator =
        new RootAllocator(Long.MAX_VALUE) {
          @Override
          public synchronized void close() {
            super.close();
            allocatorClosed.countDown();
          }
        };
    try {
      final Properties properties = baseProperties(server.getPort());
      properties.setProperty("user", "user");
      properties.setProperty("password", "pass");
      final ArrowFlightJdbcDataSource dataSource =
          ArrowFlightJdbcDataSource.createNewDataSource(properties);
      dataSource.setLoginTimeout(2);
      final Properties connectionProperties = dataSource.getProperties("user", "pass");
      final ArrowFlightJdbcDriver driver = new ArrowFlightJdbcDriver();
      final ArrowFlightJdbcFactory factory = new ArrowFlightJdbcFactory();

      assertThrows(
          SQLTimeoutException.class,
          () ->
              ArrowFlightJdbcDriver.connectWithTimeout(
                  () -> {
                    try {
                      return ArrowFlightConnection.createNewConnection(
                          driver, factory, null, connectionProperties, allocator);
                    } catch (Exception | Error e) {
                      connectFailure.set(e);
                      throw e;
                    } finally {
                      connectAttemptFinished.countDown();
                    }
                  },
                  dataSource.getLoginTimeout()));

      assertEquals(0, loginRpcStarted.getCount(), "The server should have received the login RPC");
      assertTrue(loginRpcCancelled.await(5, TimeUnit.SECONDS), "The login RPC should be cancelled");
      assertTrue(transportClosed.await(5, TimeUnit.SECONDS), "The client channel should close");
      assertTrue(
          connectAttemptFinished.await(5, TimeUnit.SECONDS),
          "The cancelled connection worker should finish cleanup");
      final Throwable failure = connectFailure.get();
      assertNotNull(failure, "The cancelled connection attempt should record a failure");
      assertInstanceOf(SQLException.class, failure);
      for (final Throwable suppressed : failure.getSuppressed()) {
        assertFalse(
            suppressed instanceof IllegalStateException,
            "Allocator cleanup should not throw suppressed IllegalStateException: " + suppressed);
      }
      assertEquals(
          0,
          allocatorClosed.getCount(),
          "The root allocator should close cleanly without outstanding child allocators");
      assertTrue(
          allocator.getChildAllocators().isEmpty(),
          "Child allocators should be closed on cancelled connection setup");
      assertEquals(0, allocator.getAllocatedMemory());
    } finally {
      server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
      for (final BufferAllocator child : allocator.getChildAllocators()) {
        child.close();
      }
      allocator.close();
    }
  }

  // JDBC CommonDataSource#setLoginTimeout(0) disables the login deadline and remains decoupled
  // from DriverManager.getLoginTimeout() (issue 1267).
  @Test
  @Timeout(15)
  @ResourceLock("DriverManager.loginTimeout")
  public void testZeroLoginTimeoutDisablesTimeoutAndIgnoresDriverManager() throws Exception {
    final CallHeaderAuthenticator delegate =
        new UserPasswordAuthentication.Builder().user("user1", "pass1").build().authenticate();
    final AtomicBoolean delayed = new AtomicBoolean(false);
    final CallHeaderAuthenticator delayedAuthenticator =
        incomingHeaders -> {
          if (delayed.compareAndSet(false, true)) {
            try {
              Thread.sleep(TimeUnit.SECONDS.toMillis(2));
            } catch (InterruptedException e) {
              Thread.currentThread().interrupt();
              throw CallStatus.CANCELLED.withCause(e).toRuntimeException();
            }
          }
          return delegate.authenticate(incomingHeaders);
        };

    final int previousDriverManagerTimeout = DriverManager.getLoginTimeout();
    try (BufferAllocator serverAllocator = new RootAllocator(Long.MAX_VALUE);
        FlightServer server =
            FlightServer.builder(
                    serverAllocator, Location.forGrpcInsecure("localhost", 0), PRODUCER)
                .headerAuthenticator(delayedAuthenticator)
                .build()
                .start()) {
      DriverManager.setLoginTimeout(1);
      final Properties properties = baseProperties(server.getPort());
      properties.setProperty("user", "user1");
      properties.setProperty("password", "pass1");
      final ArrowFlightJdbcDataSource dataSource =
          ArrowFlightJdbcDataSource.createNewDataSource(properties);
      dataSource.setLoginTimeout(1);
      dataSource.setLoginTimeout(0);

      try (Connection connection = dataSource.getConnection()) {
        assertTrue(connection.isValid(0));
      }
      assertTrue(delayed.get(), "The delayed authentication callback should have run");
    } finally {
      DriverManager.setLoginTimeout(previousDriverManagerTimeout);
    }
  }

  // Normal DataSource connections must succeed with both 0 (no login timeout) and a positive login
  // timeout across both getConnection overloads (issue 1267).
  @ParameterizedTest
  @ValueSource(ints = {0, 10})
  public void testDataSourceConnectsWithLoginTimeout(int loginTimeout) throws Exception {
    final Properties properties = baseProperties(FLIGHT_SERVER_TEST_EXTENSION.getPort());
    properties.setProperty("user", "user1");
    properties.setProperty("password", "pass1");
    final ArrowFlightJdbcDataSource dataSource =
        ArrowFlightJdbcDataSource.createNewDataSource(properties);
    dataSource.setLoginTimeout(loginTimeout);

    try (Connection connection = dataSource.getConnection()) {
      assertTrue(connection.isValid(0));
    }
    try (Connection connection = dataSource.getConnection("user2", "pass2")) {
      assertTrue(connection.isValid(0));
    }
  }

  // getConnection(user, password) must apply the credentials it is handed even when this data
  // source was not configured with a user and password of its own.
  @Test
  public void testDataSourceAppliesCredentialsAbsentFromProperties() throws Exception {
    final ArrowFlightJdbcDataSource dataSource =
        ArrowFlightJdbcDataSource.createNewDataSource(
            baseProperties(FLIGHT_SERVER_TEST_EXTENSION.getPort()));

    final Properties connectionProperties = dataSource.getProperties("user1", "pass1");
    assertEquals("user1", connectionProperties.get("user"));
    assertEquals("pass1", connectionProperties.get("password"));

    try (Connection connection = dataSource.getConnection("user1", "pass1")) {
      assertTrue(connection.isValid(0));
    }
  }

  @Test
  public void testDataSourceCredentialsOverrideUrlCredentials() throws Exception {
    final int port = FLIGHT_SERVER_TEST_EXTENSION.getPort();
    final Properties properties = baseProperties(port);
    properties.setProperty(
        "url",
        "jdbc:arrow-flight-sql://localhost:"
            + port
            + "/?useEncryption=false&user=invalid&password=invalid");

    final ArrowFlightJdbcDataSource dataSource =
        ArrowFlightJdbcDataSource.createNewDataSource(properties);

    try (Connection connection = dataSource.getConnection("user2", "pass2")) {
      assertTrue(connection.isValid(0));
    }
  }
}
