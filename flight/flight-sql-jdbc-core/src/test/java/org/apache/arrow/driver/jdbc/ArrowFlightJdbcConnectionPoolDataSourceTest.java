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
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.grpc.Attributes;
import io.grpc.Server;
import io.grpc.ServerBuilder;
import io.grpc.ServerTransportFilter;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.util.Collections;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import javax.sql.PooledConnection;
import org.apache.arrow.driver.jdbc.authentication.UserPasswordAuthentication;
import org.apache.arrow.driver.jdbc.utils.ConnectionWrapper;
import org.apache.arrow.driver.jdbc.utils.MockFlightSqlProducer;
import org.apache.arrow.flight.impl.FlightServiceGrpc;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.extension.RegisterExtension;

public class ArrowFlightJdbcConnectionPoolDataSourceTest {

  private static final String SELECT_QUERY = "SELECT * FROM POOLED_CONNECTION_RESET";
  private static final Schema QUERY_SCHEMA =
      new Schema(Collections.singletonList(Field.nullable("id", MinorType.INT.getType())));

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

    PRODUCER.addSelectQuery(
        SELECT_QUERY,
        QUERY_SCHEMA,
        Collections.singletonList(
            listener -> {
              try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                  final VectorSchemaRoot root = VectorSchemaRoot.create(QUERY_SCHEMA, allocator)) {
                final IntVector vector = (IntVector) root.getVector("id");
                vector.setSafe(0, 1);
                root.setRowCount(1);
                listener.start(root);
                listener.putNext();
              } catch (final Throwable throwable) {
                listener.error(throwable);
              } finally {
                listener.completed();
              }
            }));
  }

  private ArrowFlightJdbcConnectionPoolDataSource dataSource;

  @BeforeEach
  public void setUp() {
    dataSource = FLIGHT_SERVER_TEST_EXTENSION.createConnectionPoolDataSource(false);
  }

  @AfterEach
  public void tearDown() throws Exception {
    dataSource.close();
  }

  @Test
  public void testShouldInnerConnectionIsClosedReturnCorrectly() throws Exception {
    PooledConnection pooledConnection = dataSource.getPooledConnection();
    Connection connection = pooledConnection.getConnection();
    assertFalse(connection.isClosed());
    connection.close();
    assertTrue(connection.isClosed());
  }

  @Test
  public void testShouldInnerConnectionShouldIgnoreDoubleClose() throws Exception {
    PooledConnection pooledConnection = dataSource.getPooledConnection();
    Connection connection = pooledConnection.getConnection();
    assertFalse(connection.isClosed());
    connection.close();
    assertTrue(connection.isClosed());
    connection.close();
    assertTrue(connection.isClosed());
  }

  @Test
  public void testShouldInnerConnectionIsClosedReturnTrueIfPooledConnectionCloses()
      throws Exception {
    PooledConnection pooledConnection = dataSource.getPooledConnection();
    Connection connection = pooledConnection.getConnection();
    assertFalse(connection.isClosed());
    pooledConnection.close();
    assertTrue(connection.isClosed());
  }

  @Test
  public void testShouldReuseConnectionsOnPool() throws Exception {
    PooledConnection pooledConnection = dataSource.getPooledConnection("user1", "pass1");
    ConnectionWrapper connection = ((ConnectionWrapper) pooledConnection.getConnection());
    assertFalse(connection.isClosed());
    connection.close();
    assertTrue(connection.isClosed());
    assertFalse(connection.unwrap(ArrowFlightConnection.class).isClosed());

    PooledConnection pooledConnection2 = dataSource.getPooledConnection("user1", "pass1");
    ConnectionWrapper connection2 = ((ConnectionWrapper) pooledConnection2.getConnection());
    assertFalse(connection2.isClosed());
    connection2.close();
    assertTrue(connection2.isClosed());
    assertFalse(connection2.unwrap(ArrowFlightConnection.class).isClosed());

    assertSame(pooledConnection, pooledConnection2);
    assertNotSame(connection, connection2);
    assertSame(
        connection.unwrap(ArrowFlightConnection.class),
        connection2.unwrap(ArrowFlightConnection.class));
  }

  // The parameters of the data source URL are added to the properties of the physical connection,
  // which then differ from the pool key (issue 1603).
  @Test
  public void testShouldReuseConnectionsOnPoolWhenUrlHasParameters() throws Exception {
    final int port = FLIGHT_SERVER_TEST_EXTENSION.getPort();
    final Properties properties = new Properties();
    properties.put("host", "localhost");
    properties.put("port", port);
    properties.put("useEncryption", false);
    properties.put("user", "user1");
    properties.put("password", "pass1");
    properties.put(
        "url", "jdbc:arrow-flight-sql://localhost:" + port + "/?useEncryption=false&database=mydb");

    try (ArrowFlightJdbcConnectionPoolDataSource poolDataSource =
        ArrowFlightJdbcConnectionPoolDataSource.createNewDataSource(properties)) {
      final PooledConnection pooledConnection = poolDataSource.getPooledConnection();
      pooledConnection.getConnection().close();

      final PooledConnection reusedPooledConnection = poolDataSource.getPooledConnection();
      assertSame(pooledConnection, reusedPooledConnection);
      try (Connection connection = reusedPooledConnection.getConnection();
          Statement statement = connection.createStatement();
          ResultSet resultSet = statement.executeQuery(SELECT_QUERY)) {
        assertTrue(resultSet.next());
      }
    }
  }

  @Test
  public void testShouldResetOpenStatementExecuteResultSetWhenReusingConnection() throws Exception {
    final PooledConnection pooledConnection = dataSource.getPooledConnection("user1", "pass1");
    final Connection connection;
    try {
      connection = pooledConnection.getConnection();
    } catch (final SQLException e) {
      closePooledConnectionAfterFailedCheckout(pooledConnection, e);
      throw e;
    }

    try (connection) {
      final ArrowFlightConnection physicalConnection =
          connection.unwrap(ArrowFlightConnection.class);
      final Statement statement = connection.createStatement();
      assertTrue(statement.execute(SELECT_QUERY));
      final ResultSet resultSet = statement.getResultSet();

      assertFalse(statement.isClosed());
      assertFalse(resultSet.isClosed());
      connection.close();
      assertFalse(statement.isClosed());
      assertFalse(resultSet.isClosed());

      final PooledConnection reusedPooledConnection;
      try {
        reusedPooledConnection = dataSource.getPooledConnection("user1", "pass1");
      } catch (final SQLException e) {
        closePooledConnectionAfterFailedCheckout(pooledConnection, e);
        throw e;
      }

      final Connection reusedConnection;
      try {
        reusedConnection = reusedPooledConnection.getConnection();
      } catch (final SQLException e) {
        closePooledConnectionAfterFailedCheckout(reusedPooledConnection, e);
        throw e;
      }

      try (reusedConnection) {
        assertSame(pooledConnection, reusedPooledConnection);
        assertSame(physicalConnection, reusedConnection.unwrap(ArrowFlightConnection.class));
        assertTrue(statement.isClosed());
        assertTrue(resultSet.isClosed());
        assertFalse(reusedConnection.isClosed());

        try (Statement reusedStatement = reusedConnection.createStatement();
            ResultSet reusedResultSet = reusedStatement.executeQuery(SELECT_QUERY)) {
          assertTrue(reusedResultSet.next());
        }
      }
    }
  }

  private static void closePooledConnectionAfterFailedCheckout(
      final PooledConnection pooledConnection, final SQLException failure) {
    try {
      pooledConnection.close();
    } catch (final SQLException closeFailure) {
      failure.addSuppressed(closeFailure);
    }
  }

  @Test
  public void testShouldNotMixConnectionsForDifferentUsers() throws Exception {
    PooledConnection pooledConnection = dataSource.getPooledConnection("user1", "pass1");
    ConnectionWrapper connection = ((ConnectionWrapper) pooledConnection.getConnection());
    assertFalse(connection.isClosed());
    connection.close();
    assertTrue(connection.isClosed());
    assertFalse(connection.unwrap(ArrowFlightConnection.class).isClosed());

    PooledConnection pooledConnection2 = dataSource.getPooledConnection("user2", "pass2");
    ConnectionWrapper connection2 = ((ConnectionWrapper) pooledConnection2.getConnection());
    assertFalse(connection2.isClosed());
    connection2.close();
    assertTrue(connection2.isClosed());
    assertFalse(connection2.unwrap(ArrowFlightConnection.class).isClosed());

    assertNotSame(pooledConnection, pooledConnection2);
    assertNotSame(connection, connection2);
    assertNotSame(
        connection.unwrap(ArrowFlightConnection.class),
        connection2.unwrap(ArrowFlightConnection.class));
  }

  // getPooledConnection(user, password) must apply the credentials it is handed even when this
  // data source was not configured with a user and password of its own, otherwise the pool key is
  // the same for every caller and one physical connection is shared between them.
  @Test
  public void testShouldApplyCredentialsAbsentFromDataSourceProperties() throws Exception {
    final Properties properties = new Properties();
    properties.put("host", "localhost");
    properties.put("port", FLIGHT_SERVER_TEST_EXTENSION.getPort());
    properties.put("useEncryption", false);

    try (ArrowFlightJdbcConnectionPoolDataSource poolDataSource =
        ArrowFlightJdbcConnectionPoolDataSource.createNewDataSource(properties)) {
      final PooledConnection firstUser = poolDataSource.getPooledConnection("user1", "pass1");
      try (Connection connection = firstUser.getConnection();
          Statement statement = connection.createStatement();
          ResultSet resultSet = statement.executeQuery(SELECT_QUERY)) {
        assertTrue(resultSet.next());
      }

      final PooledConnection secondUser = poolDataSource.getPooledConnection("user2", "pass2");
      assertNotSame(firstUser, secondUser);
      secondUser.close();
    }
  }

  // JDBC ConnectionPoolDataSource inherits CommonDataSource login timeout; opening a new physical
  // connection must enforce it, cancel the login RPC, close transport, and throw
  // SQLTimeoutException (issue 1267).
  @Test
  @Timeout(15)
  public void testConnectionPoolDataSourceHonorsLoginTimeout() throws Exception {
    final CountDownLatch loginRpcStarted = new CountDownLatch(1);
    final CountDownLatch loginRpcCancelled = new CountDownLatch(1);
    final CountDownLatch transportClosed = new CountDownLatch(1);
    final Server server =
        ServerBuilder.forPort(0)
            .addTransportFilter(
                new ServerTransportFilter() {
                  @Override
                  public void transportTerminated(Attributes transportAttributes) {
                    transportClosed.countDown();
                  }
                })
            .addService(
                ArrowFlightJdbcDriverTest.stalledLoginService(
                    FlightServiceGrpc.getHandshakeMethod(), loginRpcStarted, loginRpcCancelled))
            .build()
            .start();
    final Properties properties = new Properties();
    properties.put("host", "localhost");
    properties.put("port", server.getPort());
    properties.put("useEncryption", false);
    properties.setProperty("user", "user");
    properties.setProperty("password", "pass");
    try (ArrowFlightJdbcConnectionPoolDataSource poolDataSource =
        ArrowFlightJdbcConnectionPoolDataSource.createNewDataSource(properties)) {
      assertEquals(0, poolDataSource.getLoginTimeout());
      poolDataSource.setLoginTimeout(2);
      assertEquals(2, poolDataSource.getLoginTimeout());

      assertThrows(SQLTimeoutException.class, poolDataSource::getPooledConnection);
      assertEquals(0, loginRpcStarted.getCount(), "The server should have received the login RPC");
      assertTrue(loginRpcCancelled.await(5, TimeUnit.SECONDS), "The login RPC should be cancelled");
      assertTrue(transportClosed.await(5, TimeUnit.SECONDS), "The client channel should close");
    } finally {
      server.shutdownNow().awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @Test
  public void testPooledConnectionCredentialsOverrideUrlCredentials() throws Exception {
    final int port = FLIGHT_SERVER_TEST_EXTENSION.getPort();
    final Properties properties = new Properties();
    properties.put("host", "localhost");
    properties.put("port", port);
    properties.put("useEncryption", false);
    properties.setProperty(
        "url",
        "jdbc:arrow-flight-sql://localhost:"
            + port
            + "/?useEncryption=false&user=invalid&password=invalid");

    try (ArrowFlightJdbcConnectionPoolDataSource poolDataSource =
        ArrowFlightJdbcConnectionPoolDataSource.createNewDataSource(properties)) {
      final PooledConnection pooledConnection =
          poolDataSource.getPooledConnection("user2", "pass2");
      try {
        try (Connection connection = pooledConnection.getConnection();
            Statement statement = connection.createStatement();
            ResultSet resultSet = statement.executeQuery(SELECT_QUERY)) {
          assertTrue(resultSet.next());
        }
      } finally {
        pooledConnection.close();
      }
    }
  }
}
