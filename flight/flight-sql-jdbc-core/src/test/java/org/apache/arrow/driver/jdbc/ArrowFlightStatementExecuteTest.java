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

import static org.hamcrest.CoreMatchers.allOf;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.Collections;
import java.util.HashSet;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.apache.arrow.driver.jdbc.utils.MockFlightSqlProducer;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.sql.FlightSqlUtils;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.Types.MinorType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Tests for {@link ArrowFlightStatement#execute}. */
public class ArrowFlightStatementExecuteTest {
  private static final String SAMPLE_QUERY_CMD = "SELECT * FROM this_test";
  private static final int SAMPLE_QUERY_ROWS = Byte.MAX_VALUE;
  private static final String VECTOR_NAME = "Unsigned Byte";
  private static final Schema SAMPLE_QUERY_SCHEMA =
      new Schema(Collections.singletonList(Field.nullable(VECTOR_NAME, MinorType.UINT1.getType())));
  private static final String SAMPLE_UPDATE_QUERY =
      "UPDATE this_table SET this_field = that_field FROM this_test WHERE this_condition";
  private static final long SAMPLE_UPDATE_COUNT = 100L;
  private static final String SAMPLE_LARGE_UPDATE_QUERY =
      "UPDATE this_large_table SET this_large_field = that_large_field FROM this_large_test WHERE this_large_condition";
  private static final long SAMPLE_LARGE_UPDATE_COUNT = Long.MAX_VALUE;
  private static final String SAMPLE_QUERY_CMD_V2 = "SELECT * FROM this_test_v2";
  private static final String SAMPLE_LARGE_UPDATE_QUERY_V2 =
      "UPDATE this_large_table_v2 SET this_large_field = that_large_field FROM this_large_test WHERE this_large_condition";
  private static final MockFlightSqlProducer PRODUCER = new MockFlightSqlProducer();

  @RegisterExtension
  public static final FlightServerTestExtension FLIGHT_SERVER_TEST_EXTENSION =
      FlightServerTestExtension.createStandardTestExtension(PRODUCER);

  private Connection connection;
  private Statement statement;

  @BeforeAll
  public static void setUpBeforeClass() {
    PRODUCER.addSelectQuery(
        SAMPLE_QUERY_CMD,
        SAMPLE_QUERY_SCHEMA,
        Collections.singletonList(
            listener -> {
              try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                  final VectorSchemaRoot root =
                      VectorSchemaRoot.create(SAMPLE_QUERY_SCHEMA, allocator)) {
                final UInt1Vector vector = (UInt1Vector) root.getVector(VECTOR_NAME);
                IntStream.range(0, SAMPLE_QUERY_ROWS)
                    .forEach(index -> vector.setSafe(index, index));
                vector.setValueCount(SAMPLE_QUERY_ROWS);
                root.setRowCount(SAMPLE_QUERY_ROWS);
                listener.start(root);
                listener.putNext();
              } catch (final Throwable throwable) {
                listener.error(throwable);
              } finally {
                listener.completed();
              }
            }));
    PRODUCER.addUpdateQuery(SAMPLE_UPDATE_QUERY, SAMPLE_UPDATE_COUNT);
    PRODUCER.addUpdateQuery(SAMPLE_LARGE_UPDATE_QUERY, SAMPLE_LARGE_UPDATE_COUNT);

    // V2 queries with is_update field set
    PRODUCER.addSelectQuery(
        SAMPLE_QUERY_CMD_V2,
        SAMPLE_QUERY_SCHEMA,
        Collections.singletonList(
            listener -> {
              try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                  final VectorSchemaRoot root =
                      VectorSchemaRoot.create(SAMPLE_QUERY_SCHEMA, allocator)) {
                final UInt1Vector vector = (UInt1Vector) root.getVector(VECTOR_NAME);
                IntStream.range(0, SAMPLE_QUERY_ROWS)
                    .forEach(index -> vector.setSafe(index, index));
                vector.setValueCount(SAMPLE_QUERY_ROWS);
                root.setRowCount(SAMPLE_QUERY_ROWS);
                listener.start(root);
                listener.putNext();
              } catch (final Throwable throwable) {
                listener.error(throwable);
              } finally {
                listener.completed();
              }
            }),
        false);
    PRODUCER.addUpdateQuery(SAMPLE_LARGE_UPDATE_QUERY_V2, SAMPLE_LARGE_UPDATE_COUNT, true);
  }

  @BeforeEach
  public void setUp() throws SQLException {
    connection = FLIGHT_SERVER_TEST_EXTENSION.getConnection(false);
    statement = connection.createStatement();
  }

  @AfterEach
  public void tearDown() throws Exception {
    AutoCloseables.close(statement, connection);
  }

  @AfterAll
  public static void tearDownAfterClass() throws Exception {
    AutoCloseables.close(PRODUCER);
  }

  @Test
  public void testExecuteShouldRunSelectQuery() throws SQLException {
    assertThat(statement.execute(SAMPLE_QUERY_CMD), is(true)); // Means this is a SELECT query.
    final Set<Byte> numbers =
        IntStream.range(0, SAMPLE_QUERY_ROWS)
            .boxed()
            .map(Integer::byteValue)
            .collect(Collectors.toCollection(HashSet::new));
    try (final ResultSet resultSet = statement.getResultSet()) {
      final int columnCount = resultSet.getMetaData().getColumnCount();
      assertThat(columnCount, is(1));
      int rowCount = 0;
      for (; resultSet.next(); rowCount++) {
        assertThat(numbers.remove(resultSet.getByte(1)), is(true));
      }
      assertThat(rowCount, is(equalTo(SAMPLE_QUERY_ROWS)));
    }
    assertThat(numbers, is(Collections.emptySet()));
    assertThat(
        (long) statement.getUpdateCount(),
        is(allOf(equalTo(statement.getLargeUpdateCount()), equalTo(-1L))));
  }

  @Test
  public void testExecutePrepareFailurePreservesServerError() {
    final SQLException exception =
        assertThrows(
            SQLException.class, () -> statement.execute("SELECT * FROM unregistered_table"));

    assertThat(exception.getMessage(), containsString("Query not found"));
  }

  @Test
  public void testConnectionCloseClosesStatementAndResultSetAfterExecute() throws SQLException {
    PRODUCER.clearActionTypeCounter();

    assertThat(statement.execute(SAMPLE_QUERY_CMD), is(true));
    final ResultSet resultSet = statement.getResultSet();
    assertNotNull(resultSet);

    connection.close();

    assertThat(statement.isClosed(), is(true));
    assertThat(resultSet.isClosed(), is(true));
    assertThat(
        PRODUCER
            .getActionTypeCounter()
            .getOrDefault(FlightSqlUtils.FLIGHT_SQL_CLOSE_PREPARED_STATEMENT.getType(), 0),
        is(1));
  }

  @Test
  public void testExecuteMultipleTimesClosesPreviousPreparedStatement() throws SQLException {
    PRODUCER.clearActionTypeCounter();

    assertThat(statement.execute(SAMPLE_QUERY_CMD), is(true));
    assertThat(
        PRODUCER
            .getActionTypeCounter()
            .getOrDefault(FlightSqlUtils.FLIGHT_SQL_CREATE_PREPARED_STATEMENT.getType(), 0),
        is(1));
    assertThat(
        PRODUCER
            .getActionTypeCounter()
            .getOrDefault(FlightSqlUtils.FLIGHT_SQL_CLOSE_PREPARED_STATEMENT.getType(), 0),
        is(0));

    assertThat(statement.execute(SAMPLE_QUERY_CMD), is(true));
    assertThat(
        PRODUCER
            .getActionTypeCounter()
            .getOrDefault(FlightSqlUtils.FLIGHT_SQL_CREATE_PREPARED_STATEMENT.getType(), 0),
        is(2));
    assertThat(
        PRODUCER
            .getActionTypeCounter()
            .getOrDefault(FlightSqlUtils.FLIGHT_SQL_CLOSE_PREPARED_STATEMENT.getType(), 0),
        is(1));

    statement.close();
    assertThat(
        PRODUCER
            .getActionTypeCounter()
            .getOrDefault(FlightSqlUtils.FLIGHT_SQL_CLOSE_PREPARED_STATEMENT.getType(), 0),
        is(2));
  }

  @Test
  public void testExecuteQueryReplacesResultSetAndRemainsConnectionOwned() throws SQLException {
    assertThat(statement.execute(SAMPLE_QUERY_CMD), is(true));
    final ResultSet previousResultSet = statement.getResultSet();

    try (ResultSet resultSet = statement.executeQuery(SAMPLE_QUERY_CMD)) {
      assertThat(previousResultSet.isClosed(), is(true));
      assertThat(resultSet.next(), is(true));
      assertThat(resultSet.getByte(1), is((byte) 0));

      connection.close();

      assertThat(statement.isClosed(), is(true));
      assertThat(resultSet.isClosed(), is(true));
    }
  }

  @Test
  public void testExecuteQueryMapsPreparedStatementCloseFailureToSQLException()
      throws SQLException {
    assertThat(statement.execute(SAMPLE_QUERY_CMD), is(true));
    final ResultSet previousResultSet = statement.getResultSet();
    PRODUCER.setClosePreparedStatementFailure(
        CallStatus.INTERNAL.withDescription("Prepared statement close failed"));

    try {
      final SQLException exception =
          assertThrows(SQLException.class, () -> statement.executeQuery(SAMPLE_QUERY_CMD));

      assertThat(exception.getCause(), instanceOf(FlightRuntimeException.class));
      final FlightRuntimeException cause = (FlightRuntimeException) exception.getCause();
      assertThat(cause.status().code(), is(CallStatus.INTERNAL.code()));
      assertThat(cause.status().description(), containsString("Prepared statement close failed"));
      assertThat(previousResultSet.isClosed(), is(true));
    } finally {
      PRODUCER.setClosePreparedStatementFailure(null);
    }
  }

  @Test
  public void testExecuteLargeUpdateMapsPreparedStatementCloseFailureToSQLException()
      throws SQLException {
    assertThat(statement.execute(SAMPLE_QUERY_CMD), is(true));
    final ResultSet previousResultSet = statement.getResultSet();
    PRODUCER.setClosePreparedStatementFailure(
        CallStatus.INTERNAL.withDescription("Prepared statement close failed"));

    try {
      final SQLException exception =
          assertThrows(
              SQLException.class, () -> statement.executeLargeUpdate(SAMPLE_LARGE_UPDATE_QUERY));

      assertThat(exception.getCause(), instanceOf(FlightRuntimeException.class));
      final FlightRuntimeException cause = (FlightRuntimeException) exception.getCause();
      assertThat(cause.status().code(), is(CallStatus.INTERNAL.code()));
      assertThat(cause.status().description(), containsString("Prepared statement close failed"));
      assertThat(previousResultSet.isClosed(), is(true));
    } finally {
      PRODUCER.setClosePreparedStatementFailure(null);
    }
  }

  @Test
  public void testExecuteShouldRunUpdateQueryForSmallUpdate() throws SQLException {
    assertThat(statement.execute(SAMPLE_UPDATE_QUERY), is(false)); // Means this is an UPDATE query.
    assertThat(
        (long) statement.getUpdateCount(),
        is(allOf(equalTo(statement.getLargeUpdateCount()), equalTo(SAMPLE_UPDATE_COUNT))));
    assertThat(statement.getResultSet(), is(nullValue()));
  }

  @Test
  public void testExecuteShouldRunUpdateQueryForLargeUpdate() throws SQLException {
    assertThat(statement.execute(SAMPLE_LARGE_UPDATE_QUERY), is(false)); // UPDATE query.
    final long updateCountSmall = statement.getUpdateCount();
    final long updateCountLarge = statement.getLargeUpdateCount();
    assertThat(updateCountLarge, is(equalTo(SAMPLE_LARGE_UPDATE_COUNT)));
    assertThat(updateCountSmall, is((long) Integer.MAX_VALUE));
    assertThat(statement.getResultSet(), is(nullValue()));
  }

  @Test
  public void testUpdateCountShouldStartOnZero() throws SQLException {
    assertThat(
        (long) statement.getUpdateCount(),
        is(allOf(equalTo(statement.getLargeUpdateCount()), equalTo(0L))));
    assertThat(statement.getResultSet(), is(nullValue()));
  }

  @Test
  public void testExecuteShouldRunSelectQueryV2() throws SQLException {
    assertThat(statement.execute(SAMPLE_QUERY_CMD_V2), is(true));
    final Set<Byte> numbers =
        IntStream.range(0, SAMPLE_QUERY_ROWS)
            .boxed()
            .map(Integer::byteValue)
            .collect(Collectors.toCollection(HashSet::new));
    try (final ResultSet resultSet = statement.getResultSet()) {
      final int columnCount = resultSet.getMetaData().getColumnCount();
      assertThat(columnCount, is(1));
      int rowCount = 0;
      for (; resultSet.next(); rowCount++) {
        assertThat(numbers.remove(resultSet.getByte(1)), is(true));
      }
      assertThat(rowCount, is(equalTo(SAMPLE_QUERY_ROWS)));
    }
    assertThat(numbers, is(Collections.emptySet()));
    assertThat(
        (long) statement.getUpdateCount(),
        is(allOf(equalTo(statement.getLargeUpdateCount()), equalTo(-1L))));
  }

  @Test
  public void testExecuteShouldRunUpdateQueryForLargeUpdateV2() throws SQLException {
    assertThat(statement.execute(SAMPLE_LARGE_UPDATE_QUERY_V2), is(false)); // UPDATE query.
    final long updateCountSmall = statement.getUpdateCount();
    final long updateCountLarge = statement.getLargeUpdateCount();
    assertThat(updateCountLarge, is(equalTo(SAMPLE_LARGE_UPDATE_COUNT)));
    assertThat(updateCountSmall, is((long) Integer.MAX_VALUE));
    assertThat(statement.getResultSet(), is(nullValue()));
  }

  @Test
  public void testUpdateQueryWithUnknownCountReturnsZero() throws SQLException {
    // A server may answer -1 when it does not know the count, as for DDL.
    String query = "Fake DDL with unknown count";
    PRODUCER.addUpdateQuery(query, /*updatedRows*/ -1);
    try (final Statement st = connection.createStatement()) {
      assertEquals(0, st.executeUpdate(query));
    }
  }
}
