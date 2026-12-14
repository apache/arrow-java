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

import static java.lang.String.format;
import static java.util.Collections.synchronizedSet;
import static org.apache.arrow.flight.Location.forGrpcInsecure;
import static org.hamcrest.CoreMatchers.allOf;
import static org.hamcrest.CoreMatchers.anyOf;
import static org.hamcrest.CoreMatchers.containsString;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.instanceOf;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.*;

import com.google.common.collect.ImmutableSet;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.charset.StandardCharsets;
import java.sql.Array;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLDataException;
import java.sql.SQLException;
import java.sql.SQLFeatureNotSupportedException;
import java.sql.SQLTimeoutException;
import java.sql.Statement;
import java.sql.Struct;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.arrow.driver.jdbc.utils.CoreMockedSqlProducers;
import org.apache.arrow.driver.jdbc.utils.FallbackFlightSqlProducer;
import org.apache.arrow.driver.jdbc.utils.MockFlightSqlProducer;
import org.apache.arrow.driver.jdbc.utils.PartitionedFlightSqlProducer;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.FlightConstants;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.UuidUtility;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

public class ResultSetTest {
  private static final Random RANDOM = new Random(10);

  private static final MockFlightSqlProducer PRODUCER = CoreMockedSqlProducers.getLegacyProducer();

  @RegisterExtension
  public static final FlightServerTestExtension FLIGHT_SERVER_TEST_EXTENSION =
      FlightServerTestExtension.createStandardTestExtension(PRODUCER);

  private static Connection connection;

  @BeforeAll
  public static void setup() throws SQLException {
    connection = FLIGHT_SERVER_TEST_EXTENSION.getConnection(false);
  }

  @AfterAll
  public static void tearDown() throws SQLException {
    connection.close();
  }

  private static void resultSetNextUntilDone(ResultSet resultSet) throws SQLException {
    while (resultSet.next()) {
      // TODO: implement resultSet.last()
      // Pass to the next until resultSet is done
    }
  }

  @Test
  public void testStructMetadataAndObjectAccess() throws SQLException {
    Field child = Field.nullable("count", new ArrowType.Int(32, true));
    Field field = new Field("value", FieldType.nullable(ArrowType.Struct.INSTANCE), List.of(child));
    try (BufferAllocator allocator = new RootAllocator();
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(field)), allocator)) {
      root.allocateNew();
      StructVector values = (StructVector) root.getVector("value");
      values.getChild("count", IntVector.class).setSafe(0, 12);
      values.setIndexDefined(0);
      values.setNull(1);
      root.setRowCount(2);
      try (ResultSet result = ArrowFlightJdbcVectorSchemaRootResultSet.fromVectorSchemaRoot(root)) {
        ResultSetMetaData metadata = result.getMetaData();
        assertEquals(java.sql.Types.STRUCT, metadata.getColumnType(1));
        assertEquals("STRUCT", metadata.getColumnTypeName(1));
        assertEquals(Map.class.getName(), metadata.getColumnClassName(1));
        assertTrue(result.next());
        assertEquals(Map.of("count", 12), result.getObject("value"));
        assertEquals(Map.of("count", 12), result.getObject(1, Map.class));
        Struct value = result.getObject(1, Struct.class);
        Object[] expected = {12};
        assertArrayEquals(expected, value.getAttributes());
        assertArrayEquals(expected, value.getAttributes(Map.of()));
        assertArrayEquals(expected, value.getAttributes(null));
        assertThrows(
            SQLFeatureNotSupportedException.class,
            () -> value.getAttributes(Map.of("STRUCT", Object.class)));
        assertTrue(result.next());
        assertNull(result.getObject(1, Struct.class));
        assertTrue(result.wasNull());
      }
    }
  }

  @Test
  public void testStructAttributesUseJdbcMapping() throws SQLException {
    ArrowType timestamp =
        new ArrowType.Timestamp(org.apache.arrow.vector.types.TimeUnit.MILLISECOND, null);
    ArrowType integer = new ArrowType.Int(32, true);
    Field point =
        new Field(
            "point",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            List.of(Field.nullable("x", integer)));
    Field tags =
        new Field(
            "tags",
            FieldType.nullable(new ArrowType.List()),
            List.of(Field.nullable("$data$", integer)));
    Field value =
        new Field(
            "value",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            List.of(
                Field.nullable("name", ArrowType.Utf8.INSTANCE),
                Field.nullable("ts", timestamp),
                point,
                tags,
                Field.nullable("missing", integer)));
    Schema schema = new Schema(List.of(Field.nullable("ts", timestamp), value));
    try (BufferAllocator allocator = new RootAllocator();
        VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
      root.allocateNew();
      long millis = 1_700_000_000_000L;
      ((TimeStampMilliVector) root.getVector("ts")).setSafe(0, millis);
      StructVector values = (StructVector) root.getVector("value");
      values
          .getChild("name", VarCharVector.class)
          .setSafe(0, "abc".getBytes(StandardCharsets.UTF_8));
      values.getChild("ts", TimeStampMilliVector.class).setSafe(0, millis);
      StructVector points = values.getChild("point", StructVector.class);
      points.getChild("x", IntVector.class).setSafe(0, 7);
      points.setIndexDefined(0);
      ListVector tagLists = values.getChild("tags", ListVector.class);
      tagLists.startNewValue(0);
      ((IntVector) tagLists.getDataVector()).setSafe(0, 1);
      ((IntVector) tagLists.getDataVector()).setSafe(1, 2);
      tagLists.endValue(0, 2);
      values.setIndexDefined(0);
      root.setRowCount(1);

      try (ResultSet result = ArrowFlightJdbcVectorSchemaRootResultSet.fromVectorSchemaRoot(root)) {
        assertTrue(result.next());
        Object[] attributes = result.getObject("value", Struct.class).getAttributes();
        assertFalse(result.wasNull());
        assertEquals(5, attributes.length);
        assertEquals("abc", attributes[0]);
        assertInstanceOf(java.sql.Timestamp.class, attributes[1]);
        assertEquals(result.getObject("ts"), attributes[1]);
        assertArrayEquals(
            new Object[] {7}, assertInstanceOf(Struct.class, attributes[2]).getAttributes());
        assertArrayEquals(
            new Object[] {1, 2},
            (Object[]) assertInstanceOf(Array.class, attributes[3]).getArray());
        assertNull(attributes[4]);
        assertFalse(result.wasNull());
      }
    }
  }

  @Test
  public void testArrayOfStructsReturnsStructElements() throws SQLException {
    Field element =
        new Field(
            "$data$",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            List.of(Field.nullable("count", new ArrowType.Int(32, true))));
    Field field = new Field("values", FieldType.nullable(new ArrowType.List()), List.of(element));
    try (BufferAllocator allocator = new RootAllocator();
        VectorSchemaRoot root = VectorSchemaRoot.create(new Schema(List.of(field)), allocator)) {
      root.allocateNew();
      ListVector lists = (ListVector) root.getVector("values");
      StructVector elements = (StructVector) lists.getDataVector();
      lists.startNewValue(0);
      elements.getChild("count", IntVector.class).setSafe(0, 1);
      elements.setIndexDefined(0);
      elements.setNull(1);
      lists.endValue(0, 2);
      root.setRowCount(1);

      try (ResultSet result = ArrowFlightJdbcVectorSchemaRootResultSet.fromVectorSchemaRoot(root)) {
        assertTrue(result.next());
        Array array = result.getArray(1);
        assertEquals(java.sql.Types.STRUCT, array.getBaseType());
        Object[] values = (Object[]) array.getArray();
        assertEquals(2, values.length);
        assertArrayEquals(
            new Object[] {1}, assertInstanceOf(Struct.class, values[0]).getAttributes());
        assertNull(values[1]);
        assertEquals("[{\"count\":1},null]", array.toString());
      }
    }
  }

  /**
   * Tests whether the {@link ArrowFlightJdbcDriver} can run a query successfully.
   *
   * @throws Exception If the connection fails to be established.
   */
  @Test
  public void testShouldRunSelectQuery() throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {
      CoreMockedSqlProducers.assertLegacyRegularSqlResultSet(resultSet);
    }
  }

  @Test
  public void testShouldExecuteQueryNotBlockIfClosedBeforeEnd() throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {

      for (int i = 0; i < 7500; i++) {
        assertTrue(resultSet.next());
      }
    }
  }

  /**
   * Tests whether the {@link ArrowFlightJdbcDriver} query only returns only the amount of value set
   * by {@link org.apache.calcite.avatica.AvaticaStatement#setMaxRows(int)}.
   *
   * @throws Exception If the connection fails to be established.
   */
  @Test
  public void testShouldRunSelectQuerySettingMaxRowLimit() throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {

      final int maxRowsLimit = 3;
      statement.setMaxRows(maxRowsLimit);

      assertThat(statement.getMaxRows(), is(maxRowsLimit));

      int count = 0;
      int columns = 6;
      for (; resultSet.next(); count++) {
        for (int column = 1; column <= columns; column++) {
          resultSet.getObject(column);
        }
        assertThat("Test Name #" + count, is(resultSet.getString(2)));
      }

      assertThat(maxRowsLimit, is(count));
    }
  }

  /**
   * Tests whether the {@link ArrowFlightJdbcDriver} fails upon attempting to run an invalid query.
   *
   * @throws Exception If the connection fails to be established.
   */
  @Test
  public void testShouldThrowExceptionUponAttemptingToExecuteAnInvalidSelectQuery() {
    assertThrows(
        SQLException.class,
        () -> {
          try (Statement statement = connection.createStatement();
              ResultSet resultSet = statement.executeQuery("SELECT * FROM SHOULD-FAIL")) {
            fail();
          }
        });
  }

  /**
   * Tests whether the {@link ArrowFlightJdbcDriver} query only returns only the amount of value set
   * by {@link org.apache.calcite.avatica.AvaticaStatement#setLargeMaxRows(long)} (int)}.
   *
   * @throws Exception If the connection fails to be established.
   */
  @Test
  public void testShouldRunSelectQuerySettingLargeMaxRowLimit() throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {
      final long maxRowsLimit = 3;
      statement.setLargeMaxRows(maxRowsLimit);

      assertThat(statement.getLargeMaxRows(), is(maxRowsLimit));

      int count = 0;
      int columns = resultSet.getMetaData().getColumnCount();
      for (; resultSet.next(); count++) {
        for (int column = 1; column <= columns; column++) {
          resultSet.getObject(column);
        }
        assertEquals("Test Name #" + count, resultSet.getString(2));
      }

      assertEquals(maxRowsLimit, count);
    }
  }

  @Test
  public void testColumnCountShouldRemainConsistentForResultSetThroughoutEntireDuration()
      throws SQLException {
    final Set<Integer> counts = new HashSet<>();
    try (final Statement statement = connection.createStatement();
        final ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {
      while (resultSet.next()) {
        counts.add(resultSet.getMetaData().getColumnCount());
      }
    }
    assertThat(counts, is(ImmutableSet.of(6)));
  }

  /**
   * Tests whether the {@link ArrowFlightJdbcDriver} close the statement after complete ResultSet
   * when call {@link org.apache.calcite.avatica.AvaticaStatement#closeOnCompletion()}.
   *
   * @throws Exception If the connection fails to be established.
   */
  @Test
  public void testShouldCloseStatementWhenIsCloseOnCompletion() throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {

      statement.closeOnCompletion();

      resultSetNextUntilDone(resultSet);

      assertThat(statement.isClosed(), is(true));
    }
  }

  @Test
  public void testCloseOnCompletionUnregistersDirectStatementWhenResultSetClosedEarly()
      throws Exception {
    try (Statement statement = connection.createStatement()) {
      final ResultSet resultSet =
          statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD);
      statement.closeOnCompletion();
      assertThat(((ArrowFlightConnection) connection).isStatementOwner(statement), is(true));

      resultSet.close();

      assertThat(statement.isClosed(), is(true));
      assertThat(((ArrowFlightConnection) connection).isStatementOwner(statement), is(false));
    }
  }

  @Test
  public void testCloseOnCompletionUnregistersPreparedStatementWhenResultSetClosedEarly()
      throws Exception {
    try (PreparedStatement statement =
        connection.prepareStatement(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {
      final ResultSet resultSet = statement.executeQuery();
      statement.closeOnCompletion();
      assertThat(((ArrowFlightConnection) connection).isStatementOwner(statement), is(true));

      resultSet.close();

      assertThat(statement.isClosed(), is(true));
      assertThat(((ArrowFlightConnection) connection).isStatementOwner(statement), is(false));
    }
  }

  /**
   * Tests whether the {@link ArrowFlightJdbcDriver} close the statement after complete ResultSet
   * with max rows limit when call {@link
   * org.apache.calcite.avatica.AvaticaStatement#closeOnCompletion()}.
   *
   * @throws Exception If the connection fails to be established.
   */
  @Test
  public void testShouldCloseStatementWhenIsCloseOnCompletionWithMaxRowsLimit() throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {

      final long maxRowsLimit = 3;
      statement.setLargeMaxRows(maxRowsLimit);
      statement.closeOnCompletion();

      resultSetNextUntilDone(resultSet);

      assertThat(statement.isClosed(), is(true));
    }
  }

  /**
   * Tests whether the {@link ArrowFlightJdbcDriver} not close the statement after complete
   * ResultSet with max rows limit when call {@link
   * org.apache.calcite.avatica.AvaticaStatement#closeOnCompletion()}.
   *
   * @throws Exception If the connection fails to be established.
   */
  @Test
  public void testShouldNotCloseStatementWhenIsNotCloseOnCompletionWithMaxRowsLimit()
      throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {

      final long maxRowsLimit = 3;
      statement.setLargeMaxRows(maxRowsLimit);

      assertThat(statement.isClosed(), is(false));
      resultSetNextUntilDone(resultSet);
      assertThat(resultSet.isClosed(), is(false));
      assertThat(resultSet, is(instanceOf(ArrowFlightJdbcFlightStreamResultSet.class)));
    }
  }

  @Test
  public void testShouldCancelQueryUponCancelAfterQueryingResultSet() throws SQLException {
    try (final Statement statement = connection.createStatement();
        final ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {
      final int column = RANDOM.nextInt(resultSet.getMetaData().getColumnCount()) + 1;
      assertThat(resultSet.isClosed(), is(false));
      assertThat(resultSet.next(), is(true));
      assertDoesNotThrow(() -> resultSet.getObject(column));
      statement.cancel();
      // Should reset `ResultSet`; keep both `ResultSet` and `Connection` open.
      assertThat(statement.isClosed(), is(false));
      assertThat(resultSet.isClosed(), is(false));
      assertThat(resultSet.getMetaData().getColumnCount(), is(0));
    }
  }

  @Test
  public void testShouldInterruptFlightStreamsIfQueryIsCancelledMidQuerying()
      throws SQLException, InterruptedException {
    try (final Statement statement = connection.createStatement()) {
      final CountDownLatch executed = new CountDownLatch(1);
      final CountDownLatch canceled = new CountDownLatch(1);
      final Set<Exception> exceptions = synchronizedSet(new HashSet<>(1));
      final Thread thread =
          new Thread(
              () -> {
                try (final ResultSet resultSet =
                    statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {
                  final int cachedColumnCount = resultSet.getMetaData().getColumnCount();
                  executed.countDown();
                  canceled.await();
                  while (resultSet.next()) {
                    resultSet.getObject(RANDOM.nextInt(cachedColumnCount) + 1);
                  }
                } catch (final SQLException | InterruptedException e) {
                  exceptions.add(e);
                } finally {
                  executed.countDown();
                }
              });
      thread.setName("Test Case: interrupt query execution before first retrieval");
      thread.start();
      // Cancel only after executeQuery returns, so the cancellation lands before the first
      // retrieval instead of racing with query execution.
      executed.await();
      try {
        statement.cancel();
      } finally {
        canceled.countDown();
      }
      thread.join();
      assertThat(
          exceptions.stream()
              .map(Exception::getMessage)
              .map(StringBuilder::new)
              .reduce(StringBuilder::append)
              .orElseThrow(IllegalArgumentException::new)
              .toString(),
          is("Statement canceled"));
    }
  }

  @Test
  public void
      testShouldInterruptFlightStreamsIfQueryIsCancelledMidProcessingForTimeConsumingQueries()
          throws SQLException, InterruptedException {
    final String query = CoreMockedSqlProducers.LEGACY_CANCELLATION_SQL_CMD;
    try (final Statement statement = connection.createStatement()) {
      final Set<Exception> exceptions = synchronizedSet(new HashSet<>(1));
      final Thread thread =
          new Thread(
              () -> {
                try (final ResultSet ignored = statement.executeQuery(query)) {
                  fail();
                } catch (final SQLException e) {
                  exceptions.add(e);
                }
              });
      thread.setName("Test Case: interrupt query execution mid-process");
      thread.setPriority(Thread.MAX_PRIORITY);
      thread.start();
      Thread.sleep(5000); // Let the other thread attempt to retrieve results.
      statement.cancel();
      thread.join();
      assertThat(
          exceptions.stream()
              .map(Exception::getMessage)
              .map(StringBuilder::new)
              .reduce(StringBuilder::append)
              .orElseThrow(IllegalStateException::new)
              .toString(),
          anyOf(
              is(format("Error while executing SQL \"%s\": Query canceled", query)),
              allOf(
                  containsString(format("Error while executing SQL \"%s\"", query)),
                  anyOf(containsString("CANCELLED"), containsString("Cancelling")))));
    }
  }

  @Test
  public void testShouldInterruptFlightStreamsIfQueryTimeoutIsOver() throws SQLException {
    final String query = CoreMockedSqlProducers.LEGACY_CANCELLATION_SQL_CMD;
    final int timeoutValue = 2;
    final String timeoutUnit = "SECONDS";
    try (final Statement statement = connection.createStatement()) {
      statement.setQueryTimeout(timeoutValue);
      final Set<Exception> exceptions = new HashSet<>(1);
      try {
        statement.executeQuery(query);
      } catch (final Exception e) {
        exceptions.add(e);
      }
      final Throwable comparisonCause =
          exceptions.stream().findFirst().orElseThrow(RuntimeException::new).getCause().getCause();
      assertThat(comparisonCause, is(instanceOf(SQLTimeoutException.class)));
      assertThat(
          comparisonCause.getMessage(),
          is(format("Query timed out after %d %s", timeoutValue, timeoutUnit)));
    }
  }

  @Test
  public void testFlightStreamsQueryShouldNotTimeout() throws SQLException {
    final String query = CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD;
    final int timeoutValue = 5;
    try (Statement statement = connection.createStatement()) {
      statement.setQueryTimeout(timeoutValue);
      try (ResultSet resultSet = statement.executeQuery(query)) {
        CoreMockedSqlProducers.assertLegacyRegularSqlResultSet(resultSet);
      }
    }
  }

  @Test
  public void testPartitionedFlightServer() throws Exception {
    // Arrange
    final Schema schema =
        new Schema(
            Arrays.asList(Field.nullablePrimitive("int_column", new ArrowType.Int(32, true))));
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot firstPartition = VectorSchemaRoot.create(schema, allocator);
        VectorSchemaRoot secondPartition = VectorSchemaRoot.create(schema, allocator)) {
      firstPartition.setRowCount(1);
      ((IntVector) firstPartition.getVector(0)).set(0, 1);
      secondPartition.setRowCount(1);
      ((IntVector) secondPartition.getVector(0)).set(0, 2);

      // Construct the data-only nodes first.
      FlightProducer firstProducer =
          new PartitionedFlightSqlProducer.DataOnlyFlightSqlProducer(
              new Ticket("first".getBytes(StandardCharsets.UTF_8)), firstPartition);
      FlightProducer secondProducer =
          new PartitionedFlightSqlProducer.DataOnlyFlightSqlProducer(
              new Ticket("second".getBytes(StandardCharsets.UTF_8)), secondPartition);

      final FlightServer.Builder firstBuilder =
          FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), firstProducer);

      final FlightServer.Builder secondBuilder =
          FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), secondProducer);

      // Run the data-only nodes so that we can get the Locations they are running at.
      try (FlightServer firstServer = firstBuilder.build();
          FlightServer secondServer = secondBuilder.build()) {
        firstServer.start();
        secondServer.start();
        final FlightEndpoint firstEndpoint =
            new FlightEndpoint(
                new Ticket("first".getBytes(StandardCharsets.UTF_8)), firstServer.getLocation());

        final FlightEndpoint secondEndpoint =
            new FlightEndpoint(
                new Ticket("second".getBytes(StandardCharsets.UTF_8)), secondServer.getLocation());

        // Finally start the root node.
        try (final PartitionedFlightSqlProducer rootProducer =
                new PartitionedFlightSqlProducer(schema, firstEndpoint, secondEndpoint);
            FlightServer rootServer =
                FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), rootProducer)
                    .build()
                    .start();
            Connection newConnection =
                DriverManager.getConnection(
                    String.format(
                        "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false",
                        rootServer.getLocation().getUri().getHost(), rootServer.getPort()));
            Statement newStatement = newConnection.createStatement();
            // Act
            ResultSet result = newStatement.executeQuery("Select partitioned_data")) {
          List<Integer> resultData = new ArrayList<>();
          while (result.next()) {
            resultData.add(result.getInt(1));
          }

          // Assert
          assertEquals(
              firstPartition.getRowCount() + secondPartition.getRowCount(), resultData.size());
          assertTrue(resultData.contains(((IntVector) firstPartition.getVector(0)).get(0)));
          assertTrue(resultData.contains(((IntVector) secondPartition.getVector(0)).get(0)));
        }
      }
    }
  }

  @Test
  public void testPartitionedFlightServerIgnoreFailure() throws Exception {
    final Schema schema =
        new Schema(
            Collections.singletonList(
                Field.nullablePrimitive("int_column", new ArrowType.Int(32, true))));
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE)) {
      final FlightEndpoint firstEndpoint =
          new FlightEndpoint(
              new Ticket("first".getBytes(StandardCharsets.UTF_8)),
              Location.forGrpcInsecure("127.0.0.2", 1234),
              Location.forGrpcInsecure("127.0.0.3", 1234));

      try (final PartitionedFlightSqlProducer rootProducer =
              new PartitionedFlightSqlProducer(schema, firstEndpoint);
          FlightServer rootServer =
              FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), rootProducer)
                  .build()
                  .start();
          Connection newConnection =
              DriverManager.getConnection(
                  String.format(
                      "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false",
                      rootServer.getLocation().getUri().getHost(), rootServer.getPort()));
          Statement newStatement = newConnection.createStatement()) {
        final SQLException e =
            assertThrows(
                SQLException.class,
                () -> {
                  ResultSet result = newStatement.executeQuery("Select partitioned_data");
                  while (result.next()) {}
                });
        final Throwable cause = e.getCause();
        assertTrue(cause instanceof FlightRuntimeException);
        final FlightRuntimeException fre = (FlightRuntimeException) cause;
        assertEquals(FlightStatusCode.UNAVAILABLE, fre.status().code());
      }
    }
  }

  @Test
  public void testEndpointFailureDoesNotCloseSession() throws Exception {
    final Schema schema =
        new Schema(
            Collections.singletonList(
                Field.nullablePrimitive("int_column", new ArrowType.Int(32, true))));
    final AtomicInteger closeSessionCount = new AtomicInteger();
    final FlightProducer dataProducer =
        new PartitionedFlightSqlProducer.DataOnlyFlightSqlProducer(
            new Ticket("first".getBytes(StandardCharsets.UTF_8)), null) {
          @Override
          public void doAction(
              CallContext context, Action action, StreamListener<Result> listener) {
            if (action.getType().equals(FlightConstants.CLOSE_SESSION.getType())) {
              closeSessionCount.incrementAndGet();
            }
            super.doAction(context, action, listener);
          }
        };
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        FlightServer dataServer =
            FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), dataProducer)
                .build()
                .start()) {
      final FlightEndpoint endpoint =
          new FlightEndpoint(
              new Ticket("wrong".getBytes(StandardCharsets.UTF_8)), dataServer.getLocation());

      try (final PartitionedFlightSqlProducer rootProducer =
              new PartitionedFlightSqlProducer(schema, endpoint);
          FlightServer rootServer =
              FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), rootProducer)
                  .build()
                  .start();
          Connection newConnection =
              DriverManager.getConnection(
                  String.format(
                      "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false",
                      rootServer.getLocation().getUri().getHost(), rootServer.getPort()));
          Statement newStatement = newConnection.createStatement()) {
        assertThrows(
            SQLException.class,
            () -> {
              ResultSet result = newStatement.executeQuery("Select partitioned_data");
              while (result.next()) {}
            });
      }

      assertEquals(0, closeSessionCount.get());
    }
  }

  @Test
  public void testPartitionedFlightServerAllFailure() throws Exception {
    // Arrange
    final Schema schema =
        new Schema(
            Collections.singletonList(
                Field.nullablePrimitive("int_column", new ArrowType.Int(32, true))));
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot firstPartition = VectorSchemaRoot.create(schema, allocator)) {
      firstPartition.setRowCount(1);
      ((IntVector) firstPartition.getVector(0)).set(0, 1);

      // Construct the data-only nodes first.
      FlightProducer firstProducer =
          new PartitionedFlightSqlProducer.DataOnlyFlightSqlProducer(
              new Ticket("first".getBytes(StandardCharsets.UTF_8)), firstPartition);

      final FlightServer.Builder firstBuilder =
          FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), firstProducer);

      // Run the data-only nodes so that we can get the Locations they are running at.
      try (FlightServer firstServer = firstBuilder.build()) {
        firstServer.start();
        final Location badLocation = Location.forGrpcInsecure("127.0.0.2", 1234);
        final FlightEndpoint firstEndpoint =
            new FlightEndpoint(
                new Ticket("first".getBytes(StandardCharsets.UTF_8)),
                badLocation,
                firstServer.getLocation());

        // Finally start the root node.
        try (final PartitionedFlightSqlProducer rootProducer =
                new PartitionedFlightSqlProducer(schema, firstEndpoint);
            FlightServer rootServer =
                FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), rootProducer)
                    .build()
                    .start();
            Connection newConnection =
                DriverManager.getConnection(
                    String.format(
                        "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false",
                        rootServer.getLocation().getUri().getHost(), rootServer.getPort()));
            Statement newStatement = newConnection.createStatement();
            // Act
            ResultSet result = newStatement.executeQuery("Select partitioned_data")) {
          List<Integer> resultData = new ArrayList<>();
          while (result.next()) {
            resultData.add(result.getInt(1));
          }

          // Assert
          assertEquals(firstPartition.getRowCount(), resultData.size());
          assertTrue(resultData.contains(((IntVector) firstPartition.getVector(0)).get(0)));
        }
      }
    }
  }

  @Test
  public void testFallbackFlightServer() throws Exception {
    final Schema schema =
        new Schema(
            Collections.singletonList(Field.nullable("int_column", Types.MinorType.INT.getType())));
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot resultData = VectorSchemaRoot.create(schema, allocator)) {
      resultData.setRowCount(1);
      ((IntVector) resultData.getVector(0)).set(0, 1);

      try (final FallbackFlightSqlProducer rootProducer =
              new FallbackFlightSqlProducer(resultData);
          FlightServer rootServer =
              FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), rootProducer)
                  .build()
                  .start();
          Connection newConnection =
              DriverManager.getConnection(
                  String.format(
                      "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false",
                      rootServer.getLocation().getUri().getHost(), rootServer.getPort()));
          Statement newStatement = newConnection.createStatement();
          ResultSet result = newStatement.executeQuery("fallback")) {
        List<Integer> actualData = new ArrayList<>();
        while (result.next()) {
          actualData.add(result.getInt(1));
        }

        // Assert
        assertEquals(resultData.getRowCount(), actualData.size());
        assertTrue(actualData.contains(((IntVector) resultData.getVector(0)).get(0)));
      }
    }
  }

  @Test
  public void testFallbackSecondFlightServer() throws Exception {
    final Schema schema =
        new Schema(
            Collections.singletonList(Field.nullable("int_column", Types.MinorType.INT.getType())));
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot resultData = VectorSchemaRoot.create(schema, allocator)) {
      resultData.setRowCount(1);
      ((IntVector) resultData.getVector(0)).set(0, 1);

      try (final FallbackFlightSqlProducer rootProducer =
              new FallbackFlightSqlProducer(resultData);
          FlightServer rootServer =
              FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), rootProducer)
                  .build()
                  .start();
          Connection newConnection =
              DriverManager.getConnection(
                  String.format(
                      "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false",
                      rootServer.getLocation().getUri().getHost(), rootServer.getPort()));
          Statement newStatement = newConnection.createStatement();
          ResultSet result = newStatement.executeQuery("fallback with error")) {
        List<Integer> actualData = new ArrayList<>();
        while (result.next()) {
          actualData.add(result.getInt(1));
        }

        // Assert
        assertEquals(resultData.getRowCount(), actualData.size());
        assertTrue(actualData.contains(((IntVector) resultData.getVector(0)).get(0)));
      }
    }
  }

  @Test
  public void testFallbackUnresolvableFlightServer() throws Exception {
    final Schema schema =
        new Schema(
            Collections.singletonList(Field.nullable("int_column", Types.MinorType.INT.getType())));
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot resultData = VectorSchemaRoot.create(schema, allocator)) {
      resultData.setRowCount(1);
      ((IntVector) resultData.getVector(0)).set(0, 1);

      try (final FallbackFlightSqlProducer rootProducer =
              new FallbackFlightSqlProducer(resultData);
          FlightServer rootServer =
              FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), rootProducer)
                  .build()
                  .start();
          Connection newConnection =
              DriverManager.getConnection(
                  String.format(
                      "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false",
                      rootServer.getLocation().getUri().getHost(), rootServer.getPort()))) {
        // This first attempt should take a measurable amount of time.
        long start = System.nanoTime();
        try (Statement newStatement = newConnection.createStatement()) {
          try (ResultSet result = newStatement.executeQuery("fallback with unresolvable")) {
            List<Integer> actualData = new ArrayList<>();
            while (result.next()) {
              actualData.add(result.getInt(1));
            }

            // Assert
            assertEquals(resultData.getRowCount(), actualData.size());
            assertTrue(actualData.contains(((IntVector) resultData.getVector(0)).get(0)));
          }
        }
        long attempt1 = System.nanoTime();
        double elapsedMs = (attempt1 - start) / 1_000_000.;
        assertTrue(
            elapsedMs >= 5000.,
            String.format(
                "Expected first attempt to hit the timeout, but only %f ms elapsed", elapsedMs));

        // Once the client cache is implemented (GH-661), this second attempt should take less time,
        // since the failure from before should be cached.
        start = System.nanoTime();
        try (Statement newStatement = newConnection.createStatement()) {
          try (ResultSet result = newStatement.executeQuery("fallback with unresolvable")) {
            List<Integer> actualData = new ArrayList<>();
            while (result.next()) {
              actualData.add(result.getInt(1));
            }

            // Assert
            assertEquals(resultData.getRowCount(), actualData.size());
            assertTrue(actualData.contains(((IntVector) resultData.getVector(0)).get(0)));
          }
        }
        attempt1 = System.nanoTime();
        elapsedMs = (attempt1 - start) / 1_000_000.;
        assertTrue(
            elapsedMs < 5000.,
            String.format("Expected second attempt to be faster, but %f ms elapsed", elapsedMs));
      }
    }
  }

  @Test
  public void testFallbackUnresolvableFlightServerDisableCache() throws Exception {
    final Schema schema =
        new Schema(
            Collections.singletonList(Field.nullable("int_column", Types.MinorType.INT.getType())));
    try (BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
        VectorSchemaRoot resultData = VectorSchemaRoot.create(schema, allocator)) {
      resultData.setRowCount(1);
      ((IntVector) resultData.getVector(0)).set(0, 1);

      try (final FallbackFlightSqlProducer rootProducer =
              new FallbackFlightSqlProducer(resultData);
          FlightServer rootServer =
              FlightServer.builder(allocator, forGrpcInsecure("localhost", 0), rootProducer)
                  .build()
                  .start();
          Connection newConnection =
              DriverManager.getConnection(
                  String.format(
                      "jdbc:arrow-flight-sql://%s:%d/?useEncryption=false&useClientCache=false",
                      rootServer.getLocation().getUri().getHost(), rootServer.getPort()))) {
        // This first attempt should take a measurable amount of time.
        long start = System.nanoTime();
        try (Statement newStatement = newConnection.createStatement()) {
          try (ResultSet result = newStatement.executeQuery("fallback with unresolvable")) {
            List<Integer> actualData = new ArrayList<>();
            while (result.next()) {
              actualData.add(result.getInt(1));
            }

            // Assert
            assertEquals(resultData.getRowCount(), actualData.size());
            assertTrue(actualData.contains(((IntVector) resultData.getVector(0)).get(0)));
          }
        }
        long attempt1 = System.nanoTime();
        double elapsedMs = (attempt1 - start) / 1_000_000.;
        assertTrue(
            elapsedMs >= 5000.,
            String.format(
                "Expected first attempt to hit the timeout, but only %f ms elapsed", elapsedMs));

        // This second attempt should take a long time still, since we disabled the cache.
        start = System.nanoTime();
        try (Statement newStatement = newConnection.createStatement()) {
          try (ResultSet result = newStatement.executeQuery("fallback with unresolvable")) {
            List<Integer> actualData = new ArrayList<>();
            while (result.next()) {
              actualData.add(result.getInt(1));
            }

            // Assert
            assertEquals(resultData.getRowCount(), actualData.size());
            assertTrue(actualData.contains(((IntVector) resultData.getVector(0)).get(0)));
          }
        }
        attempt1 = System.nanoTime();
        elapsedMs = (attempt1 - start) / 1_000_000.;
        assertTrue(
            elapsedMs >= 5000.,
            String.format(
                "Expected second attempt to hit the timeout, but only %f ms elapsed", elapsedMs));
      }
    }
  }

  @Test
  public void testShouldRunSelectQueryWithEmptyVectorsEmbedded() throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_WITH_EMPTY_SQL_CMD)) {
      long rowCount = 0;
      while (resultSet.next()) {
        ++rowCount;
      }
      assertEquals(2, rowCount);
    }
  }

  private static ArrowBuf metadata(BufferAllocator allocator, int value) {
    ArrowBuf buffer = allocator.buffer(1);
    buffer.writeByte(value);
    return buffer;
  }

  @Test
  public void testQueryTimeoutAfterProgressMetadata() throws Exception {
    final Schema schema =
        new Schema(Collections.singletonList(Field.nullable("id", Types.MinorType.INT.getType())));
    final String query = "select delayed first batch";
    CountDownLatch release = new CountDownLatch(1);
    PRODUCER.addSelectQuery(
        query,
        schema,
        List.of(
            listener -> {
              try (BufferAllocator allocator = new RootAllocator();
                  VectorSchemaRoot data = VectorSchemaRoot.create(schema, allocator)) {
                listener.start(data);
                listener.putMetadata(metadata(allocator, 1));
                release.await(30, TimeUnit.SECONDS);
                if (!listener.isCancelled()) {
                  ((IntVector) data.getVector(0)).setSafe(0, 10);
                  data.setRowCount(1);
                  listener.putNext();
                }
              } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
              } finally {
                listener.completed();
              }
            }));
    try (Statement statement = connection.createStatement()) {
      statement.setQueryTimeout(1);
      try {
        SQLException error = assertThrows(SQLException.class, () -> statement.executeQuery(query));
        assertThat(error.getCause().getCause(), is(instanceOf(SQLTimeoutException.class)));
      } finally {
        release.countDown();
      }
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void testBatchMetadata(boolean withRows) throws Exception {
    final Schema schema =
        new Schema(Collections.singletonList(Field.nullable("id", Types.MinorType.INT.getType())));
    final String query = withRows ? "select batch metadata" : "select empty batch metadata";
    PRODUCER.addSelectQuery(
        query,
        schema,
        List.of(
            listener -> {
              try (BufferAllocator allocator = new RootAllocator();
                  VectorSchemaRoot data = VectorSchemaRoot.create(schema, allocator)) {
                listener.start(data);
                if (withRows) {
                  IntVector ids = (IntVector) data.getVector(0);
                  ids.setSafe(0, 10);
                  ids.setSafe(1, 20);
                  data.setRowCount(2);
                  listener.putNext(metadata(allocator, 42));
                  listener.putMetadata(metadata(allocator, 43));
                  listener.putMetadata(metadata(allocator, 44));
                  data.setRowCount(1);
                  listener.putNext();
                }
                listener.putMetadata(metadata(allocator, 99));
              } finally {
                listener.completed();
              }
            },
            listener -> {
              try (BufferAllocator allocator = new RootAllocator()) {
                listener.putMetadata(metadata(allocator, 98));
              } finally {
                listener.completed();
              }
            },
            FlightProducer.ServerStreamListener::completed));
    try (Statement statement = connection.createStatement();
        ResultSet result = statement.executeQuery(query)) {
      ArrowFlightJdbcFlightStreamResultSet flight =
          result.unwrap(ArrowFlightJdbcFlightStreamResultSet.class);
      if (withRows) {
        assertTrue(result.next());
        assertEquals(10, result.getInt(1));
        byte[] first = flight.getCurrentBatchMetadata();
        assertArrayEquals(new byte[] {42}, first);
        first[0] = 0;
        assertTrue(result.next());
        assertEquals(20, result.getInt(1));
        assertArrayEquals(new byte[] {42}, flight.getCurrentBatchMetadata());
        List<byte[]> snapshot = flight.getLatestMetadataByEndpoint();
        assertTrue(result.next());
        assertNull(flight.getCurrentBatchMetadata());
        assertArrayEquals(new byte[] {42}, snapshot.get(0));
        assertArrayEquals(new byte[] {44}, flight.getLatestMetadataByEndpoint().get(0));
      }
      assertFalse(result.next());
      assertNull(flight.getCurrentBatchMetadata());
      List<byte[]> trailers = flight.getLatestMetadataByEndpoint();
      assertEquals(3, trailers.size());
      assertArrayEquals(new byte[] {99}, trailers.get(0));
      assertArrayEquals(new byte[] {98}, trailers.get(1));
      assertNull(trailers.get(2));
      trailers.get(1)[0] = 0;
      assertFalse(result.next());
      assertArrayEquals(new byte[] {98}, flight.getLatestMetadataByEndpoint().get(1));
    }
  }

  @Test
  public void testBatchMetadataAfterCloseOnCompletion() throws Exception {
    final Schema schema =
        new Schema(Collections.singletonList(Field.nullable("id", Types.MinorType.INT.getType())));
    final String query = "select trailer with close on completion";
    PRODUCER.addSelectQuery(
        query,
        schema,
        List.of(
            listener -> {
              try (BufferAllocator allocator = new RootAllocator();
                  VectorSchemaRoot data = VectorSchemaRoot.create(schema, allocator)) {
                listener.start(data);
                ((IntVector) data.getVector(0)).setSafe(0, 10);
                data.setRowCount(1);
                listener.putNext();
                listener.putMetadata(metadata(allocator, 99));
              } finally {
                listener.completed();
              }
            }));
    try (Statement statement = connection.createStatement()) {
      statement.closeOnCompletion();
      try (ResultSet result = statement.executeQuery(query)) {
        ArrowFlightJdbcFlightStreamResultSet flight =
            result.unwrap(ArrowFlightJdbcFlightStreamResultSet.class);
        assertTrue(result.next());
        assertFalse(result.next());
        assertTrue(statement.isClosed());
        assertTrue(result.isClosed());
        List<byte[]> trailers = flight.getLatestMetadataByEndpoint();
        assertEquals(1, trailers.size());
        assertArrayEquals(new byte[] {99}, trailers.get(0));
        trailers.get(0)[0] = 0;
        assertArrayEquals(new byte[] {99}, flight.getLatestMetadataByEndpoint().get(0));
      }
    }
  }

  @Test
  public void testResultSetAppMetadata() throws Exception {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet =
            statement.executeQuery(CoreMockedSqlProducers.LEGACY_REGULAR_SQL_CMD)) {
      assertArrayEquals(
          ((ArrowFlightJdbcFlightStreamResultSet) resultSet).getAppMetadata(),
          "foo".getBytes(StandardCharsets.UTF_8));
    }
  }

  @Test
  public void testSelectQueryWithUuidColumn() throws SQLException {
    // Expectations
    final int expectedRowCount = 4;
    final UUID[] expectedUuids =
        new UUID[] {
          CoreMockedSqlProducers.UUID_1,
          CoreMockedSqlProducers.UUID_2,
          CoreMockedSqlProducers.UUID_3,
          null
        };

    final Integer[] expectedIds = new Integer[] {1, 2, 3, 4};

    final List<UUID> actualUuids = new ArrayList<>(expectedRowCount);
    final List<Integer> actualIds = new ArrayList<>(expectedRowCount);

    // Query
    int actualRowCount = 0;
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UUID_SQL_CMD)) {
      for (; resultSet.next(); actualRowCount++) {
        actualIds.add((Integer) resultSet.getObject("id"));
        actualUuids.add((UUID) resultSet.getObject("uuid_col"));
      }
    }

    // Assertions
    int finalActualRowCount = actualRowCount;
    assertAll(
        "UUID ResultSet values are as expected",
        () -> assertThat(finalActualRowCount, is(equalTo(expectedRowCount))),
        () -> assertThat(actualIds.toArray(new Integer[0]), is(expectedIds)),
        () -> assertThat(actualUuids.toArray(new UUID[0]), is(expectedUuids)));
  }

  @Test
  public void testGetObjectReturnsUuid() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UUID_SQL_CMD)) {
      resultSet.next();
      Object result = resultSet.getObject("uuid_col");
      assertThat(result, instanceOf(UUID.class));
      assertThat(result, is(CoreMockedSqlProducers.UUID_1));
    }
  }

  @Test
  public void testGetObjectByIndexReturnsUuid() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UUID_SQL_CMD)) {
      resultSet.next();
      Object result = resultSet.getObject(2);
      assertThat(result, instanceOf(UUID.class));
      assertThat(result, is(CoreMockedSqlProducers.UUID_1));
    }
  }

  @Test
  public void testGetStringReturnsHyphenatedFormat() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UUID_SQL_CMD)) {
      resultSet.next();
      String result = resultSet.getString("uuid_col");
      assertThat(result, is(CoreMockedSqlProducers.UUID_1.toString()));
    }
  }

  @Test
  public void testGetBytesReturns16ByteArray() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UUID_SQL_CMD)) {
      resultSet.next();
      byte[] result = resultSet.getBytes("uuid_col");
      assertThat(result.length, is(16));
      assertThat(result, is(UuidUtility.getBytesFromUUID(CoreMockedSqlProducers.UUID_1)));
    }
  }

  @Test
  public void testNullUuidHandling() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UUID_SQL_CMD)) {
      // Skip to row 4 which has NULL UUID
      resultSet.next(); // row 1
      resultSet.next(); // row 2
      resultSet.next(); // row 3
      resultSet.next(); // row 4 (NULL UUID)

      Object objResult = resultSet.getObject("uuid_col");
      assertThat(objResult, nullValue());
      assertThat(resultSet.wasNull(), is(true));

      String strResult = resultSet.getString("uuid_col");
      assertThat(strResult, nullValue());
      assertThat(resultSet.wasNull(), is(true));

      byte[] bytesResult = resultSet.getBytes("uuid_col");
      assertThat(bytesResult, nullValue());
      assertThat(resultSet.wasNull(), is(true));
    }
  }

  @Test
  public void testMultipleUuidRows() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UUID_SQL_CMD)) {
      resultSet.next();
      assertThat(resultSet.getObject("uuid_col"), is(CoreMockedSqlProducers.UUID_1));

      resultSet.next();
      assertThat(resultSet.getObject("uuid_col"), is(CoreMockedSqlProducers.UUID_2));

      resultSet.next();
      assertThat(resultSet.getObject("uuid_col"), is(CoreMockedSqlProducers.UUID_3));

      resultSet.next();
      assertThat(resultSet.getObject("uuid_col"), nullValue());
    }
  }

  @Test
  public void testUuidExtensionTypeInSchema() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UUID_SQL_CMD)) {
      ResultSetMetaData metaData = resultSet.getMetaData();

      assertThat(metaData.getColumnCount(), is(2));
      assertThat(metaData.getColumnName(1), is("id"));
      assertThat(metaData.getColumnName(2), is("uuid_col"));

      assertThat(metaData.getColumnType(2), is(java.sql.Types.OTHER));
    }
  }

  @Test
  public void testPreparedStatementWithUuidParameter() throws SQLException {
    try (PreparedStatement pstmt =
        connection.prepareStatement(CoreMockedSqlProducers.UUID_PREPARED_SELECT_SQL_CMD)) {
      pstmt.setObject(1, CoreMockedSqlProducers.UUID_1);
      try (ResultSet rs = pstmt.executeQuery()) {
        rs.next();
        assertThat(rs.getObject("uuid_col"), is(CoreMockedSqlProducers.UUID_1));
      }
    }
  }

  @Test
  public void testPreparedStatementWithUuidStringParameter() throws SQLException {
    try (PreparedStatement pstmt =
        connection.prepareStatement(CoreMockedSqlProducers.UUID_PREPARED_SELECT_SQL_CMD)) {
      pstmt.setString(1, CoreMockedSqlProducers.UUID_1.toString());
      try (ResultSet rs = pstmt.executeQuery()) {
        rs.next();
        assertThat(rs.getObject("uuid_col"), is(CoreMockedSqlProducers.UUID_1));
      }
    }
  }

  @Test
  public void testPreparedStatementUpdateWithUuid() throws SQLException {
    try (PreparedStatement pstmt =
        connection.prepareStatement(CoreMockedSqlProducers.UUID_PREPARED_UPDATE_SQL_CMD)) {
      pstmt.setObject(1, CoreMockedSqlProducers.UUID_3);
      pstmt.setInt(2, 1);
      int updated = pstmt.executeUpdate();
      assertThat(updated, is(1));
    }
  }

  private static void assertOutOfRange(final Executable getter, final String label) {
    final SQLDataException exception = assertThrows(SQLDataException.class, getter, label);
    assertEquals("22003", exception.getSQLState(), label);
  }

  /**
   * Unsigned values read through the driver must match the value the server sent, including those
   * with the type's sign bit set and UInt64 values above {@link Long#MAX_VALUE}.
   */
  @Test
  public void testShouldGetExactUnsignedValues() throws SQLException {
    try (Statement statement = connection.createStatement();
        ResultSet resultSet = statement.executeQuery(CoreMockedSqlProducers.UNSIGNED_SQL_CMD)) {
      for (final String[] row : CoreMockedSqlProducers.UNSIGNED_VALUES) {
        assertTrue(resultSet.next());
        for (int column = 1; column <= row.length; column++) {
          final String expected = row[column - 1];
          final String label = "column " + column + " = " + expected;
          assertEquals(expected, resultSet.getString(column), label);
          assertEquals(new BigDecimal(expected), resultSet.getBigDecimal(column), label);
          assertEquals(
              new BigDecimal(expected).setScale(2), resultSet.getBigDecimal(column, 2), label);
          assertEquals(Double.parseDouble(expected), resultSet.getDouble(column), label);
          assertEquals(
              new BigInteger(expected), resultSet.getObject(column, BigInteger.class), label);
          assertEquals(
              new BigDecimal(expected), resultSet.getObject(column, BigDecimal.class), label);
          if (column < row.length) {
            // UInt64 values above Long.MAX_VALUE don't fit a long.
            assertEquals(Long.parseLong(expected), resultSet.getLong(column), label);
          } else {
            assertOutOfRange(() -> resultSet.getLong(row.length), label);
          }
        }
        // getObject returns a class wide enough for the value; every value here overflows the
        // getter for the column's own JDBC type (getByte for UInt8, getShort for UInt16, ...).
        assertEquals(Integer.valueOf(row[0]), resultSet.getObject(1));
        assertEquals(Integer.valueOf(row[0]), resultSet.getObject("u8"));
        assertOutOfRange(() -> resultSet.getByte(1), "u8");
        assertEquals(Integer.valueOf(row[1]), resultSet.getObject(2));
        assertEquals(Integer.valueOf(row[1]), resultSet.getObject("u16"));
        assertOutOfRange(() -> resultSet.getShort(2), "u16");
        assertEquals(Long.valueOf(row[2]), resultSet.getObject(3));
        assertEquals(Long.valueOf(row[2]), resultSet.getObject("u32"));
        assertOutOfRange(() -> resultSet.getInt(3), "u32");
        assertOutOfRange(() -> resultSet.getObject(4), "u64");
        assertOutOfRange(() -> resultSet.getObject("u64"), "u64");
        assertOutOfRange(() -> resultSet.getObject(4, Long.class), "u64");
      }
      assertFalse(resultSet.next());
    }
  }
}
