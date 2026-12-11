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
package org.apache.arrow.driver.jdbc.utils;

import static java.lang.String.format;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertAll;

import com.google.common.collect.ImmutableList;
import java.sql.Date;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.UUID;
import java.util.function.Consumer;
import java.util.stream.IntStream;
import org.apache.arrow.flight.FlightProducer.ServerStreamListener;
import org.apache.arrow.flight.sql.FlightSqlColumnMetadata;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampMilliVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.UInt2Vector;
import org.apache.arrow.vector.UInt4Vector;
import org.apache.arrow.vector.UInt8Vector;
import org.apache.arrow.vector.UuidVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.extension.UuidType;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;
import org.apache.arrow.vector.util.UuidUtility;

/** Standard {@link MockFlightSqlProducer} instances for tests. */
// TODO Remove this once all tests are refactor to use only the queries they need.
public final class CoreMockedSqlProducers {

  public static final String LEGACY_REGULAR_SQL_CMD = "SELECT * FROM TEST";
  public static final String LEGACY_METADATA_SQL_CMD = "SELECT * FROM METADATA";
  public static final String LEGACY_CANCELLATION_SQL_CMD = "SELECT * FROM TAKES_FOREVER";
  public static final String LEGACY_REGULAR_WITH_EMPTY_SQL_CMD = "SELECT * FROM TEST_EMPTIES";
  public static final String LEGACY_REGULAR_NO_ENDPOINTS_SQL_CMD =
      "SELECT * FROM TEST_NO_ENDPOINTS";

  public static final String UUID_SQL_CMD = "SELECT * FROM UUID_TABLE";
  public static final String UUID_PREPARED_SELECT_SQL_CMD =
      "SELECT * FROM UUID_TABLE WHERE uuid_col = ?";
  public static final String UUID_PREPARED_UPDATE_SQL_CMD =
      "UPDATE UUID_TABLE SET uuid_col = ? WHERE id = ?";

  public static final String UNSIGNED_SQL_CMD = "SELECT * FROM UNSIGNED_TABLE";

  /**
   * The values {@link #UNSIGNED_SQL_CMD} returns, one row per array, in the column order {@code u8,
   * u16, u32, u64}: each type's maximum, then each type's sign bit alone.
   */
  public static final String[][] UNSIGNED_VALUES = {
    {"255", "65535", "4294967295", "18446744073709551615"},
    {"128", "32768", "2147483648", "9223372036854775808"},
  };

  public static final Schema UNSIGNED_SCHEMA =
      new Schema(
          ImmutableList.of(
              Field.nullable("u8", new ArrowType.Int(8, false)),
              Field.nullable("u16", new ArrowType.Int(16, false)),
              Field.nullable("u32", new ArrowType.Int(32, false)),
              Field.nullable("u64", new ArrowType.Int(64, false))));

  public static final UUID UUID_1 = UUID.fromString("550e8400-e29b-41d4-a716-446655440000");
  public static final UUID UUID_2 = UUID.fromString("6ba7b810-9dad-11d1-80b4-00c04fd430c8");
  public static final UUID UUID_3 = UUID.fromString("f47ac10b-58cc-4372-a567-0e02b2c3d479");

  public static final Schema UUID_SCHEMA =
      new Schema(
          ImmutableList.of(
              new Field("id", new FieldType(true, new ArrowType.Int(32, true), null), null),
              new Field("uuid_col", new FieldType(true, UuidType.INSTANCE, null), null)));

  private CoreMockedSqlProducers() {
    // Prevent instantiation.
  }

  /**
   * Gets the {@link MockFlightSqlProducer} for legacy tests and backward compatibility.
   *
   * @return a new producer.
   */
  public static MockFlightSqlProducer getLegacyProducer() {

    final MockFlightSqlProducer producer = new MockFlightSqlProducer();
    addLegacyRegularSqlCmdSupport(producer);
    addLegacyMetadataSqlCmdSupport(producer);
    addLegacyCancellationSqlCmdSupport(producer);
    addQueryWithEmbeddedEmptyRoot(producer);
    addQueryWithNoEndpoints(producer);
    addUuidSqlCmdSupport(producer);
    addUuidPreparedSelectSqlCmdSupport(producer);
    addUuidPreparedUpdateSqlCmdSupport(producer);
    addUnsignedSqlCmdSupport(producer);
    return producer;
  }

  private static void addQueryWithNoEndpoints(final MockFlightSqlProducer producer) {
    final Schema querySchema =
        new Schema(
            ImmutableList.of(
                new Field("ID", new FieldType(true, new ArrowType.Int(64, true), null), null)));
    producer.addSelectQuery(
        LEGACY_REGULAR_NO_ENDPOINTS_SQL_CMD, querySchema, Collections.emptyList());
  }

  /**
   * Gets a {@link MockFlightSqlProducer} configured with UUID test data.
   *
   * @return a new producer with UUID support.
   */
  public static MockFlightSqlProducer getUuidProducer() {
    final MockFlightSqlProducer producer = new MockFlightSqlProducer();
    addUuidSqlCmdSupport(producer);
    return producer;
  }

  private static void addUuidPreparedUpdateSqlCmdSupport(final MockFlightSqlProducer producer) {
    final String query = "UPDATE UUID_TABLE SET uuid_col = ? WHERE id = ?";
    final Schema parameterSchema =
        new Schema(
            Arrays.asList(
                new Field("", new FieldType(true, UuidType.INSTANCE, null), null),
                Field.nullable("", new ArrowType.Int(32, true))));

    producer.addUpdateQuery(query, 1);
    producer.addExpectedParameters(
        UUID_PREPARED_UPDATE_SQL_CMD,
        parameterSchema,
        Collections.singletonList(Arrays.asList(CoreMockedSqlProducers.UUID_3, 1)));
  }

  private static void addUuidPreparedSelectSqlCmdSupport(final MockFlightSqlProducer producer) {
    final Schema parameterSchema =
        new Schema(
            Collections.singletonList(
                new Field("", new FieldType(true, UuidType.INSTANCE, null), null)));

    final Consumer<ServerStreamListener> uuidResultProvider =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
              final VectorSchemaRoot root = VectorSchemaRoot.create(UUID_SCHEMA, allocator)) {
            root.allocateNew();
            IntVector idVector = (IntVector) root.getVector("id");
            UuidVector uuidVector = (UuidVector) root.getVector("uuid_col");
            idVector.setSafe(0, 1);
            uuidVector.setSafe(0, UuidUtility.getBytesFromUUID(CoreMockedSqlProducers.UUID_1));
            root.setRowCount(1);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };

    producer.addSelectQuery(
        UUID_PREPARED_SELECT_SQL_CMD, UUID_SCHEMA, Collections.singletonList(uuidResultProvider));
    producer.addExpectedParameters(
        UUID_PREPARED_SELECT_SQL_CMD,
        parameterSchema,
        Collections.singletonList(Collections.singletonList(CoreMockedSqlProducers.UUID_1)));
  }

  private static void addUnsignedSqlCmdSupport(final MockFlightSqlProducer producer) {
    final Consumer<ServerStreamListener> unsignedResultProvider =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
              final VectorSchemaRoot root = VectorSchemaRoot.create(UNSIGNED_SCHEMA, allocator)) {
            root.allocateNew();
            final UInt1Vector u8 = (UInt1Vector) root.getVector("u8");
            final UInt2Vector u16 = (UInt2Vector) root.getVector("u16");
            final UInt4Vector u32 = (UInt4Vector) root.getVector("u32");
            final UInt8Vector u64 = (UInt8Vector) root.getVector("u64");
            for (int row = 0; row < UNSIGNED_VALUES.length; row++) {
              final String[] values = UNSIGNED_VALUES[row];
              u8.setSafe(row, Integer.parseInt(values[0]));
              u16.setSafe(row, Integer.parseInt(values[1]));
              u32.setSafe(row, Integer.parseUnsignedInt(values[2]));
              u64.setSafe(row, Long.parseUnsignedLong(values[3]));
            }
            root.setRowCount(UNSIGNED_VALUES.length);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };

    producer.addSelectQuery(
        UNSIGNED_SQL_CMD, UNSIGNED_SCHEMA, Collections.singletonList(unsignedResultProvider));
  }

  private static void addUuidSqlCmdSupport(final MockFlightSqlProducer producer) {
    final Consumer<ServerStreamListener> uuidResultProvider =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
              final VectorSchemaRoot root = VectorSchemaRoot.create(UUID_SCHEMA, allocator)) {
            root.allocateNew();

            IntVector idVector = (IntVector) root.getVector("id");
            UuidVector uuidVector = (UuidVector) root.getVector("uuid_col");

            // Row 0: id=1, uuid=UUID_1
            idVector.setSafe(0, 1);
            uuidVector.setSafe(0, UuidUtility.getBytesFromUUID(UUID_1));

            // Row 1: id=2, uuid=UUID_2
            idVector.setSafe(1, 2);
            uuidVector.setSafe(1, UuidUtility.getBytesFromUUID(UUID_2));

            // Row 2: id=3, uuid=UUID_3
            idVector.setSafe(2, 3);
            uuidVector.setSafe(2, UuidUtility.getBytesFromUUID(UUID_3));

            // Row 3: id=4, uuid=NULL
            idVector.setSafe(3, 4);
            uuidVector.setNull(3);

            root.setRowCount(4);
            listener.start(root);
            listener.putNext();
          } finally {
            listener.completed();
          }
        };

    producer.addSelectQuery(
        UUID_SQL_CMD, UUID_SCHEMA, Collections.singletonList(uuidResultProvider));
  }

  private static void addQueryWithEmbeddedEmptyRoot(final MockFlightSqlProducer producer) {
    final Schema querySchema =
        new Schema(
            ImmutableList.of(
                new Field("ID", new FieldType(true, new ArrowType.Int(64, true), null), null)));

    final List<Consumer<ServerStreamListener>> resultProducers = new ArrayList<>();
    Consumer<ServerStreamListener> dataRoot =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
              final VectorSchemaRoot root = VectorSchemaRoot.create(querySchema, allocator)) {
            root.allocateNew();
            root.setRowCount(0);
            listener.start(root);
            listener.putNext(); // empty root
            ((BigIntVector) root.getVector("ID")).setSafe(0, 100L);
            root.setRowCount(1);
            listener.putNext(); // data root
            root.clear();
            root.setRowCount(0);
            listener.putNext(); // empty root
            ((BigIntVector) root.getVector("ID")).setSafe(0, 100L);
            root.setRowCount(1);
            listener.putNext(); // data root
          } finally {
            listener.completed();
          }
        };
    resultProducers.add(dataRoot);
    producer.addSelectQuery(LEGACY_REGULAR_WITH_EMPTY_SQL_CMD, querySchema, resultProducers);
  }

  private static void addLegacyRegularSqlCmdSupport(final MockFlightSqlProducer producer) {
    final Schema querySchema =
        new Schema(
            ImmutableList.of(
                new Field("ID", new FieldType(true, new ArrowType.Int(64, true), null), null),
                new Field("Name", new FieldType(true, new ArrowType.Utf8(), null), null),
                new Field("Age", new FieldType(true, new ArrowType.Int(32, false), null), null),
                new Field(
                    "Salary",
                    new FieldType(
                        true, new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE), null),
                    null),
                new Field(
                    "Hire Date", new FieldType(true, new ArrowType.Date(DateUnit.DAY), null), null),
                new Field(
                    "Last Sale",
                    new FieldType(true, new ArrowType.Timestamp(TimeUnit.MILLISECOND, null), null),
                    null)));
    final List<Consumer<ServerStreamListener>> resultProducers = new ArrayList<>();
    IntStream.range(0, 10)
        .forEach(
            page -> {
              resultProducers.add(
                  listener -> {
                    final int rowsPerPage = 5000;
                    try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
                        final VectorSchemaRoot root =
                            VectorSchemaRoot.create(querySchema, allocator)) {
                      root.allocateNew();
                      listener.start(root);
                      int batchSize = 500;
                      int indexOnBatch = 0;
                      int resultsOffset = page * rowsPerPage;
                      for (int i = 0; i < rowsPerPage; i++) {
                        ((BigIntVector) root.getVector("ID"))
                            .setSafe(
                                indexOnBatch, (long) Integer.MAX_VALUE + 1 + i + resultsOffset);
                        ((VarCharVector) root.getVector("Name"))
                            .setSafe(indexOnBatch, new Text("Test Name #" + (resultsOffset + i)));
                        ((UInt4Vector) root.getVector("Age"))
                            .setSafe(indexOnBatch, (int) Short.MAX_VALUE + 1 + i + resultsOffset);
                        ((Float8Vector) root.getVector("Salary"))
                            .setSafe(
                                indexOnBatch,
                                Math.scalb((double) (i + resultsOffset) / 2, i + resultsOffset));
                        ((DateDayVector) root.getVector("Hire Date"))
                            .setSafe(indexOnBatch, i + resultsOffset);
                        ((TimeStampMilliVector) root.getVector("Last Sale"))
                            .setSafe(indexOnBatch, Long.MAX_VALUE - i - resultsOffset);
                        indexOnBatch++;
                        if (indexOnBatch == batchSize) {
                          root.setRowCount(indexOnBatch);
                          if (listener.isCancelled()) {
                            return;
                          }
                          listener.putNext();
                          root.allocateNew();
                          indexOnBatch = 0;
                        }
                      }
                      if (listener.isCancelled()) {
                        return;
                      }
                      root.setRowCount(indexOnBatch);
                      listener.putNext();
                    } finally {
                      listener.completed();
                    }
                  });
            });
    producer.addSelectQuery(LEGACY_REGULAR_SQL_CMD, querySchema, resultProducers);
  }

  private static void addLegacyMetadataSqlCmdSupport(final MockFlightSqlProducer producer) {
    final Schema metadataSchema =
        new Schema(
            ImmutableList.of(
                new Field(
                    "integer0",
                    new FieldType(
                        true,
                        new ArrowType.Int(64, true),
                        null,
                        new FlightSqlColumnMetadata.Builder()
                            .catalogName("CATALOG_NAME_1")
                            .schemaName("SCHEMA_NAME_1")
                            .tableName("TABLE_NAME_1")
                            .typeName("TYPE_NAME_1")
                            .precision(10)
                            .scale(0)
                            .isAutoIncrement(true)
                            .isCaseSensitive(false)
                            .isReadOnly(true)
                            .isSearchable(true)
                            .build()
                            .getMetadataMap()),
                    null),
                new Field(
                    "string1",
                    new FieldType(
                        true,
                        new ArrowType.Utf8(),
                        null,
                        new FlightSqlColumnMetadata.Builder()
                            .catalogName("CATALOG_NAME_2")
                            .schemaName("SCHEMA_NAME_2")
                            .tableName("TABLE_NAME_2")
                            .typeName("TYPE_NAME_2")
                            .precision(65535)
                            .scale(0)
                            .isAutoIncrement(false)
                            .isCaseSensitive(true)
                            .isReadOnly(false)
                            .isSearchable(true)
                            .build()
                            .getMetadataMap()),
                    null),
                new Field(
                    "float2",
                    new FieldType(
                        true,
                        new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE),
                        null,
                        new FlightSqlColumnMetadata.Builder()
                            .catalogName("CATALOG_NAME_3")
                            .schemaName("SCHEMA_NAME_3")
                            .tableName("TABLE_NAME_3")
                            .typeName("TYPE_NAME_3")
                            .precision(15)
                            .scale(20)
                            .isAutoIncrement(false)
                            .isCaseSensitive(false)
                            .isReadOnly(false)
                            .isSearchable(true)
                            .build()
                            .getMetadataMap()),
                    null)));
    final Consumer<ServerStreamListener> formula =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator(Long.MAX_VALUE);
              final VectorSchemaRoot root = VectorSchemaRoot.create(metadataSchema, allocator)) {
            root.allocateNew();
            ((BigIntVector) root.getVector("integer0")).setSafe(0, 1);
            ((VarCharVector) root.getVector("string1")).setSafe(0, new Text("teste"));
            ((Float4Vector) root.getVector("float2")).setSafe(0, (float) 4.1);
            root.setRowCount(1);
            listener.start(root);
            listener.putNext();
          } finally {
            listener.completed();
          }
        };
    producer.addSelectQuery(
        LEGACY_METADATA_SQL_CMD, metadataSchema, Collections.singletonList(formula));
  }

  private static void addLegacyCancellationSqlCmdSupport(final MockFlightSqlProducer producer) {
    producer.addSelectQuery(
        LEGACY_CANCELLATION_SQL_CMD,
        new Schema(
            Collections.singletonList(
                new Field(
                    "integer0", new FieldType(true, new ArrowType.Int(64, true), null), null))),
        Collections.singletonList(
            listener -> {
              // Should keep hanging until canceled.
            }));
  }

  /**
   * Asserts that the values in the provided {@link ResultSet} are expected for the legacy {@link
   * MockFlightSqlProducer}.
   *
   * @param resultSet the result set.
   * @throws SQLException on error.
   */
  public static void assertLegacyRegularSqlResultSet(final ResultSet resultSet)
      throws SQLException {
    final int expectedRowCount = 50_000;

    final long[] expectedIds = new long[expectedRowCount];
    final List<String> expectedNames = new ArrayList<>(expectedRowCount);
    final long[] expectedAges = new long[expectedRowCount];
    final double[] expectedSalaries = new double[expectedRowCount];
    final List<Date> expectedHireDates = new ArrayList<>(expectedRowCount);
    final List<Timestamp> expectedLastSales = new ArrayList<>(expectedRowCount);

    final long[] actualIds = new long[expectedRowCount];
    final List<String> actualNames = new ArrayList<>(expectedRowCount);
    final long[] actualAges = new long[expectedRowCount];
    final double[] actualSalaries = new double[expectedRowCount];
    final List<Date> actualHireDates = new ArrayList<>(expectedRowCount);
    final List<Timestamp> actualLastSales = new ArrayList<>(expectedRowCount);

    int actualRowCount = 0;

    for (; resultSet.next(); actualRowCount++) {
      expectedIds[actualRowCount] = (long) Integer.MAX_VALUE + 1 + actualRowCount;
      expectedNames.add(format("Test Name #%d", actualRowCount));
      expectedAges[actualRowCount] = (long) Short.MAX_VALUE + 1 + actualRowCount;
      expectedSalaries[actualRowCount] = Math.scalb((double) actualRowCount / 2, actualRowCount);
      expectedHireDates.add(new Date(86_400_000L * actualRowCount));
      expectedLastSales.add(new Timestamp(Long.MAX_VALUE - actualRowCount));

      actualIds[actualRowCount] = (long) resultSet.getObject(1);
      actualNames.add((String) resultSet.getObject(2));
      // Age is UInt32, read as Long.
      actualAges[actualRowCount] = (long) resultSet.getObject(3);
      actualSalaries[actualRowCount] = (double) resultSet.getObject(4);
      actualHireDates.add((Date) resultSet.getObject(5));
      actualLastSales.add((Timestamp) resultSet.getObject(6));
    }

    final int finalActualRowCount = actualRowCount;
    assertAll(
        "ResultSet values are as expected",
        () -> assertThat(finalActualRowCount, is(equalTo(expectedRowCount))),
        () -> assertThat(actualIds, is(expectedIds)),
        () -> assertThat(actualNames, is(expectedNames)),
        () -> assertThat(actualAges, is(expectedAges)),
        () -> assertThat(actualSalaries, is(expectedSalaries)),
        () -> assertThat(actualHireDates, is(expectedHireDates)),
        () -> assertThat(actualLastSales, is(expectedLastSales)));
  }
}
