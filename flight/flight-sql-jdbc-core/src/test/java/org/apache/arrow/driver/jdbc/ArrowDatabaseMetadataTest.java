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

import static com.google.protobuf.ByteString.copyFrom;
import static java.lang.String.format;
import static java.sql.Types.BIGINT;
import static java.sql.Types.BIT;
import static java.sql.Types.BOOLEAN;
import static java.sql.Types.DECIMAL;
import static java.sql.Types.INTEGER;
import static java.sql.Types.JAVA_OBJECT;
import static java.sql.Types.SMALLINT;
import static java.sql.Types.TIMESTAMP;
import static java.sql.Types.TINYINT;
import static java.sql.Types.VARCHAR;
import static java.util.Collections.singletonList;
import static java.util.stream.Collectors.toList;
import static java.util.stream.IntStream.range;
import static org.apache.arrow.driver.jdbc.utils.MockFlightSqlProducer.serializeSchema;
import static org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportsConvert.SQL_CONVERT_BIGINT_VALUE;
import static org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportsConvert.SQL_CONVERT_BIT_VALUE;
import static org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportsConvert.SQL_CONVERT_INTEGER_VALUE;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.google.common.collect.ImmutableList;
import com.google.common.collect.ImmutableMap;
import com.google.protobuf.Message;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Consumer;
import org.apache.arrow.driver.jdbc.utils.MockFlightSqlProducer;
import org.apache.arrow.driver.jdbc.utils.ResultSetTestUtils;
import org.apache.arrow.driver.jdbc.utils.ThrowableAssertionUtils;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightProducer.ServerStreamListener;
import org.apache.arrow.flight.sql.FlightSqlColumnMetadata;
import org.apache.arrow.flight.sql.FlightSqlProducer.Schemas;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetCatalogs;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetCrossReference;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetDbSchemas;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetExportedKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetImportedKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetPrimaryKeys;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetTableTypes;
import org.apache.arrow.flight.sql.impl.FlightSql.CommandGetTables;
import org.apache.arrow.flight.sql.impl.FlightSql.SqlSupportedSubqueries;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.UInt1Vector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.Types;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

/** Class containing the tests from the {@link ArrowDatabaseMetadata}. */
@SuppressWarnings("DoubleBraceInitialization")
public class ArrowDatabaseMetadataTest {
  public static final boolean EXPECTED_MAX_ROW_SIZE_INCLUDES_BLOBS = false;
  private static final MockFlightSqlProducer FLIGHT_SQL_PRODUCER = new MockFlightSqlProducer();
  private static final MockFlightSqlProducer FLIGHT_SQL_PRODUCER_EMPTY_SQLINFO =
      new MockFlightSqlProducer();
  private static final MockFlightSqlProducer FLIGHT_SQL_PRODUCER_EMPTY_TYPE_INFO =
      new MockFlightSqlProducer();
  private static final MockFlightSqlProducer FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_INFO_FAILURE =
      new MockFlightSqlProducer();
  private static final MockFlightSqlProducer FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_STREAM_FAILURE =
      new MockFlightSqlProducer();
  private static final MockFlightSqlProducer FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_INFO_UNIMPLEMENTED =
      new MockFlightSqlProducer();
  private static final MockFlightSqlProducer
      FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_STREAM_UNIMPLEMENTED = new MockFlightSqlProducer();

  @RegisterExtension
  public static final FlightServerTestExtension FLIGHT_SERVER_TEST_EXTENSION =
      FlightServerTestExtension.createStandardTestExtension(FLIGHT_SQL_PRODUCER);

  @RegisterExtension
  public static final FlightServerTestExtension FLIGHT_SERVER_EMPTY_SQLINFO_TEST_RULE =
      FlightServerTestExtension.createStandardTestExtension(FLIGHT_SQL_PRODUCER_EMPTY_SQLINFO);

  @RegisterExtension
  public static final FlightServerTestExtension FLIGHT_SERVER_EMPTY_TYPE_INFO_TEST_RULE =
      FlightServerTestExtension.createStandardTestExtension(FLIGHT_SQL_PRODUCER_EMPTY_TYPE_INFO);

  @RegisterExtension
  public static final FlightServerTestExtension FLIGHT_SERVER_TYPE_INFO_GET_INFO_FAILURE_TEST_RULE =
      FlightServerTestExtension.createStandardTestExtension(
          FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_INFO_FAILURE);

  @RegisterExtension
  public static final FlightServerTestExtension
      FLIGHT_SERVER_TYPE_INFO_GET_STREAM_FAILURE_TEST_RULE =
          FlightServerTestExtension.createStandardTestExtension(
              FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_STREAM_FAILURE);

  @RegisterExtension
  public static final FlightServerTestExtension
      FLIGHT_SERVER_TYPE_INFO_GET_INFO_UNIMPLEMENTED_TEST_RULE =
          FlightServerTestExtension.createStandardTestExtension(
              FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_INFO_UNIMPLEMENTED);

  @RegisterExtension
  public static final FlightServerTestExtension
      FLIGHT_SERVER_TYPE_INFO_GET_STREAM_UNIMPLEMENTED_TEST_RULE =
          FlightServerTestExtension.createStandardTestExtension(
              FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_STREAM_UNIMPLEMENTED);

  private static final int ROW_COUNT = 10;
  private static final List<List<Object>> EXPECTED_GET_CATALOGS_RESULTS =
      range(0, ROW_COUNT)
          .mapToObj(i -> format("catalog #%d", i))
          .map(Object.class::cast)
          .map(Collections::singletonList)
          .collect(toList());
  private static final List<List<Object>> EXPECTED_GET_TABLE_TYPES_RESULTS =
      range(0, ROW_COUNT)
          .mapToObj(i -> format("table_type #%d", i))
          .map(Object.class::cast)
          .map(Collections::singletonList)
          .collect(toList());
  private static final List<List<Object>> EXPECTED_GET_TABLES_RESULTS =
      range(0, ROW_COUNT)
          .mapToObj(
              i ->
                  new Object[] {
                    format("catalog_name #%d", i),
                    format("db_schema_name #%d", i),
                    format("table_name #%d", i),
                    format("table_type #%d", i),
                    // TODO Add these fields to FlightSQL, as it's currently not possible to fetch
                    // them.
                    null,
                    null,
                    null,
                    null,
                    null,
                    null
                  })
          .map(Arrays::asList)
          .collect(toList());
  private static final List<List<Object>> EXPECTED_GET_SCHEMAS_RESULTS =
      range(0, ROW_COUNT)
          .mapToObj(
              i -> new Object[] {format("db_schema_name #%d", i), format("catalog_name #%d", i)})
          .map(Arrays::asList)
          .collect(toList());
  private static final List<List<Object>> EXPECTED_GET_EXPORTED_AND_IMPORTED_KEYS_RESULTS =
      range(0, ROW_COUNT)
          .mapToObj(
              i ->
                  new Object[] {
                    format("pk_catalog_name #%d", i),
                    format("pk_db_schema_name #%d", i),
                    format("pk_table_name #%d", i),
                    format("pk_column_name #%d", i),
                    format("fk_catalog_name #%d", i),
                    format("fk_db_schema_name #%d", i),
                    format("fk_table_name #%d", i),
                    format("fk_column_name #%d", i),
                    i,
                    format("fk_key_name #%d", i),
                    format("pk_key_name #%d", i),
                    // update_rule and delete_rule are UInt8, read as Integer.
                    i,
                    i,
                    // TODO Add this field to FlightSQL, as it's currently not possible to fetch it.
                    null
                  })
          .map(Arrays::asList)
          .collect(toList());
  private static final List<List<Object>> EXPECTED_CROSS_REFERENCE_RESULTS =
      EXPECTED_GET_EXPORTED_AND_IMPORTED_KEYS_RESULTS;
  private static final List<List<Object>> EXPECTED_PRIMARY_KEYS_RESULTS =
      range(0, ROW_COUNT)
          .mapToObj(
              i ->
                  new Object[] {
                    format("catalog_name #%d", i),
                    format("db_schema_name #%d", i),
                    format("table_name #%d", i),
                    format("column_name #%d", i),
                    i,
                    format("key_name #%d", i)
                  })
          .map(Arrays::asList)
          .collect(toList());
  private static final List<String> FIELDS_GET_IMPORTED_EXPORTED_KEYS =
      ImmutableList.of(
          "PKTABLE_CAT",
          "PKTABLE_SCHEM",
          "PKTABLE_NAME",
          "PKCOLUMN_NAME",
          "FKTABLE_CAT",
          "FKTABLE_SCHEM",
          "FKTABLE_NAME",
          "FKCOLUMN_NAME",
          "KEY_SEQ",
          "FK_NAME",
          "PK_NAME",
          "UPDATE_RULE",
          "DELETE_RULE",
          "DEFERRABILITY");
  private static final List<String> FIELDS_GET_CROSS_REFERENCE = FIELDS_GET_IMPORTED_EXPORTED_KEYS;
  private static final String TARGET_TABLE = "TARGET_TABLE";
  private static final String TARGET_FOREIGN_TABLE = "FOREIGN_TABLE";
  private static final String EXPECTED_DATABASE_PRODUCT_NAME = "Test Server Name";
  private static final String EXPECTED_DATABASE_PRODUCT_VERSION = "v0.0.1-alpha";
  private static final String EXPECTED_IDENTIFIER_QUOTE_STRING = "\"";
  private static final boolean EXPECTED_IS_READ_ONLY = true;
  private static final String EXPECTED_SQL_KEYWORDS =
      "ADD, ADD CONSTRAINT, ALTER, ALTER TABLE, ANY, USER, TABLE";
  private static final String EXPECTED_NUMERIC_FUNCTIONS =
      "ABS(), ACOS(), ASIN(), ATAN(), CEIL(), CEILING(), COT()";
  private static final String EXPECTED_STRING_FUNCTIONS =
      "ASCII, CHAR, CHARINDEX, CONCAT, CONCAT_WS, FORMAT, LEFT";
  private static final String EXPECTED_SYSTEM_FUNCTIONS =
      "CAST, CONVERT, CHOOSE, ISNULL, IS_NUMERIC, IIF, TRY_CAST";
  private static final String EXPECTED_TIME_DATE_FUNCTIONS =
      "GETDATE(), DATEPART(), DATEADD(), DATEDIFF()";
  private static final String EXPECTED_SEARCH_STRING_ESCAPE = "\\";
  private static final String EXPECTED_EXTRA_NAME_CHARACTERS = "";
  private static final boolean EXPECTED_SUPPORTS_COLUMN_ALIASING = true;
  private static final boolean EXPECTED_NULL_PLUS_NULL_IS_NULL = true;
  private static final boolean EXPECTED_SQL_SUPPORTS_CONVERT = true;
  private static final boolean EXPECTED_INVALID_SQL_SUPPORTS_CONVERT = false;
  private static final boolean EXPECTED_SUPPORTS_TABLE_CORRELATION_NAMES = true;
  private static final boolean EXPECTED_SUPPORTS_DIFFERENT_TABLE_CORRELATION_NAMES = false;
  private static final boolean EXPECTED_EXPRESSIONS_IN_ORDER_BY = true;
  private static final boolean EXPECTED_SUPPORTS_ORDER_BY_UNRELATED = true;
  private static final boolean EXPECTED_SUPPORTS_GROUP_BY = true;
  private static final boolean EXPECTED_SUPPORTS_GROUP_BY_UNRELATED = true;
  private static final boolean EXPECTED_SUPPORTS_LIKE_ESCAPE_CLAUSE = true;
  private static final boolean EXPECTED_NON_NULLABLE_COLUMNS = true;
  private static final boolean EXPECTED_MINIMUM_SQL_GRAMMAR = true;
  private static final boolean EXPECTED_CORE_SQL_GRAMMAR = true;
  private static final boolean EXPECTED_EXTEND_SQL_GRAMMAR = false;
  private static final boolean EXPECTED_ANSI92_ENTRY_LEVEL_SQL = true;
  private static final boolean EXPECTED_ANSI92_INTERMEDIATE_SQL = true;
  private static final boolean EXPECTED_ANSI92_FULL_SQL = false;
  private static final String EXPECTED_SCHEMA_TERM = "schema";
  private static final String EXPECTED_PROCEDURE_TERM = "procedure";
  private static final String EXPECTED_CATALOG_TERM = "catalog";
  private static final boolean EXPECTED_SUPPORTS_INTEGRITY_ENHANCEMENT_FACILITY = true;
  private static final boolean EXPECTED_SUPPORTS_OUTER_JOINS = true;
  private static final boolean EXPECTED_SUPPORTS_FULL_OUTER_JOINS = true;
  private static final boolean EXPECTED_SUPPORTS_LIMITED_JOINS = false;
  private static final boolean EXPECTED_CATALOG_AT_START = true;
  private static final boolean EXPECTED_SCHEMAS_IN_PROCEDURE_CALLS = true;
  private static final boolean EXPECTED_SCHEMAS_IN_INDEX_DEFINITIONS = true;
  private static final boolean EXPECTED_SCHEMAS_IN_PRIVILEGE_DEFINITIONS = false;
  private static final boolean EXPECTED_CATALOGS_IN_INDEX_DEFINITIONS = true;
  private static final boolean EXPECTED_CATALOGS_IN_PRIVILEGE_DEFINITIONS = false;
  private static final boolean EXPECTED_POSITIONED_DELETE = true;
  private static final boolean EXPECTED_POSITIONED_UPDATE = false;
  private static final boolean EXPECTED_TYPE_FORWARD_ONLY = true;
  private static final boolean EXPECTED_TYPE_SCROLL_INSENSITIVE = true;
  private static final boolean EXPECTED_TYPE_SCROLL_SENSITIVE = false;
  private static final boolean EXPECTED_SELECT_FOR_UPDATE_SUPPORTED = false;
  private static final boolean EXPECTED_STORED_PROCEDURES_SUPPORTED = false;
  private static final boolean EXPECTED_SUBQUERIES_IN_COMPARISON = true;
  private static final boolean EXPECTED_SUBQUERIES_IN_EXISTS = false;
  private static final boolean EXPECTED_SUBQUERIES_IN_INS = false;
  private static final boolean EXPECTED_SUBQUERIES_IN_QUANTIFIEDS = false;
  private static final SqlSupportedSubqueries[] EXPECTED_SUPPORTED_SUBQUERIES =
      new SqlSupportedSubqueries[] {SqlSupportedSubqueries.SQL_SUBQUERIES_IN_COMPARISONS};
  private static final boolean EXPECTED_CORRELATED_SUBQUERIES_SUPPORTED = true;
  private static final boolean EXPECTED_SUPPORTS_UNION = true;
  private static final boolean EXPECTED_SUPPORTS_UNION_ALL = true;
  private static final int EXPECTED_MAX_BINARY_LITERAL_LENGTH = 0;
  private static final int EXPECTED_MAX_CHAR_LITERAL_LENGTH = 0;
  private static final int EXPECTED_MAX_COLUMN_NAME_LENGTH = 1024;
  private static final int EXPECTED_MAX_COLUMNS_IN_GROUP_BY = 0;
  private static final int EXPECTED_MAX_COLUMNS_IN_INDEX = 0;
  private static final int EXPECTED_MAX_COLUMNS_IN_ORDER_BY = 0;
  private static final int EXPECTED_MAX_COLUMNS_IN_SELECT = 0;
  private static final int EXPECTED_MAX_CONNECTIONS = 0;
  private static final int EXPECTED_MAX_CURSOR_NAME_LENGTH = 1024;
  private static final int EXPECTED_MAX_INDEX_LENGTH = 0;
  private static final int EXPECTED_SCHEMA_NAME_LENGTH = 1024;
  private static final int EXPECTED_MAX_PROCEDURE_NAME_LENGTH = 0;
  private static final int EXPECTED_MAX_CATALOG_NAME_LENGTH = 1024;
  private static final int EXPECTED_MAX_ROW_SIZE = 0;
  private static final int EXPECTED_MAX_STATEMENT_LENGTH = 0;
  private static final int EXPECTED_MAX_STATEMENTS = 0;
  private static final int EXPECTED_MAX_TABLE_NAME_LENGTH = 1024;
  private static final int EXPECTED_MAX_TABLES_IN_SELECT = 0;
  private static final int EXPECTED_MAX_USERNAME_LENGTH = 1024;
  private static final int EXPECTED_DEFAULT_TRANSACTION_ISOLATION = 0;
  private static final boolean EXPECTED_TRANSACTIONS_SUPPORTED = false;
  private static final boolean EXPECTED_TRANSACTION_NONE = false;
  private static final boolean EXPECTED_TRANSACTION_READ_UNCOMMITTED = false;
  private static final boolean EXPECTED_TRANSACTION_READ_COMMITTED = true;
  private static final boolean EXPECTED_TRANSACTION_REPEATABLE_READ = false;
  private static final boolean EXPECTED_TRANSACTION_SERIALIZABLE = true;
  private static final boolean EXPECTED_DATA_DEFINITION_CAUSES_TRANSACTION_COMMIT = true;
  private static final boolean EXPECTED_DATA_DEFINITIONS_IN_TRANSACTIONS_IGNORED = false;
  private static final boolean EXPECTED_BATCH_UPDATES_SUPPORTED = true;
  private static final boolean EXPECTED_SAVEPOINTS_SUPPORTED = false;
  private static final boolean EXPECTED_NAMED_PARAMETERS_SUPPORTED = false;
  private static final boolean EXPECTED_LOCATORS_UPDATE_COPY = true;
  private static final boolean EXPECTED_STORED_FUNCTIONS_USING_CALL_SYNTAX_SUPPORTED = false;
  private static final List<List<Object>> EXPECTED_GET_COLUMNS_RESULTS;
  private static Connection connection;

  static {
    List<Integer> expectedGetColumnsDataTypes = Arrays.asList(3, 2014, 4);
    List<String> expectedGetColumnsTypeName =
        Arrays.asList("DECIMAL", "TIMESTAMP_WITH_TIMEZONE", "INTEGER");
    List<Integer> expectedGetColumnsRadix = Arrays.asList(10, null, 10);
    List<Integer> expectedGetColumnsColumnSize = Arrays.asList(5, 29, 10);
    List<Integer> expectedGetColumnsDecimalDigits = Arrays.asList(2, 9, 0);
    List<String> expectedGetColumnsIsNullable = Arrays.asList("YES", "YES", "NO");
    List<String> expectedGetColumnsDefaultValue = Arrays.asList("123.45", null, "1");
    EXPECTED_GET_COLUMNS_RESULTS =
        range(0, ROW_COUNT * 3)
            .mapToObj(
                i ->
                    new Object[] {
                      format("catalog_name #%d", i / 3),
                      format("db_schema_name #%d", i / 3),
                      format("table_name%d", i / 3),
                      format("column_%d", (i % 3) + 1),
                      expectedGetColumnsDataTypes.get(i % 3),
                      expectedGetColumnsTypeName.get(i % 3),
                      expectedGetColumnsColumnSize.get(i % 3),
                      null,
                      expectedGetColumnsDecimalDigits.get(i % 3),
                      expectedGetColumnsRadix.get(i % 3),
                      !Objects.equals(expectedGetColumnsIsNullable.get(i % 3), "NO") ? 1 : 0,
                      format("column description #%d", (i % 3) + 1),
                      expectedGetColumnsDefaultValue.get(i % 3),
                      null,
                      null,
                      null,
                      (i % 3) + 1,
                      expectedGetColumnsIsNullable.get(i % 3),
                      null,
                      null,
                      null,
                      null,
                      "",
                      ""
                    })
            .map(Arrays::asList)
            .collect(toList());
  }

  /** The 18 columns {@code DatabaseMetaData#getTypeInfo()} must expose, in JDBC ordinal order. */
  private static final List<String> TYPE_INFO_COLUMNS =
      ImmutableList.of(
          "TYPE_NAME",
          "DATA_TYPE",
          "PRECISION",
          "LITERAL_PREFIX",
          "LITERAL_SUFFIX",
          "CREATE_PARAMS",
          "NULLABLE",
          "CASE_SENSITIVE",
          "SEARCHABLE",
          "UNSIGNED_ATTRIBUTE",
          "FIXED_PREC_SCALE",
          "AUTO_INCREMENT",
          "LOCAL_TYPE_NAME",
          "MINIMUM_SCALE",
          "MAXIMUM_SCALE",
          "SQL_DATA_TYPE",
          "SQL_DATETIME_SUB",
          "NUM_PREC_RADIX");

  /**
   * The JDBC types of the 18 {@code getTypeInfo()} columns: {@code NULLABLE}, {@code SEARCHABLE},
   * {@code MINIMUM_SCALE} and {@code MAXIMUM_SCALE} are {@code short} per the JDBC specification,
   * and {@code CREATE_PARAMS} is a comma separated {@code String} (never a list).
   */
  private static final List<Integer> TYPE_INFO_COLUMN_TYPES =
      ImmutableList.of(
          VARCHAR, INTEGER, INTEGER, VARCHAR, VARCHAR, VARCHAR, SMALLINT, BOOLEAN, SMALLINT,
          BOOLEAN, BOOLEAN, BOOLEAN, VARCHAR, SMALLINT, SMALLINT, INTEGER, INTEGER, INTEGER);

  /** The type names the server sends, in server preference order (same type keeps its order). */
  private static final List<String> EXPECTED_TYPE_INFO_TYPE_NAMES =
      ImmutableList.of("BIT", "TINYINT", "DECIMAL", "INTEGER", "INT", "VARCHAR", "TIMESTAMP");

  /**
   * Canonical {@code GetXdbcTypeInfo} rows served by {@link #FLIGHT_SQL_PRODUCER}, in the exact
   * order the server sends them: one {@code Object[19]} per row, ordered like {@link
   * Schemas#GET_TYPE_INFO_SCHEMA} (the trailing {@code interval_precision} has no JDBC column).
   *
   * <p>Rows are sorted by {@code data_type} ascending, and the two {@code INTEGER} rows pin the
   * stable server preference ("INTEGER" before its "INT" alias). The {@code create_params} values
   * cover the three required shapes: a non-empty list, an empty list and a NULL list.
   */
  private static final List<Object[]> EXPECTED_TYPE_INFO_SERVER_ROWS =
      ImmutableList.of(
          // BIT: empty create_params list -> empty string, optional columns NULL.
          new Object[] {
            "BIT",
            BIT,
            null,
            null,
            null,
            ImmutableList.of(),
            0,
            false,
            0,
            null,
            false,
            null,
            null,
            null,
            null,
            0,
            null,
            null,
            null
          },
          // TINYINT: NULL create_params list -> NULL, all optional numeric columns NULL.
          new Object[] {
            "TINYINT", TINYINT, 3, null, null, null, 2, false, 3, null, false, null, null, 0, 0, 0,
            null, 10, null
          },
          // DECIMAL: [PRECISION, SCALE] -> "PRECISION,SCALE".
          new Object[] {
            "DECIMAL",
            DECIMAL,
            10,
            null,
            null,
            ImmutableList.of("PRECISION", "SCALE"),
            1,
            false,
            3,
            null,
            false,
            null,
            "DECIMAL",
            0,
            10,
            0,
            null,
            10,
            null
          },
          // INTEGER: empty create_params list (first of the two INTEGER rows).
          new Object[] {
            "INTEGER",
            INTEGER,
            10,
            null,
            null,
            ImmutableList.of(),
            1,
            false,
            3,
            null,
            false,
            true,
            "INTEGER",
            0,
            0,
            0,
            null,
            10,
            null
          },
          // INT: same data_type as INTEGER, keeps the server preference order.
          new Object[] {
            "INT", INTEGER, 10, null, null, null, 1, false, 3, true, false, false, null, 0, 0, 0,
            null, 10, 32
          },
          // VARCHAR: literal prefixes/suffixes, [LENGTH] -> "LENGTH", NULL scales.
          new Object[] {
            "VARCHAR",
            VARCHAR,
            255,
            "'",
            "'",
            ImmutableList.of("LENGTH"),
            1,
            true,
            3,
            null,
            false,
            null,
            "VARCHAR",
            null,
            null,
            12,
            null,
            null,
            12
          },
          // TIMESTAMP: datetime subcode set, NULL num_prec_radix.
          new Object[] {
            "TIMESTAMP",
            TIMESTAMP,
            29,
            null,
            null,
            ImmutableList.of("precision"),
            0,
            false,
            3,
            null,
            false,
            null,
            "TIMESTAMP",
            0,
            9,
            0,
            6,
            null,
            null
          });

  public final ResultSetTestUtils resultSetTestUtils = new ResultSetTestUtils();

  @BeforeAll
  public static void setUpBeforeClass() throws SQLException {
    connection = FLIGHT_SERVER_TEST_EXTENSION.getConnection(false);

    final Message commandGetXdbcTypeInfo = FlightSql.CommandGetXdbcTypeInfo.getDefaultInstance();
    FLIGHT_SQL_PRODUCER.addTypeInfoQuery(
        commandGetXdbcTypeInfo, typeInfoResultProducer(EXPECTED_TYPE_INFO_SERVER_ROWS));
    FLIGHT_SQL_PRODUCER_EMPTY_TYPE_INFO.addTypeInfoQuery(
        commandGetXdbcTypeInfo, typeInfoResultProducer(Collections.emptyList()));
    FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_INFO_FAILURE.setTypeInfoFlightInfoFailure(
        CallStatus.INTERNAL.withDescription("GetXdbcTypeInfo is unavailable"));
    FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_STREAM_FAILURE.setTypeInfoStreamFailure(
        CallStatus.INTERNAL.withDescription("GetXdbcTypeInfo streams are unavailable"));
    FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_INFO_UNIMPLEMENTED.setTypeInfoFlightInfoFailure(
        CallStatus.UNIMPLEMENTED.withDescription("GetXdbcTypeInfo is unimplemented"));
    FLIGHT_SQL_PRODUCER_TYPE_INFO_GET_STREAM_UNIMPLEMENTED.setTypeInfoStreamFailure(
        CallStatus.UNIMPLEMENTED.withDescription("GetXdbcTypeInfo streams are unimplemented"));

    final Message commandGetCatalogs = CommandGetCatalogs.getDefaultInstance();
    final Consumer<ServerStreamListener> commandGetCatalogsResultProducer =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator();
              final VectorSchemaRoot root =
                  VectorSchemaRoot.create(Schemas.GET_CATALOGS_SCHEMA, allocator)) {
            final VarCharVector catalogName = (VarCharVector) root.getVector("catalog_name");
            range(0, ROW_COUNT)
                .forEach(i -> catalogName.setSafe(i, new Text(format("catalog #%d", i))));
            root.setRowCount(ROW_COUNT);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };
    FLIGHT_SQL_PRODUCER.addCatalogQuery(commandGetCatalogs, commandGetCatalogsResultProducer);

    final Message commandGetTableTypes = CommandGetTableTypes.getDefaultInstance();
    final Consumer<ServerStreamListener> commandGetTableTypesResultProducer =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator();
              final VectorSchemaRoot root =
                  VectorSchemaRoot.create(Schemas.GET_TABLE_TYPES_SCHEMA, allocator)) {
            final VarCharVector tableType = (VarCharVector) root.getVector("table_type");
            range(0, ROW_COUNT)
                .forEach(i -> tableType.setSafe(i, new Text(format("table_type #%d", i))));
            root.setRowCount(ROW_COUNT);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };
    FLIGHT_SQL_PRODUCER.addCatalogQuery(commandGetTableTypes, commandGetTableTypesResultProducer);

    final Message commandGetTables = CommandGetTables.getDefaultInstance();
    final Consumer<ServerStreamListener> commandGetTablesResultProducer =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator();
              final VectorSchemaRoot root =
                  VectorSchemaRoot.create(Schemas.GET_TABLES_SCHEMA_NO_SCHEMA, allocator)) {
            final VarCharVector catalogName = (VarCharVector) root.getVector("catalog_name");
            final VarCharVector schemaName = (VarCharVector) root.getVector("db_schema_name");
            final VarCharVector tableName = (VarCharVector) root.getVector("table_name");
            final VarCharVector tableType = (VarCharVector) root.getVector("table_type");
            range(0, ROW_COUNT)
                .peek(i -> catalogName.setSafe(i, new Text(format("catalog_name #%d", i))))
                .peek(i -> schemaName.setSafe(i, new Text(format("db_schema_name #%d", i))))
                .peek(i -> tableName.setSafe(i, new Text(format("table_name #%d", i))))
                .forEach(i -> tableType.setSafe(i, new Text(format("table_type #%d", i))));
            root.setRowCount(ROW_COUNT);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };
    FLIGHT_SQL_PRODUCER.addCatalogQuery(commandGetTables, commandGetTablesResultProducer);

    final Message commandGetTablesWithSchema =
        CommandGetTables.newBuilder().setIncludeSchema(true).build();
    final Consumer<ServerStreamListener> commandGetTablesWithSchemaResultProducer =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator();
              final VectorSchemaRoot root =
                  VectorSchemaRoot.create(Schemas.GET_TABLES_SCHEMA, allocator)) {
            final Field field1 =
                new Field(
                    "column_1",
                    new FieldType(
                        true,
                        ArrowType.Decimal.createDecimal(5, 2, 128),
                        null,
                        new FlightSqlColumnMetadata.Builder()
                            .remarks("column description #1")
                            .defaultValue("123.45")
                            .build()
                            .getMetadataMap()),
                    null);
            final Field field2 =
                new Field(
                    "column_2",
                    new FieldType(
                        true,
                        new ArrowType.Timestamp(TimeUnit.NANOSECOND, "UTC"),
                        null,
                        new FlightSqlColumnMetadata.Builder()
                            .remarks("column description #2")
                            .build()
                            .getMetadataMap()),
                    null);
            final Field field3 =
                new Field(
                    "column_3",
                    new FieldType(
                        false,
                        Types.MinorType.INT.getType(),
                        null,
                        new FlightSqlColumnMetadata.Builder()
                            .remarks("column description #3")
                            .defaultValue("1")
                            .build()
                            .getMetadataMap()),
                    null);
            final byte[] filledTableSchemaBytes =
                copyFrom(serializeSchema(new Schema(Arrays.asList(field1, field2, field3))))
                    .toByteArray();
            final VarCharVector catalogName = (VarCharVector) root.getVector("catalog_name");
            final VarCharVector schemaName = (VarCharVector) root.getVector("db_schema_name");
            final VarCharVector tableName = (VarCharVector) root.getVector("table_name");
            final VarCharVector tableType = (VarCharVector) root.getVector("table_type");
            final VarBinaryVector tableSchema = (VarBinaryVector) root.getVector("table_schema");
            range(0, ROW_COUNT)
                .peek(i -> catalogName.setSafe(i, new Text(format("catalog_name #%d", i))))
                .peek(i -> schemaName.setSafe(i, new Text(format("db_schema_name #%d", i))))
                .peek(i -> tableName.setSafe(i, new Text(format("table_name%d", i))))
                .peek(i -> tableType.setSafe(i, new Text(format("table_type #%d", i))))
                .forEach(i -> tableSchema.setSafe(i, filledTableSchemaBytes));
            root.setRowCount(ROW_COUNT);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };
    FLIGHT_SQL_PRODUCER.addCatalogQuery(
        commandGetTablesWithSchema, commandGetTablesWithSchemaResultProducer);

    final Message commandGetDbSchemas = CommandGetDbSchemas.getDefaultInstance();
    final Consumer<ServerStreamListener> commandGetSchemasResultProducer =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator();
              final VectorSchemaRoot root =
                  VectorSchemaRoot.create(Schemas.GET_SCHEMAS_SCHEMA, allocator)) {
            final VarCharVector catalogName = (VarCharVector) root.getVector("catalog_name");
            final VarCharVector schemaName = (VarCharVector) root.getVector("db_schema_name");
            range(0, ROW_COUNT)
                .peek(i -> catalogName.setSafe(i, new Text(format("catalog_name #%d", i))))
                .forEach(i -> schemaName.setSafe(i, new Text(format("db_schema_name #%d", i))));
            root.setRowCount(ROW_COUNT);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };
    FLIGHT_SQL_PRODUCER.addCatalogQuery(commandGetDbSchemas, commandGetSchemasResultProducer);

    final Message commandGetExportedKeys =
        CommandGetExportedKeys.newBuilder().setTable(TARGET_TABLE).build();
    final Message commandGetImportedKeys =
        CommandGetImportedKeys.newBuilder().setTable(TARGET_TABLE).build();
    final Message commandGetCrossReference =
        CommandGetCrossReference.newBuilder()
            .setPkTable(TARGET_TABLE)
            .setFkTable(TARGET_FOREIGN_TABLE)
            .build();
    final Consumer<ServerStreamListener> commandGetExportedAndImportedKeysResultProducer =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator();
              final VectorSchemaRoot root =
                  VectorSchemaRoot.create(Schemas.GET_IMPORTED_KEYS_SCHEMA, allocator)) {
            final VarCharVector pkCatalogName = (VarCharVector) root.getVector("pk_catalog_name");
            final VarCharVector pkSchemaName = (VarCharVector) root.getVector("pk_db_schema_name");
            final VarCharVector pkTableName = (VarCharVector) root.getVector("pk_table_name");
            final VarCharVector pkColumnName = (VarCharVector) root.getVector("pk_column_name");
            final VarCharVector fkCatalogName = (VarCharVector) root.getVector("fk_catalog_name");
            final VarCharVector fkSchemaName = (VarCharVector) root.getVector("fk_db_schema_name");
            final VarCharVector fkTableName = (VarCharVector) root.getVector("fk_table_name");
            final VarCharVector fkColumnName = (VarCharVector) root.getVector("fk_column_name");
            final IntVector keySequence = (IntVector) root.getVector("key_sequence");
            final VarCharVector fkKeyName = (VarCharVector) root.getVector("fk_key_name");
            final VarCharVector pkKeyName = (VarCharVector) root.getVector("pk_key_name");
            final UInt1Vector updateRule = (UInt1Vector) root.getVector("update_rule");
            final UInt1Vector deleteRule = (UInt1Vector) root.getVector("delete_rule");
            range(0, ROW_COUNT)
                .peek(i -> pkCatalogName.setSafe(i, new Text(format("pk_catalog_name #%d", i))))
                .peek(i -> pkSchemaName.setSafe(i, new Text(format("pk_db_schema_name #%d", i))))
                .peek(i -> pkTableName.setSafe(i, new Text(format("pk_table_name #%d", i))))
                .peek(i -> pkColumnName.setSafe(i, new Text(format("pk_column_name #%d", i))))
                .peek(i -> fkCatalogName.setSafe(i, new Text(format("fk_catalog_name #%d", i))))
                .peek(i -> fkSchemaName.setSafe(i, new Text(format("fk_db_schema_name #%d", i))))
                .peek(i -> fkTableName.setSafe(i, new Text(format("fk_table_name #%d", i))))
                .peek(i -> fkColumnName.setSafe(i, new Text(format("fk_column_name #%d", i))))
                .peek(i -> keySequence.setSafe(i, i))
                .peek(i -> fkKeyName.setSafe(i, new Text(format("fk_key_name #%d", i))))
                .peek(i -> pkKeyName.setSafe(i, new Text(format("pk_key_name #%d", i))))
                .peek(i -> updateRule.setSafe(i, i))
                .forEach(i -> deleteRule.setSafe(i, i));
            root.setRowCount(ROW_COUNT);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };
    FLIGHT_SQL_PRODUCER.addCatalogQuery(
        commandGetExportedKeys, commandGetExportedAndImportedKeysResultProducer);
    FLIGHT_SQL_PRODUCER.addCatalogQuery(
        commandGetImportedKeys, commandGetExportedAndImportedKeysResultProducer);
    FLIGHT_SQL_PRODUCER.addCatalogQuery(
        commandGetCrossReference, commandGetExportedAndImportedKeysResultProducer);

    final Message commandGetPrimaryKeys =
        CommandGetPrimaryKeys.newBuilder().setTable(TARGET_TABLE).build();
    final Consumer<ServerStreamListener> commandGetPrimaryKeysResultProducer =
        listener -> {
          try (final BufferAllocator allocator = new RootAllocator();
              final VectorSchemaRoot root =
                  VectorSchemaRoot.create(Schemas.GET_PRIMARY_KEYS_SCHEMA, allocator)) {
            final VarCharVector catalogName = (VarCharVector) root.getVector("catalog_name");
            final VarCharVector schemaName = (VarCharVector) root.getVector("db_schema_name");
            final VarCharVector tableName = (VarCharVector) root.getVector("table_name");
            final VarCharVector columnName = (VarCharVector) root.getVector("column_name");
            final IntVector keySequence = (IntVector) root.getVector("key_sequence");
            final VarCharVector keyName = (VarCharVector) root.getVector("key_name");
            range(0, ROW_COUNT)
                .peek(i -> catalogName.setSafe(i, new Text(format("catalog_name #%d", i))))
                .peek(i -> schemaName.setSafe(i, new Text(format("db_schema_name #%d", i))))
                .peek(i -> tableName.setSafe(i, new Text(format("table_name #%d", i))))
                .peek(i -> columnName.setSafe(i, new Text(format("column_name #%d", i))))
                .peek(i -> keySequence.setSafe(i, i))
                .forEach(i -> keyName.setSafe(i, new Text(format("key_name #%d", i))));
            root.setRowCount(ROW_COUNT);
            listener.start(root);
            listener.putNext();
          } catch (final Throwable throwable) {
            listener.error(throwable);
          } finally {
            listener.completed();
          }
        };
    FLIGHT_SQL_PRODUCER.addCatalogQuery(commandGetPrimaryKeys, commandGetPrimaryKeysResultProducer);

    FLIGHT_SQL_PRODUCER
        .getSqlInfoBuilder()
        .withSqlOuterJoinSupportLevel(FlightSql.SqlOuterJoinsSupportLevel.SQL_FULL_OUTER_JOINS)
        .withFlightSqlServerName(EXPECTED_DATABASE_PRODUCT_NAME)
        .withFlightSqlServerVersion(EXPECTED_DATABASE_PRODUCT_VERSION)
        .withSqlIdentifierQuoteChar(EXPECTED_IDENTIFIER_QUOTE_STRING)
        .withFlightSqlServerReadOnly(EXPECTED_IS_READ_ONLY)
        .withSqlKeywords(EXPECTED_SQL_KEYWORDS.split("\\s*,\\s*"))
        .withSqlNumericFunctions(EXPECTED_NUMERIC_FUNCTIONS.split("\\s*,\\s*"))
        .withSqlStringFunctions(EXPECTED_STRING_FUNCTIONS.split("\\s*,\\s*"))
        .withSqlSystemFunctions(EXPECTED_SYSTEM_FUNCTIONS.split("\\s*,\\s*"))
        .withSqlDatetimeFunctions(EXPECTED_TIME_DATE_FUNCTIONS.split("\\s*,\\s*"))
        .withSqlSearchStringEscape(EXPECTED_SEARCH_STRING_ESCAPE)
        .withSqlExtraNameCharacters(EXPECTED_EXTRA_NAME_CHARACTERS)
        .withSqlSupportsColumnAliasing(EXPECTED_SUPPORTS_COLUMN_ALIASING)
        .withSqlNullPlusNullIsNull(EXPECTED_NULL_PLUS_NULL_IS_NULL)
        .withSqlSupportsConvert(
            ImmutableMap.of(
                SQL_CONVERT_BIT_VALUE,
                Arrays.asList(SQL_CONVERT_INTEGER_VALUE, SQL_CONVERT_BIGINT_VALUE)))
        .withSqlSupportsTableCorrelationNames(EXPECTED_SUPPORTS_TABLE_CORRELATION_NAMES)
        .withSqlSupportsDifferentTableCorrelationNames(
            EXPECTED_SUPPORTS_DIFFERENT_TABLE_CORRELATION_NAMES)
        .withSqlSupportsExpressionsInOrderBy(EXPECTED_EXPRESSIONS_IN_ORDER_BY)
        .withSqlSupportsOrderByUnrelated(EXPECTED_SUPPORTS_ORDER_BY_UNRELATED)
        .withSqlSupportedGroupBy(FlightSql.SqlSupportedGroupBy.SQL_GROUP_BY_UNRELATED)
        .withSqlSupportsLikeEscapeClause(EXPECTED_SUPPORTS_LIKE_ESCAPE_CLAUSE)
        .withSqlSupportsNonNullableColumns(EXPECTED_NON_NULLABLE_COLUMNS)
        .withSqlSupportedGrammar(
            FlightSql.SupportedSqlGrammar.SQL_CORE_GRAMMAR,
            FlightSql.SupportedSqlGrammar.SQL_MINIMUM_GRAMMAR)
        .withSqlAnsi92SupportedLevel(
            FlightSql.SupportedAnsi92SqlGrammarLevel.ANSI92_ENTRY_SQL,
            FlightSql.SupportedAnsi92SqlGrammarLevel.ANSI92_INTERMEDIATE_SQL)
        .withSqlSupportsIntegrityEnhancementFacility(
            EXPECTED_SUPPORTS_INTEGRITY_ENHANCEMENT_FACILITY)
        .withSqlSchemaTerm(EXPECTED_SCHEMA_TERM)
        .withSqlCatalogTerm(EXPECTED_CATALOG_TERM)
        .withSqlProcedureTerm(EXPECTED_PROCEDURE_TERM)
        .withSqlCatalogAtStart(EXPECTED_CATALOG_AT_START)
        .withSqlSchemasSupportedActions(
            FlightSql.SqlSupportedElementActions.SQL_ELEMENT_IN_PROCEDURE_CALLS,
            FlightSql.SqlSupportedElementActions.SQL_ELEMENT_IN_INDEX_DEFINITIONS)
        .withSqlCatalogsSupportedActions(
            FlightSql.SqlSupportedElementActions.SQL_ELEMENT_IN_INDEX_DEFINITIONS)
        .withSqlSupportedPositionedCommands(
            FlightSql.SqlSupportedPositionedCommands.SQL_POSITIONED_DELETE)
        .withSqlSelectForUpdateSupported(EXPECTED_SELECT_FOR_UPDATE_SUPPORTED)
        .withSqlStoredProceduresSupported(EXPECTED_STORED_PROCEDURES_SUPPORTED)
        .withSqlSubQueriesSupported(EXPECTED_SUPPORTED_SUBQUERIES)
        .withSqlCorrelatedSubqueriesSupported(EXPECTED_CORRELATED_SUBQUERIES_SUPPORTED)
        .withSqlSupportedUnions(FlightSql.SqlSupportedUnions.SQL_UNION_ALL)
        .withSqlMaxBinaryLiteralLength(EXPECTED_MAX_BINARY_LITERAL_LENGTH)
        .withSqlMaxCharLiteralLength(EXPECTED_MAX_CHAR_LITERAL_LENGTH)
        .withSqlMaxColumnNameLength(EXPECTED_MAX_COLUMN_NAME_LENGTH)
        .withSqlMaxColumnsInGroupBy(EXPECTED_MAX_COLUMNS_IN_GROUP_BY)
        .withSqlMaxColumnsInIndex(EXPECTED_MAX_COLUMNS_IN_INDEX)
        .withSqlMaxColumnsInOrderBy(EXPECTED_MAX_COLUMNS_IN_ORDER_BY)
        .withSqlMaxColumnsInSelect(EXPECTED_MAX_COLUMNS_IN_SELECT)
        .withSqlMaxConnections(EXPECTED_MAX_CONNECTIONS)
        .withSqlMaxCursorNameLength(EXPECTED_MAX_CURSOR_NAME_LENGTH)
        .withSqlMaxIndexLength(EXPECTED_MAX_INDEX_LENGTH)
        .withSqlDbSchemaNameLength(EXPECTED_SCHEMA_NAME_LENGTH)
        .withSqlMaxProcedureNameLength(EXPECTED_MAX_PROCEDURE_NAME_LENGTH)
        .withSqlMaxCatalogNameLength(EXPECTED_MAX_CATALOG_NAME_LENGTH)
        .withSqlMaxRowSize(EXPECTED_MAX_ROW_SIZE)
        .withSqlMaxRowSizeIncludesBlobs(EXPECTED_MAX_ROW_SIZE_INCLUDES_BLOBS)
        .withSqlMaxStatementLength(EXPECTED_MAX_STATEMENT_LENGTH)
        .withSqlMaxStatements(EXPECTED_MAX_STATEMENTS)
        .withSqlMaxTableNameLength(EXPECTED_MAX_TABLE_NAME_LENGTH)
        .withSqlMaxTablesInSelect(EXPECTED_MAX_TABLES_IN_SELECT)
        .withSqlMaxUsernameLength(EXPECTED_MAX_USERNAME_LENGTH)
        .withSqlDefaultTransactionIsolation(EXPECTED_DEFAULT_TRANSACTION_ISOLATION)
        .withSqlTransactionsSupported(EXPECTED_TRANSACTIONS_SUPPORTED)
        .withSqlSupportedTransactionsIsolationLevels(
            FlightSql.SqlTransactionIsolationLevel.SQL_TRANSACTION_SERIALIZABLE,
            FlightSql.SqlTransactionIsolationLevel.SQL_TRANSACTION_READ_COMMITTED)
        .withSqlDataDefinitionCausesTransactionCommit(
            EXPECTED_DATA_DEFINITION_CAUSES_TRANSACTION_COMMIT)
        .withSqlDataDefinitionsInTransactionsIgnored(
            EXPECTED_DATA_DEFINITIONS_IN_TRANSACTIONS_IGNORED)
        .withSqlSupportedResultSetTypes(
            FlightSql.SqlSupportedResultSetType.SQL_RESULT_SET_TYPE_FORWARD_ONLY,
            FlightSql.SqlSupportedResultSetType.SQL_RESULT_SET_TYPE_SCROLL_INSENSITIVE)
        .withSqlBatchUpdatesSupported(EXPECTED_BATCH_UPDATES_SUPPORTED)
        .withSqlSavepointsSupported(EXPECTED_SAVEPOINTS_SUPPORTED)
        .withSqlNamedParametersSupported(EXPECTED_NAMED_PARAMETERS_SUPPORTED)
        .withSqlLocatorsUpdateCopy(EXPECTED_LOCATORS_UPDATE_COPY)
        .withSqlStoredFunctionsUsingCallSyntaxSupported(
            EXPECTED_STORED_FUNCTIONS_USING_CALL_SYNTAX_SUPPORTED);
  }

  @AfterAll
  public static void tearDown() throws Exception {
    AutoCloseables.close(connection, FLIGHT_SQL_PRODUCER, FLIGHT_SQL_PRODUCER_EMPTY_SQLINFO);
  }

  @Test
  public void testGetCatalogsCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getCatalogs()) {
      resultSetTestUtils.testData(resultSet, EXPECTED_GET_CATALOGS_RESULTS);
    }
  }

  @Test
  public void testGetCatalogsCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getCatalogs()) {
      resultSetTestUtils.testData(
          resultSet, singletonList("TABLE_CAT"), EXPECTED_GET_CATALOGS_RESULTS);
    }
  }

  @Test
  public void testTableTypesCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getTableTypes()) {
      resultSetTestUtils.testData(resultSet, EXPECTED_GET_TABLE_TYPES_RESULTS);
    }
  }

  @Test
  public void testTableTypesCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getTableTypes()) {
      resultSetTestUtils.testData(
          resultSet, singletonList("TABLE_TYPE"), EXPECTED_GET_TABLE_TYPES_RESULTS);
    }
  }

  @Test
  public void testGetTablesCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getTables(null, null, null, null)) {
      resultSetTestUtils.testData(resultSet, EXPECTED_GET_TABLES_RESULTS);
    }
  }

  @Test
  public void testGetTablesCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getTables(null, null, null, null)) {
      resultSetTestUtils.testData(
          resultSet,
          ImmutableList.of(
              "TABLE_CAT",
              "TABLE_SCHEM",
              "TABLE_NAME",
              "TABLE_TYPE",
              "REMARKS",
              "TYPE_CAT",
              "TYPE_SCHEM",
              "TYPE_NAME",
              "SELF_REFERENCING_COL_NAME",
              "REF_GENERATION"),
          EXPECTED_GET_TABLES_RESULTS);
    }
  }

  @Test
  public void testGetSchemasCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getSchemas()) {
      resultSetTestUtils.testData(resultSet, EXPECTED_GET_SCHEMAS_RESULTS);
    }
  }

  @Test
  public void testGetSchemasCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getSchemas()) {
      resultSetTestUtils.testData(
          resultSet,
          ImmutableList.of("TABLE_SCHEM", "TABLE_CATALOG"),
          EXPECTED_GET_SCHEMAS_RESULTS);
    }
  }

  @Test
  public void testGetExportedKeysCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet =
        connection.getMetaData().getExportedKeys(null, null, TARGET_TABLE)) {
      resultSetTestUtils.testData(resultSet, EXPECTED_GET_EXPORTED_AND_IMPORTED_KEYS_RESULTS);
    }
  }

  @Test
  public void testGetExportedKeysCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet =
        connection.getMetaData().getExportedKeys(null, null, TARGET_TABLE)) {
      resultSetTestUtils.testData(
          resultSet,
          FIELDS_GET_IMPORTED_EXPORTED_KEYS,
          EXPECTED_GET_EXPORTED_AND_IMPORTED_KEYS_RESULTS);
    }
  }

  @Test
  public void testGetImportedKeysCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet =
        connection.getMetaData().getImportedKeys(null, null, TARGET_TABLE)) {
      resultSetTestUtils.testData(resultSet, EXPECTED_GET_EXPORTED_AND_IMPORTED_KEYS_RESULTS);
    }
  }

  @Test
  public void testGetImportedKeysCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet =
        connection.getMetaData().getImportedKeys(null, null, TARGET_TABLE)) {
      resultSetTestUtils.testData(
          resultSet,
          FIELDS_GET_IMPORTED_EXPORTED_KEYS,
          EXPECTED_GET_EXPORTED_AND_IMPORTED_KEYS_RESULTS);
    }
  }

  @Test
  public void testGetCrossReferenceCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet =
        connection
            .getMetaData()
            .getCrossReference(null, null, TARGET_TABLE, null, null, TARGET_FOREIGN_TABLE)) {
      resultSetTestUtils.testData(resultSet, EXPECTED_CROSS_REFERENCE_RESULTS);
    }
  }

  @Test
  public void testGetGetCrossReferenceCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet =
        connection
            .getMetaData()
            .getCrossReference(null, null, TARGET_TABLE, null, null, TARGET_FOREIGN_TABLE)) {
      resultSetTestUtils.testData(
          resultSet, FIELDS_GET_CROSS_REFERENCE, EXPECTED_CROSS_REFERENCE_RESULTS);
    }
  }

  @Test
  public void testPrimaryKeysCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet =
        connection.getMetaData().getPrimaryKeys(null, null, TARGET_TABLE)) {
      resultSetTestUtils.testData(resultSet, EXPECTED_PRIMARY_KEYS_RESULTS);
    }
  }

  @Test
  public void testPrimaryKeysCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet =
        connection.getMetaData().getPrimaryKeys(null, null, TARGET_TABLE)) {
      resultSetTestUtils.testData(
          resultSet,
          ImmutableList.of(
              "TABLE_CAT", "TABLE_SCHEM", "TABLE_NAME", "COLUMN_NAME", "KEY_SEQ", "PK_NAME"),
          EXPECTED_PRIMARY_KEYS_RESULTS);
    }
  }

  @Test
  public void testGetColumnsCanBeAccessedByIndices() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getColumns(null, null, null, null)) {
      resultSetTestUtils.testData(resultSet, EXPECTED_GET_COLUMNS_RESULTS);
    }
  }

  @Test
  public void testGetColumnsCanByIndicesFilteringColumnNames() throws SQLException {
    try (final ResultSet resultSet =
        connection.getMetaData().getColumns(null, null, null, "column_1")) {
      resultSetTestUtils.testData(
          resultSet,
          EXPECTED_GET_COLUMNS_RESULTS.stream()
              .filter(insideList -> Objects.equals(insideList.get(3), "column_1"))
              .collect(toList()));
    }
  }

  @Test
  public void testGetSqlInfo() throws SQLException {
    final DatabaseMetaData metaData = connection.getMetaData();
    assertThat(metaData.getDatabaseProductName(), is(EXPECTED_DATABASE_PRODUCT_NAME));
    assertThat(metaData.getDatabaseProductVersion(), is(EXPECTED_DATABASE_PRODUCT_VERSION));
    assertThat(metaData.getIdentifierQuoteString(), is(EXPECTED_IDENTIFIER_QUOTE_STRING));
    assertThat(metaData.isReadOnly(), is(EXPECTED_IS_READ_ONLY));
    assertThat(metaData.getSQLKeywords(), is(EXPECTED_SQL_KEYWORDS));
    assertThat(metaData.getNumericFunctions(), is(EXPECTED_NUMERIC_FUNCTIONS));
    assertThat(metaData.getStringFunctions(), is(EXPECTED_STRING_FUNCTIONS));
    assertThat(metaData.getSystemFunctions(), is(EXPECTED_SYSTEM_FUNCTIONS));
    assertThat(metaData.getTimeDateFunctions(), is(EXPECTED_TIME_DATE_FUNCTIONS));
    assertThat(metaData.getSearchStringEscape(), is(EXPECTED_SEARCH_STRING_ESCAPE));
    assertThat(metaData.getExtraNameCharacters(), is(EXPECTED_EXTRA_NAME_CHARACTERS));
    assertThat(metaData.supportsConvert(), is(EXPECTED_SQL_SUPPORTS_CONVERT));
    assertThat(metaData.supportsConvert(BIT, INTEGER), is(EXPECTED_SQL_SUPPORTS_CONVERT));
    assertThat(metaData.supportsConvert(BIT, BIGINT), is(EXPECTED_SQL_SUPPORTS_CONVERT));
    assertThat(
        metaData.supportsConvert(BIGINT, INTEGER), is(EXPECTED_INVALID_SQL_SUPPORTS_CONVERT));
    assertThat(
        metaData.supportsConvert(JAVA_OBJECT, INTEGER), is(EXPECTED_INVALID_SQL_SUPPORTS_CONVERT));
    assertThat(
        metaData.supportsTableCorrelationNames(), is(EXPECTED_SUPPORTS_TABLE_CORRELATION_NAMES));
    assertThat(metaData.supportsExpressionsInOrderBy(), is(EXPECTED_EXPRESSIONS_IN_ORDER_BY));
    assertThat(metaData.supportsOrderByUnrelated(), is(EXPECTED_SUPPORTS_ORDER_BY_UNRELATED));
    assertThat(metaData.supportsGroupBy(), is(EXPECTED_SUPPORTS_GROUP_BY));
    assertThat(metaData.supportsGroupByUnrelated(), is(EXPECTED_SUPPORTS_GROUP_BY_UNRELATED));
    assertThat(metaData.supportsLikeEscapeClause(), is(EXPECTED_SUPPORTS_LIKE_ESCAPE_CLAUSE));
    assertThat(metaData.supportsNonNullableColumns(), is(EXPECTED_NON_NULLABLE_COLUMNS));
    assertThat(metaData.supportsMinimumSQLGrammar(), is(EXPECTED_MINIMUM_SQL_GRAMMAR));
    assertThat(metaData.supportsCoreSQLGrammar(), is(EXPECTED_CORE_SQL_GRAMMAR));
    assertThat(metaData.supportsExtendedSQLGrammar(), is(EXPECTED_EXTEND_SQL_GRAMMAR));
    assertThat(metaData.supportsANSI92EntryLevelSQL(), is(EXPECTED_ANSI92_ENTRY_LEVEL_SQL));
    assertThat(metaData.supportsANSI92IntermediateSQL(), is(EXPECTED_ANSI92_INTERMEDIATE_SQL));
    assertThat(metaData.supportsANSI92FullSQL(), is(EXPECTED_ANSI92_FULL_SQL));
    assertThat(metaData.supportsOuterJoins(), is(EXPECTED_SUPPORTS_OUTER_JOINS));
    assertThat(metaData.supportsFullOuterJoins(), is(EXPECTED_SUPPORTS_FULL_OUTER_JOINS));
    assertThat(metaData.supportsLimitedOuterJoins(), is(EXPECTED_SUPPORTS_LIMITED_JOINS));
    assertThat(metaData.getSchemaTerm(), is(EXPECTED_SCHEMA_TERM));
    assertThat(metaData.getProcedureTerm(), is(EXPECTED_PROCEDURE_TERM));
    assertThat(metaData.getCatalogTerm(), is(EXPECTED_CATALOG_TERM));
    assertThat(metaData.isCatalogAtStart(), is(EXPECTED_CATALOG_AT_START));
    assertThat(metaData.supportsSchemasInProcedureCalls(), is(EXPECTED_SCHEMAS_IN_PROCEDURE_CALLS));
    assertThat(
        metaData.supportsSchemasInIndexDefinitions(), is(EXPECTED_SCHEMAS_IN_INDEX_DEFINITIONS));
    assertThat(
        metaData.supportsCatalogsInIndexDefinitions(), is(EXPECTED_CATALOGS_IN_INDEX_DEFINITIONS));
    assertThat(metaData.supportsPositionedDelete(), is(EXPECTED_POSITIONED_DELETE));
    assertThat(metaData.supportsPositionedUpdate(), is(EXPECTED_POSITIONED_UPDATE));
    assertThat(
        metaData.supportsResultSetType(ResultSet.TYPE_FORWARD_ONLY),
        is(EXPECTED_TYPE_FORWARD_ONLY));
    assertThat(metaData.supportsSelectForUpdate(), is(EXPECTED_SELECT_FOR_UPDATE_SUPPORTED));
    assertThat(metaData.supportsStoredProcedures(), is(EXPECTED_STORED_PROCEDURES_SUPPORTED));
    assertThat(metaData.supportsSubqueriesInComparisons(), is(EXPECTED_SUBQUERIES_IN_COMPARISON));
    assertThat(metaData.supportsSubqueriesInExists(), is(EXPECTED_SUBQUERIES_IN_EXISTS));
    assertThat(metaData.supportsSubqueriesInIns(), is(EXPECTED_SUBQUERIES_IN_INS));
    assertThat(metaData.supportsSubqueriesInQuantifieds(), is(EXPECTED_SUBQUERIES_IN_QUANTIFIEDS));
    assertThat(
        metaData.supportsCorrelatedSubqueries(), is(EXPECTED_CORRELATED_SUBQUERIES_SUPPORTED));
    assertThat(metaData.supportsUnion(), is(EXPECTED_SUPPORTS_UNION));
    assertThat(metaData.supportsUnionAll(), is(EXPECTED_SUPPORTS_UNION_ALL));
    assertThat(metaData.getMaxBinaryLiteralLength(), is(EXPECTED_MAX_BINARY_LITERAL_LENGTH));
    assertThat(metaData.getMaxCharLiteralLength(), is(EXPECTED_MAX_CHAR_LITERAL_LENGTH));
    assertThat(metaData.getMaxColumnsInGroupBy(), is(EXPECTED_MAX_COLUMNS_IN_GROUP_BY));
    assertThat(metaData.getMaxColumnsInIndex(), is(EXPECTED_MAX_COLUMNS_IN_INDEX));
    assertThat(metaData.getMaxColumnsInOrderBy(), is(EXPECTED_MAX_COLUMNS_IN_ORDER_BY));
    assertThat(metaData.getMaxColumnsInSelect(), is(EXPECTED_MAX_COLUMNS_IN_SELECT));
    assertThat(metaData.getMaxConnections(), is(EXPECTED_MAX_CONNECTIONS));
    assertThat(metaData.getMaxCursorNameLength(), is(EXPECTED_MAX_CURSOR_NAME_LENGTH));
    assertThat(metaData.getMaxIndexLength(), is(EXPECTED_MAX_INDEX_LENGTH));
    assertThat(metaData.getMaxSchemaNameLength(), is(EXPECTED_SCHEMA_NAME_LENGTH));
    assertThat(metaData.getMaxProcedureNameLength(), is(EXPECTED_MAX_PROCEDURE_NAME_LENGTH));
    assertThat(metaData.getMaxCatalogNameLength(), is(EXPECTED_MAX_CATALOG_NAME_LENGTH));
    assertThat(metaData.getMaxRowSize(), is(EXPECTED_MAX_ROW_SIZE));
    assertThat(metaData.doesMaxRowSizeIncludeBlobs(), is(EXPECTED_MAX_ROW_SIZE_INCLUDES_BLOBS));
    assertThat(metaData.getMaxStatementLength(), is(EXPECTED_MAX_STATEMENT_LENGTH));
    assertThat(metaData.getMaxStatements(), is(EXPECTED_MAX_STATEMENTS));
    assertThat(metaData.getMaxTableNameLength(), is(EXPECTED_MAX_TABLE_NAME_LENGTH));
    assertThat(metaData.getMaxTablesInSelect(), is(EXPECTED_MAX_TABLES_IN_SELECT));
    assertThat(metaData.getMaxUserNameLength(), is(EXPECTED_MAX_USERNAME_LENGTH));
    assertThat(
        metaData.getDefaultTransactionIsolation(), is(EXPECTED_DEFAULT_TRANSACTION_ISOLATION));
    assertThat(metaData.supportsTransactions(), is(EXPECTED_TRANSACTIONS_SUPPORTED));
    assertThat(metaData.supportsBatchUpdates(), is(EXPECTED_BATCH_UPDATES_SUPPORTED));
    assertThat(metaData.supportsSavepoints(), is(EXPECTED_SAVEPOINTS_SUPPORTED));
    assertThat(metaData.supportsNamedParameters(), is(EXPECTED_NAMED_PARAMETERS_SUPPORTED));
    assertThat(metaData.locatorsUpdateCopy(), is(EXPECTED_LOCATORS_UPDATE_COPY));

    assertThat(
        metaData.supportsResultSetType(ResultSet.TYPE_SCROLL_INSENSITIVE),
        is(EXPECTED_TYPE_SCROLL_INSENSITIVE));
    assertThat(
        metaData.supportsResultSetType(ResultSet.TYPE_SCROLL_SENSITIVE),
        is(EXPECTED_TYPE_SCROLL_SENSITIVE));
    assertThat(
        metaData.supportsSchemasInPrivilegeDefinitions(),
        is(EXPECTED_SCHEMAS_IN_PRIVILEGE_DEFINITIONS));
    assertThat(
        metaData.supportsCatalogsInPrivilegeDefinitions(),
        is(EXPECTED_CATALOGS_IN_PRIVILEGE_DEFINITIONS));
    assertThat(
        metaData.supportsTransactionIsolationLevel(Connection.TRANSACTION_NONE),
        is(EXPECTED_TRANSACTION_NONE));
    assertThat(
        metaData.supportsTransactionIsolationLevel(Connection.TRANSACTION_READ_COMMITTED),
        is(EXPECTED_TRANSACTION_READ_COMMITTED));
    assertThat(
        metaData.supportsTransactionIsolationLevel(Connection.TRANSACTION_READ_UNCOMMITTED),
        is(EXPECTED_TRANSACTION_READ_UNCOMMITTED));
    assertThat(
        metaData.supportsTransactionIsolationLevel(Connection.TRANSACTION_REPEATABLE_READ),
        is(EXPECTED_TRANSACTION_REPEATABLE_READ));
    assertThat(
        metaData.supportsTransactionIsolationLevel(Connection.TRANSACTION_SERIALIZABLE),
        is(EXPECTED_TRANSACTION_SERIALIZABLE));
    assertThat(
        metaData.dataDefinitionCausesTransactionCommit(),
        is(EXPECTED_DATA_DEFINITION_CAUSES_TRANSACTION_COMMIT));
    assertThat(
        metaData.dataDefinitionIgnoredInTransactions(),
        is(EXPECTED_DATA_DEFINITIONS_IN_TRANSACTIONS_IGNORED));
    assertThat(
        metaData.supportsStoredFunctionsUsingCallSyntax(),
        is(EXPECTED_STORED_FUNCTIONS_USING_CALL_SYNTAX_SUPPORTED));
    assertThat(
        metaData.supportsIntegrityEnhancementFacility(),
        is(EXPECTED_SUPPORTS_INTEGRITY_ENHANCEMENT_FACILITY));
    assertThat(
        metaData.supportsDifferentTableCorrelationNames(),
        is(EXPECTED_SUPPORTS_DIFFERENT_TABLE_CORRELATION_NAMES));

    ThrowableAssertionUtils.simpleAssertThrowableClass(
        SQLException.class,
        () -> metaData.supportsTransactionIsolationLevel(Connection.TRANSACTION_SERIALIZABLE + 1));
    ThrowableAssertionUtils.simpleAssertThrowableClass(
        SQLException.class,
        () -> metaData.supportsResultSetType(ResultSet.HOLD_CURSORS_OVER_COMMIT));
  }

  @Test
  public void testGetColumnsCanBeAccessedByNames() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getColumns(null, null, null, null)) {
      resultSetTestUtils.testData(
          resultSet,
          ImmutableList.of(
              "TABLE_CAT",
              "TABLE_SCHEM",
              "TABLE_NAME",
              "COLUMN_NAME",
              "DATA_TYPE",
              "TYPE_NAME",
              "COLUMN_SIZE",
              "BUFFER_LENGTH",
              "DECIMAL_DIGITS",
              "NUM_PREC_RADIX",
              "NULLABLE",
              "REMARKS",
              "COLUMN_DEF",
              "SQL_DATA_TYPE",
              "SQL_DATETIME_SUB",
              "CHAR_OCTET_LENGTH",
              "ORDINAL_POSITION",
              "IS_NULLABLE",
              "SCOPE_CATALOG",
              "SCOPE_SCHEMA",
              "SCOPE_TABLE",
              "SOURCE_DATA_TYPE",
              "IS_AUTOINCREMENT",
              "IS_GENERATEDCOLUMN"),
          EXPECTED_GET_COLUMNS_RESULTS);
    }
  }

  @Test
  public void testGetProcedures() throws SQLException {
    try (final ResultSet resultSet = connection.getMetaData().getProcedures(null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetProceduresSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "PROCEDURE_CAT");
              put(2, "PROCEDURE_SCHEM");
              put(3, "PROCEDURE_NAME");
              put(4, "FUTURE_USE1");
              put(5, "FUTURE_USE2");
              put(6, "FUTURE_USE3");
              put(7, "REMARKS");
              put(8, "PROCEDURE_TYPE");
              put(9, "SPECIFIC_NAME");
            }
          };
      testEmptyResultSet(resultSet, expectedGetProceduresSchema);
    }
  }

  @Test
  public void testGetProcedureColumns() throws SQLException {
    try (ResultSet resultSet =
        connection.getMetaData().getProcedureColumns(null, null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetProcedureColumnsSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "PROCEDURE_CAT");
              put(2, "PROCEDURE_SCHEM");
              put(3, "PROCEDURE_NAME");
              put(4, "COLUMN_NAME");
              put(5, "COLUMN_TYPE");
              put(6, "DATA_TYPE");
              put(7, "TYPE_NAME");
              put(8, "PRECISION");
              put(9, "LENGTH");
              put(10, "SCALE");
              put(11, "RADIX");
              put(12, "NULLABLE");
              put(13, "REMARKS");
              put(14, "COLUMN_DEF");
              put(15, "SQL_DATA_TYPE");
              put(16, "SQL_DATETIME_SUB");
              put(17, "CHAR_OCTET_LENGTH");
              put(18, "ORDINAL_POSITION");
              put(19, "IS_NULLABLE");
              put(20, "SPECIFIC_NAME");
            }
          };
      testEmptyResultSet(resultSet, expectedGetProcedureColumnsSchema);
    }
  }

  @Test
  public void testGetColumnPrivileges() throws SQLException {
    try (ResultSet resultSet =
        connection.getMetaData().getColumnPrivileges(null, null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetColumnPrivilegesSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "TABLE_CAT");
              put(2, "TABLE_SCHEM");
              put(3, "TABLE_NAME");
              put(4, "COLUMN_NAME");
              put(5, "GRANTOR");
              put(6, "GRANTEE");
              put(7, "PRIVILEGE");
              put(8, "IS_GRANTABLE");
            }
          };
      testEmptyResultSet(resultSet, expectedGetColumnPrivilegesSchema);
    }
  }

  @Test
  public void testGetTablePrivileges() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getTablePrivileges(null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetTablePrivilegesSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "TABLE_CAT");
              put(2, "TABLE_SCHEM");
              put(3, "TABLE_NAME");
              put(4, "GRANTOR");
              put(5, "GRANTEE");
              put(6, "PRIVILEGE");
              put(7, "IS_GRANTABLE");
            }
          };
      testEmptyResultSet(resultSet, expectedGetTablePrivilegesSchema);
    }
  }

  @Test
  public void testGetBestRowIdentifier() throws SQLException {
    try (ResultSet resultSet =
        connection.getMetaData().getBestRowIdentifier(null, null, null, 0, true)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetBestRowIdentifierSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "SCOPE");
              put(2, "COLUMN_NAME");
              put(3, "DATA_TYPE");
              put(4, "TYPE_NAME");
              put(5, "COLUMN_SIZE");
              put(6, "BUFFER_LENGTH");
              put(7, "DECIMAL_DIGITS");
              put(8, "PSEUDO_COLUMN");
            }
          };
      testEmptyResultSet(resultSet, expectedGetBestRowIdentifierSchema);
    }
  }

  @Test
  public void testGetVersionColumns() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getVersionColumns(null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetVersionColumnsSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "SCOPE");
              put(2, "COLUMN_NAME");
              put(3, "DATA_TYPE");
              put(4, "TYPE_NAME");
              put(5, "COLUMN_SIZE");
              put(6, "BUFFER_LENGTH");
              put(7, "DECIMAL_DIGITS");
              put(8, "PSEUDO_COLUMN");
            }
          };
      testEmptyResultSet(resultSet, expectedGetVersionColumnsSchema);
    }
  }

  @Test
  public void testGetTypeInfo() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getTypeInfo()) {
      assertTypeInfoSchema(resultSet.getMetaData());
      ResultSetTestUtils.testData(resultSet, TYPE_INFO_COLUMNS, expectedTypeInfoRows());
    }
  }

  @Test
  public void testGetTypeInfoRowsAreOrderedByDataTypeAscending() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getTypeInfo()) {
      final List<String> actualTypeNames = new ArrayList<>();
      int previousDataType = Integer.MIN_VALUE;
      while (resultSet.next()) {
        final int dataType = resultSet.getInt("DATA_TYPE");
        assertTrue(
            dataType >= previousDataType,
            format(
                "getTypeInfo rows must be ordered by DATA_TYPE ascending, but %d came after %d",
                dataType, previousDataType));
        previousDataType = dataType;
        actualTypeNames.add(resultSet.getString("TYPE_NAME"));
      }

      assertEquals(EXPECTED_TYPE_INFO_SERVER_ROWS.size(), actualTypeNames.size());
      // Rows sharing a DATA_TYPE keep the order (server preference) they were received in.
      assertEquals(EXPECTED_TYPE_INFO_TYPE_NAMES, actualTypeNames);
    }
  }

  @Test
  public void testGetTypeInfoCreateParamsConversion() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getTypeInfo()) {
      final Map<String, Object> createParamsByTypeName = new LinkedHashMap<>();
      final Map<String, Boolean> wasNullByTypeName = new LinkedHashMap<>();
      while (resultSet.next()) {
        final String typeName = resultSet.getString("TYPE_NAME");
        final Object createParams = resultSet.getObject("CREATE_PARAMS");
        wasNullByTypeName.put(typeName, resultSet.wasNull());
        createParamsByTypeName.put(typeName, createParams);

        if (createParams != null) {
          assertTrue(
              createParams instanceof String,
              format(
                  "CREATE_PARAMS must be a String for %s, but was %s",
                  typeName, createParams.getClass().getName()));
        }
      }

      // A list of parameters is joined into a comma separated String, in list order.
      assertEquals("PRECISION,SCALE", createParamsByTypeName.get("DECIMAL"));
      assertEquals("LENGTH", createParamsByTypeName.get("VARCHAR"));
      assertEquals("precision", createParamsByTypeName.get("TIMESTAMP"));

      // An empty list is an empty String, which is not NULL.
      assertEquals("", createParamsByTypeName.get("BIT"));
      assertEquals(Boolean.FALSE, wasNullByTypeName.get("BIT"));

      // A NULL list stays NULL, and is not conflated with the empty String.
      assertNull(createParamsByTypeName.get("TINYINT"));
      assertEquals(Boolean.TRUE, wasNullByTypeName.get("TINYINT"));

      // The Flight schema's trailing interval_precision must not be exposed as a 19th column.
      assertEquals(18, resultSet.getMetaData().getColumnCount());
    }
  }

  @Test
  public void testGetTypeInfoUnknownPrecision() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getTypeInfo()) {
      assertTrue(resultSet.next());
      assertEquals("BIT", resultSet.getString("TYPE_NAME"));
      assertNull(resultSet.getObject("PRECISION"));
      assertTrue(resultSet.wasNull());
      assertEquals(0, resultSet.getInt("PRECISION"));
      assertTrue(resultSet.wasNull());
    }
  }

  @Test
  public void testGetTypeInfoEmpty() throws Exception {
    try (Connection emptyTypeInfoConnection =
            FLIGHT_SERVER_EMPTY_TYPE_INFO_TEST_RULE.getConnection(false);
        ResultSet resultSet = emptyTypeInfoConnection.getMetaData().getTypeInfo()) {
      assertTypeInfoSchema(resultSet.getMetaData());
      assertFalse(resultSet.next(), "a server without type info rows must return no rows");
    }
  }

  @Test
  public void testGetTypeInfoGetFlightInfoFailure() throws Exception {
    try (Connection failingConnection =
        FLIGHT_SERVER_TYPE_INFO_GET_INFO_FAILURE_TEST_RULE.getConnection(false)) {
      assertTypeInfoCallFails(failingConnection);
    }
  }

  @Test
  public void testGetTypeInfoGetStreamFailure() throws Exception {
    try (Connection failingConnection =
        FLIGHT_SERVER_TYPE_INFO_GET_STREAM_FAILURE_TEST_RULE.getConnection(false)) {
      assertTypeInfoCallFails(failingConnection);
    }
  }

  /**
   * A server that reports {@link CallStatus#UNIMPLEMENTED} while fetching the type info {@code
   * FlightInfo} must keep the historical JDBC contract: the empty 18 column result of {@code
   * super.getTypeInfo()}, not a {@link SQLException}.
   */
  @Test
  public void testGetTypeInfoGetFlightInfoUnimplementedFallsBack() throws Exception {
    try (Connection unimplementedConnection =
        FLIGHT_SERVER_TYPE_INFO_GET_INFO_UNIMPLEMENTED_TEST_RULE.getConnection(false)) {
      assertTypeInfoUnimplementedFallsBack(unimplementedConnection);
    }
  }

  /**
   * A server that reports {@link CallStatus#UNIMPLEMENTED} while the type info stream is
   * initialized must keep the historical JDBC contract: the empty 18 column result of {@code
   * super.getTypeInfo()}, not a {@link SQLException}.
   */
  @Test
  public void testGetTypeInfoGetStreamUnimplementedFallsBack() throws Exception {
    try (Connection unimplementedConnection =
        FLIGHT_SERVER_TYPE_INFO_GET_STREAM_UNIMPLEMENTED_TEST_RULE.getConnection(false)) {
      assertTypeInfoUnimplementedFallsBack(unimplementedConnection);
    }
  }

  @Test
  public void testGetTypeInfoReleasesResources() throws Exception {
    // Normal close after consuming every row.
    assertTypeInfoMemoryReleased(
        resultSet -> ResultSetTestUtils.testData(resultSet, expectedTypeInfoRows()));
    // Early close while rows are still pending.
    assertTypeInfoMemoryReleased(
        resultSet -> {
          assertTrue(resultSet.next());
          resultSet.getString("TYPE_NAME");
        });
    // Repeated next() calls after the last row are stable and do not leak.
    assertTypeInfoMemoryReleased(
        resultSet -> {
          while (resultSet.next()) {
            resultSet.getString("TYPE_NAME");
          }
          assertFalse(resultSet.next());
          assertFalse(resultSet.next());
        });
  }

  @Test
  public void testGetTypeInfoReleasesResourcesOnStreamFailure() throws Exception {
    try (Connection failingConnection =
        FLIGHT_SERVER_TYPE_INFO_GET_STREAM_FAILURE_TEST_RULE.getConnection(false)) {
      final BufferAllocator allocator =
          ((ArrowFlightConnection) failingConnection).getBufferAllocator();
      final long baseline = allocator.getAllocatedMemory();

      ThrowableAssertionUtils.simpleAssertThrowableClass(
          SQLException.class,
          () -> {
            try (ResultSet resultSet = failingConnection.getMetaData().getTypeInfo()) {
              while (resultSet.next()) {
                resultSet.getString("TYPE_NAME");
              }
            }
          });

      assertEquals(
          baseline,
          waitForAllocatedMemory(allocator, baseline),
          "a failed type info stream must release its buffers");
    }
  }

  @Test
  public void testGetIndexInfo() throws SQLException {
    try (ResultSet resultSet =
        connection.getMetaData().getIndexInfo(null, null, null, false, true)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetIndexInfoSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "TABLE_CAT");
              put(2, "TABLE_SCHEM");
              put(3, "TABLE_NAME");
              put(4, "NON_UNIQUE");
              put(5, "INDEX_QUALIFIER");
              put(6, "INDEX_NAME");
              put(7, "TYPE");
              put(8, "ORDINAL_POSITION");
              put(9, "COLUMN_NAME");
              put(10, "ASC_OR_DESC");
              put(11, "CARDINALITY");
              put(12, "PAGES");
              put(13, "FILTER_CONDITION");
            }
          };
      testEmptyResultSet(resultSet, expectedGetIndexInfoSchema);
    }
  }

  @Test
  public void testGetUDTs() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getUDTs(null, null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetUDTsSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "TYPE_CAT");
              put(2, "TYPE_SCHEM");
              put(3, "TYPE_NAME");
              put(4, "CLASS_NAME");
              put(5, "DATA_TYPE");
              put(6, "REMARKS");
              put(7, "BASE_TYPE");
            }
          };
      testEmptyResultSet(resultSet, expectedGetUDTsSchema);
    }
  }

  @Test
  public void testGetSuperTypes() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getSuperTypes(null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetSuperTypesSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "TYPE_CAT");
              put(2, "TYPE_SCHEM");
              put(3, "TYPE_NAME");
              put(4, "SUPERTYPE_CAT");
              put(5, "SUPERTYPE_SCHEM");
              put(6, "SUPERTYPE_NAME");
            }
          };
      testEmptyResultSet(resultSet, expectedGetSuperTypesSchema);
    }
  }

  @Test
  public void testGetSuperTables() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getSuperTables(null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetSuperTablesSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "TABLE_CAT");
              put(2, "TABLE_SCHEM");
              put(3, "TABLE_NAME");
              put(4, "SUPERTABLE_NAME");
            }
          };
      testEmptyResultSet(resultSet, expectedGetSuperTablesSchema);
    }
  }

  @Test
  public void testGetAttributes() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getAttributes(null, null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetAttributesSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "TYPE_CAT");
              put(2, "TYPE_SCHEM");
              put(3, "TYPE_NAME");
              put(4, "ATTR_NAME");
              put(5, "DATA_TYPE");
              put(6, "ATTR_TYPE_NAME");
              put(7, "ATTR_SIZE");
              put(8, "DECIMAL_DIGITS");
              put(9, "NUM_PREC_RADIX");
              put(10, "NULLABLE");
              put(11, "REMARKS");
              put(12, "ATTR_DEF");
              put(13, "SQL_DATA_TYPE");
              put(14, "SQL_DATETIME_SUB");
              put(15, "CHAR_OCTET_LENGTH");
              put(16, "ORDINAL_POSITION");
              put(17, "IS_NULLABLE");
              put(18, "SCOPE_CATALOG");
              put(19, "SCOPE_SCHEMA");
              put(20, "SCOPE_TABLE");
              put(21, "SOURCE_DATA_TYPE");
            }
          };
      testEmptyResultSet(resultSet, expectedGetAttributesSchema);
    }
  }

  @Test
  public void testGetClientInfoProperties() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getClientInfoProperties()) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetClientInfoPropertiesSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "NAME");
              put(2, "MAX_LEN");
              put(3, "DEFAULT_VALUE");
              put(4, "DESCRIPTION");
            }
          };
      testEmptyResultSet(resultSet, expectedGetClientInfoPropertiesSchema);
    }
  }

  @Test
  public void testGetFunctions() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getFunctions(null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetFunctionsSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "FUNCTION_CAT");
              put(2, "FUNCTION_SCHEM");
              put(3, "FUNCTION_NAME");
              put(4, "REMARKS");
              put(5, "FUNCTION_TYPE");
              put(6, "SPECIFIC_NAME");
            }
          };
      testEmptyResultSet(resultSet, expectedGetFunctionsSchema);
    }
  }

  @Test
  public void testGetFunctionColumns() throws SQLException {
    try (ResultSet resultSet =
        connection.getMetaData().getFunctionColumns(null, null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetFunctionColumnsSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "FUNCTION_CAT");
              put(2, "FUNCTION_SCHEM");
              put(3, "FUNCTION_NAME");
              put(4, "COLUMN_NAME");
              put(5, "COLUMN_TYPE");
              put(6, "DATA_TYPE");
              put(7, "TYPE_NAME");
              put(8, "PRECISION");
              put(9, "LENGTH");
              put(10, "SCALE");
              put(11, "RADIX");
              put(12, "NULLABLE");
              put(13, "REMARKS");
              put(14, "CHAR_OCTET_LENGTH");
              put(15, "ORDINAL_POSITION");
              put(16, "IS_NULLABLE");
              put(17, "SPECIFIC_NAME");
            }
          };
      testEmptyResultSet(resultSet, expectedGetFunctionColumnsSchema);
    }
  }

  @Test
  public void testGetPseudoColumns() throws SQLException {
    try (ResultSet resultSet = connection.getMetaData().getPseudoColumns(null, null, null, null)) {
      // Maps ordinal index to column name according to JDBC documentation
      final Map<Integer, String> expectedGetPseudoColumnsSchema =
          new HashMap<Integer, String>() {
            {
              put(1, "TABLE_CAT");
              put(2, "TABLE_SCHEM");
              put(3, "TABLE_NAME");
              put(4, "COLUMN_NAME");
              put(5, "DATA_TYPE");
              put(6, "COLUMN_SIZE");
              put(7, "DECIMAL_DIGITS");
              put(8, "NUM_PREC_RADIX");
              put(9, "COLUMN_USAGE");
              put(10, "REMARKS");
              put(11, "CHAR_OCTET_LENGTH");
              put(12, "IS_NULLABLE");
            }
          };
      testEmptyResultSet(resultSet, expectedGetPseudoColumnsSchema);
    }
  }

  private void testEmptyResultSet(
      final ResultSet resultSet, final Map<Integer, String> expectedResultSetSchema)
      throws SQLException {
    assertFalse(resultSet.next());
    final ResultSetMetaData resultSetMetaData = resultSet.getMetaData();
    for (final Map.Entry<Integer, String> entry : expectedResultSetSchema.entrySet()) {
      assertEquals(entry.getValue(), resultSetMetaData.getColumnLabel(entry.getKey()));
    }
  }

  /**
   * Asserts the JDBC contract of the 18 {@code getTypeInfo()} columns: exact labels, exact ordinals
   * and exact JDBC types (so a metadata type mismatch fails here rather than silently coercing).
   */
  private static void assertTypeInfoSchema(final ResultSetMetaData resultSetMetaData)
      throws SQLException {
    assertEquals(18, resultSetMetaData.getColumnCount());
    for (int ordinal = 1; ordinal <= TYPE_INFO_COLUMNS.size(); ordinal++) {
      assertEquals(
          TYPE_INFO_COLUMNS.get(ordinal - 1),
          resultSetMetaData.getColumnLabel(ordinal),
          format("unexpected column label at ordinal %d", ordinal));
      assertEquals(
          TYPE_INFO_COLUMN_TYPES.get(ordinal - 1),
          resultSetMetaData.getColumnType(ordinal),
          format(
              "unexpected JDBC type for column %s at ordinal %d",
              TYPE_INFO_COLUMNS.get(ordinal - 1), ordinal));
    }
  }

  /**
   * Asserts that {@code getTypeInfo()} fails with a {@link SQLException}, whether the server error
   * surfaces while fetching the {@code FlightInfo} or while streaming the rows.
   */
  private static void assertTypeInfoCallFails(final Connection metadataConnection) {
    ThrowableAssertionUtils.simpleAssertThrowableClass(
        SQLException.class,
        () -> {
          try (ResultSet resultSet = metadataConnection.getMetaData().getTypeInfo()) {
            while (resultSet.next()) {
              resultSet.getString("TYPE_NAME");
            }
          }
        });
  }

  /**
   * Asserts that a server which reports {@link CallStatus#UNIMPLEMENTED} for type info still
   * satisfies the JDBC fallback contract: {@code getTypeInfo()} does not throw, exposes the 18
   * empty {@code super.getTypeInfo()} columns, returns no rows and releases its buffers on close.
   */
  private static void assertTypeInfoUnimplementedFallsBack(final Connection metadataConnection)
      throws Exception {
    final BufferAllocator allocator =
        ((ArrowFlightConnection) metadataConnection).getBufferAllocator();
    final long baseline = allocator.getAllocatedMemory();

    assertDoesNotThrow(
        () -> {
          try (ResultSet resultSet = metadataConnection.getMetaData().getTypeInfo()) {
            assertTypeInfoSchema(resultSet.getMetaData());
            assertFalse(resultSet.next(), "a server without type info support must return no rows");
          }
        },
        "unimplemented type info must fall back to the empty JDBC result instead of failing");

    assertEquals(
        baseline,
        waitForAllocatedMemory(allocator, baseline),
        "the fallback type info result set must release its buffers when closed");
  }

  /**
   * Runs {@code consumer} against {@code getTypeInfo()} and asserts the connection allocator
   * returns to the memory baseline it had before the call, once the {@link ResultSet} is closed.
   */
  private static void assertTypeInfoMemoryReleased(final TypeInfoResultSetConsumer consumer)
      throws Exception {
    try (Connection cleanupConnection = FLIGHT_SERVER_TEST_EXTENSION.getConnection(false)) {
      final BufferAllocator allocator =
          ((ArrowFlightConnection) cleanupConnection).getBufferAllocator();
      final long baseline = allocator.getAllocatedMemory();
      try (ResultSet resultSet = cleanupConnection.getMetaData().getTypeInfo()) {
        consumer.accept(resultSet);
      }
      assertEquals(
          baseline,
          waitForAllocatedMemory(allocator, baseline),
          "the type info result set must release its buffers when closed");
    }
  }

  /**
   * Stream buffers may be released shortly after the logical close, so poll briefly before failing.
   */
  private static long waitForAllocatedMemory(final BufferAllocator allocator, final long baseline)
      throws InterruptedException {
    long allocated = allocator.getAllocatedMemory();
    for (int attempt = 0; attempt < 100 && allocated > baseline; attempt++) {
      Thread.sleep(20L);
      allocated = allocator.getAllocatedMemory();
    }
    return allocated;
  }

  /** The JDBC view of the canonical server rows: 18 columns, {@code CREATE_PARAMS} stringified. */
  private static List<List<Object>> expectedTypeInfoRows() {
    return EXPECTED_TYPE_INFO_SERVER_ROWS.stream()
        .map(ArrowDatabaseMetadataTest::expectedTypeInfoRow)
        .collect(toList());
  }

  @SuppressWarnings("unchecked")
  private static List<Object> expectedTypeInfoRow(final Object[] serverRow) {
    final List<String> createParams = (List<String>) serverRow[5];
    return Arrays.asList(
        serverRow[0],
        serverRow[1],
        serverRow[2],
        serverRow[3],
        serverRow[4],
        createParams == null ? null : String.join(",", createParams),
        toJdbcShort(serverRow[6]),
        serverRow[7],
        toJdbcShort(serverRow[8]),
        serverRow[9],
        serverRow[10],
        serverRow[11],
        serverRow[12],
        toJdbcShort(serverRow[13]),
        toJdbcShort(serverRow[14]),
        serverRow[15],
        serverRow[16],
        serverRow[17]);
  }

  /** {@code NULLABLE}, {@code SEARCHABLE} and the scale columns are {@code short} in JDBC. */
  private static Short toJdbcShort(final Object value) {
    return value == null ? null : ((Integer) value).shortValue();
  }

  /** Builds a real {@code GetXdbcTypeInfo} result stream for the given rows, in server order. */
  private static Consumer<ServerStreamListener> typeInfoResultProducer(final List<Object[]> rows) {
    return listener -> {
      try (final BufferAllocator allocator = new RootAllocator();
          final VectorSchemaRoot root =
              VectorSchemaRoot.create(Schemas.GET_TYPE_INFO_SCHEMA, allocator)) {
        listener.start(root);
        for (int start = 0; start < Math.max(1, rows.size()); start += 4) {
          root.clear();
          root.allocateNew();
          final int batchSize = Math.min(4, rows.size() - start);
          for (int row = 0; row < batchSize; row++) {
            final Object[] values = rows.get(start + row);
            setVarCharValue(root, "type_name", row, (String) values[0]);
            setIntValue(root, "data_type", row, (Integer) values[1]);
            setIntValue(root, "column_size", row, (Integer) values[2]);
            setVarCharValue(root, "literal_prefix", row, (String) values[3]);
            setVarCharValue(root, "literal_suffix", row, (String) values[4]);
            setCreateParamsValue(root, "create_params", row, (List<?>) values[5]);
            setIntValue(root, "nullable", row, (Integer) values[6]);
            setBitValue(root, "case_sensitive", row, (Boolean) values[7]);
            setIntValue(root, "searchable", row, (Integer) values[8]);
            setBitValue(root, "unsigned_attribute", row, (Boolean) values[9]);
            setBitValue(root, "fixed_prec_scale", row, (Boolean) values[10]);
            setBitValue(root, "auto_increment", row, (Boolean) values[11]);
            setVarCharValue(root, "local_type_name", row, (String) values[12]);
            setIntValue(root, "minimum_scale", row, (Integer) values[13]);
            setIntValue(root, "maximum_scale", row, (Integer) values[14]);
            setIntValue(root, "sql_data_type", row, (Integer) values[15]);
            setIntValue(root, "datetime_subcode", row, (Integer) values[16]);
            setIntValue(root, "num_prec_radix", row, (Integer) values[17]);
            setIntValue(root, "interval_precision", row, (Integer) values[18]);
          }
          root.setRowCount(batchSize);
          listener.putNext();
        }
      } catch (final Throwable throwable) {
        listener.error(throwable);
      } finally {
        listener.completed();
      }
    };
  }

  private static void setVarCharValue(
      final VectorSchemaRoot root, final String column, final int row, final String value) {
    final VarCharVector vector = (VarCharVector) root.getVector(column);
    if (value == null) {
      vector.setNull(row);
    } else {
      vector.setSafe(row, new Text(value));
    }
  }

  private static void setIntValue(
      final VectorSchemaRoot root, final String column, final int row, final Integer value) {
    final IntVector vector = (IntVector) root.getVector(column);
    if (value == null) {
      vector.setNull(row);
    } else {
      vector.setSafe(row, value);
    }
  }

  private static void setBitValue(
      final VectorSchemaRoot root, final String column, final int row, final Boolean value) {
    final BitVector vector = (BitVector) root.getVector(column);
    if (value == null) {
      vector.setNull(row);
    } else {
      vector.setSafe(row, value ? 1 : 0);
    }
  }

  private static void setCreateParamsValue(
      final VectorSchemaRoot root, final String column, final int row, final List<?> values) {
    final ListVector vector = (ListVector) root.getVector(column);
    final VarCharVector child = (VarCharVector) vector.getDataVector();
    final int start = vector.startNewValue(row);
    if (values == null) {
      vector.setNull(row);
      vector.endValue(row, 0);
      return;
    }
    for (int i = 0; i < values.size(); i++) {
      child.setSafe(start + i, new Text((String) values.get(i)));
    }
    vector.endValue(row, values.size());
  }

  /** A {@link ResultSet} consumer that may throw, used by the resource cleanup tests. */
  @FunctionalInterface
  private interface TypeInfoResultSetConsumer {
    void accept(ResultSet resultSet) throws SQLException;
  }

  @Test
  public void testGetColumnSize() {
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_BYTE),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Int(Byte.SIZE, true)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_SHORT),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Int(Short.SIZE, true)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_INT),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Int(Integer.SIZE, true)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_LONG),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Int(Long.SIZE, true)));

    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_VARCHAR_AND_BINARY),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Utf8()));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_VARCHAR_AND_BINARY),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Binary()));

    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_TIMESTAMP_SECONDS),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Timestamp(TimeUnit.SECOND, null)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_TIMESTAMP_MILLISECONDS),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Timestamp(TimeUnit.MILLISECOND, null)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_TIMESTAMP_MICROSECONDS),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_TIMESTAMP_NANOSECONDS),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Timestamp(TimeUnit.NANOSECOND, null)));

    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_TIME),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Time(TimeUnit.SECOND, Integer.SIZE)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_TIME_MILLISECONDS),
        ArrowDatabaseMetadata.getColumnSize(
            new ArrowType.Time(TimeUnit.MILLISECOND, Integer.SIZE)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_TIME_MICROSECONDS),
        ArrowDatabaseMetadata.getColumnSize(
            new ArrowType.Time(TimeUnit.MICROSECOND, Integer.SIZE)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_TIME_NANOSECONDS),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Time(TimeUnit.NANOSECOND, Integer.SIZE)));

    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.COLUMN_SIZE_DATE),
        ArrowDatabaseMetadata.getColumnSize(new ArrowType.Date(DateUnit.DAY)));

    assertNull(
        ArrowDatabaseMetadata.getColumnSize(
            new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE)));
  }

  @Test
  public void testGetDecimalDigits() {
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.NO_DECIMAL_DIGITS),
        ArrowDatabaseMetadata.getDecimalDigits(new ArrowType.Int(Byte.SIZE, true)));

    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.NO_DECIMAL_DIGITS),
        ArrowDatabaseMetadata.getDecimalDigits(new ArrowType.Timestamp(TimeUnit.SECOND, null)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.DECIMAL_DIGITS_TIME_MILLISECONDS),
        ArrowDatabaseMetadata.getDecimalDigits(
            new ArrowType.Timestamp(TimeUnit.MILLISECOND, null)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.DECIMAL_DIGITS_TIME_MICROSECONDS),
        ArrowDatabaseMetadata.getDecimalDigits(
            new ArrowType.Timestamp(TimeUnit.MICROSECOND, null)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.DECIMAL_DIGITS_TIME_NANOSECONDS),
        ArrowDatabaseMetadata.getDecimalDigits(new ArrowType.Timestamp(TimeUnit.NANOSECOND, null)));

    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.NO_DECIMAL_DIGITS),
        ArrowDatabaseMetadata.getDecimalDigits(new ArrowType.Time(TimeUnit.SECOND, Integer.SIZE)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.DECIMAL_DIGITS_TIME_MILLISECONDS),
        ArrowDatabaseMetadata.getDecimalDigits(
            new ArrowType.Time(TimeUnit.MILLISECOND, Integer.SIZE)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.DECIMAL_DIGITS_TIME_MICROSECONDS),
        ArrowDatabaseMetadata.getDecimalDigits(
            new ArrowType.Time(TimeUnit.MICROSECOND, Integer.SIZE)));
    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.DECIMAL_DIGITS_TIME_NANOSECONDS),
        ArrowDatabaseMetadata.getDecimalDigits(
            new ArrowType.Time(TimeUnit.NANOSECOND, Integer.SIZE)));

    assertEquals(
        Integer.valueOf(ArrowDatabaseMetadata.NO_DECIMAL_DIGITS),
        ArrowDatabaseMetadata.getDecimalDigits(new ArrowType.Date(DateUnit.DAY)));

    assertNull(ArrowDatabaseMetadata.getDecimalDigits(new ArrowType.Utf8()));
  }

  @Test
  public void testSqlToRegexLike() {
    assertEquals(".*", ArrowDatabaseMetadata.sqlToRegexLike("%"));
    assertEquals(".", ArrowDatabaseMetadata.sqlToRegexLike("_"));
    assertEquals("\\*", ArrowDatabaseMetadata.sqlToRegexLike("*"));
    assertEquals("T\\*E.S.*T", ArrowDatabaseMetadata.sqlToRegexLike("T*E_S%T"));
  }

  @Test
  public void testEmptySqlInfo() throws Exception {
    try (final Connection testConnection =
        FLIGHT_SERVER_EMPTY_SQLINFO_TEST_RULE.getConnection(false)) {
      final DatabaseMetaData metaData = testConnection.getMetaData();

      assertThat(metaData.getSQLKeywords(), is(""));
      assertThat(metaData.getNumericFunctions(), is(""));
      assertThat(metaData.getStringFunctions(), is(""));
      assertThat(metaData.getSystemFunctions(), is(""));
      assertThat(metaData.getTimeDateFunctions(), is(""));

      assertThat(metaData.getMaxBinaryLiteralLength(), is(0));
      assertThat(metaData.getMaxCharLiteralLength(), is(0));
      assertThat(metaData.getMaxColumnNameLength(), is(0));
      assertThat(metaData.getMaxColumnsInGroupBy(), is(0));
      assertThat(metaData.getMaxColumnsInIndex(), is(0));
      assertThat(metaData.getMaxColumnsInOrderBy(), is(0));
      assertThat(metaData.getMaxColumnsInSelect(), is(0));
      assertThat(metaData.getMaxColumnsInTable(), is(0));
      assertThat(metaData.getMaxConnections(), is(0));
      assertThat(metaData.getMaxCursorNameLength(), is(0));
      assertThat(metaData.getMaxIndexLength(), is(0));
      assertThat(metaData.getMaxSchemaNameLength(), is(0));
      assertThat(metaData.getMaxProcedureNameLength(), is(0));
      assertThat(metaData.getMaxCatalogNameLength(), is(0));
      assertThat(metaData.getMaxRowSize(), is(0));
      assertThat(metaData.getMaxStatementLength(), is(0));
      assertThat(metaData.getMaxStatements(), is(0));
      assertThat(metaData.getMaxTableNameLength(), is(0));
      assertThat(metaData.getMaxTablesInSelect(), is(0));
      assertThat(metaData.getMaxUserNameLength(), is(0));

      assertThat(metaData.supportsColumnAliasing(), is(false));
      assertThat(metaData.nullPlusNonNullIsNull(), is(false));
      assertThat(metaData.supportsTableCorrelationNames(), is(false));
      assertThat(metaData.supportsDifferentTableCorrelationNames(), is(false));
      assertThat(metaData.supportsExpressionsInOrderBy(), is(false));
      assertThat(metaData.supportsOrderByUnrelated(), is(false));
      assertThat(metaData.supportsLikeEscapeClause(), is(false));
      assertThat(metaData.supportsNonNullableColumns(), is(false));
      assertThat(metaData.supportsIntegrityEnhancementFacility(), is(false));
      assertThat(metaData.isCatalogAtStart(), is(false));
      assertThat(metaData.supportsSelectForUpdate(), is(false));
      assertThat(metaData.supportsStoredProcedures(), is(false));
      assertThat(metaData.supportsCorrelatedSubqueries(), is(false));
      assertThat(metaData.doesMaxRowSizeIncludeBlobs(), is(false));
      assertThat(metaData.supportsTransactions(), is(false));
      assertThat(metaData.dataDefinitionCausesTransactionCommit(), is(false));
      assertThat(metaData.dataDefinitionIgnoredInTransactions(), is(false));
      assertThat(metaData.supportsBatchUpdates(), is(false));
      assertThat(metaData.supportsSavepoints(), is(false));
      assertThat(metaData.supportsNamedParameters(), is(false));
      assertThat(metaData.locatorsUpdateCopy(), is(false));
      assertThat(metaData.supportsStoredFunctionsUsingCallSyntax(), is(false));
      assertThat(metaData.supportsGroupBy(), is(false));
      assertThat(metaData.supportsGroupByUnrelated(), is(false));
      assertThat(metaData.supportsMinimumSQLGrammar(), is(false));
      assertThat(metaData.supportsCoreSQLGrammar(), is(false));
      assertThat(metaData.supportsExtendedSQLGrammar(), is(false));
      assertThat(metaData.supportsANSI92EntryLevelSQL(), is(false));
      assertThat(metaData.supportsANSI92IntermediateSQL(), is(false));
      assertThat(metaData.supportsANSI92FullSQL(), is(false));
      assertThat(metaData.supportsOuterJoins(), is(false));
      assertThat(metaData.supportsFullOuterJoins(), is(false));
      assertThat(metaData.supportsLimitedOuterJoins(), is(false));
      assertThat(metaData.supportsSchemasInProcedureCalls(), is(false));
      assertThat(metaData.supportsSchemasInIndexDefinitions(), is(false));
      assertThat(metaData.supportsSchemasInPrivilegeDefinitions(), is(false));
      assertThat(metaData.supportsCatalogsInIndexDefinitions(), is(false));
      assertThat(metaData.supportsCatalogsInPrivilegeDefinitions(), is(false));
      assertThat(metaData.supportsPositionedDelete(), is(false));
      assertThat(metaData.supportsPositionedUpdate(), is(false));
      assertThat(metaData.supportsSubqueriesInComparisons(), is(false));
      assertThat(metaData.supportsSubqueriesInExists(), is(false));
      assertThat(metaData.supportsSubqueriesInIns(), is(false));
      assertThat(metaData.supportsSubqueriesInQuantifieds(), is(false));
      assertThat(metaData.supportsUnion(), is(false));
      assertThat(metaData.supportsUnionAll(), is(false));
      assertThat(metaData.supportsConvert(), is(false));

      assertThat(metaData.getDefaultTransactionIsolation(), is(Connection.TRANSACTION_NONE));
    }
  }
}
