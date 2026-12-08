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

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.sql.Types;
import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.TimeZone;
import org.apache.arrow.driver.jdbc.accessor.impl.numeric.ArrowFlightJdbcBaseIntVectorAccessor;
import org.apache.arrow.driver.jdbc.utils.ConvertUtils;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.calcite.avatica.AvaticaConnection;
import org.apache.calcite.avatica.AvaticaResultSet;
import org.apache.calcite.avatica.AvaticaResultSetMetaData;
import org.apache.calcite.avatica.AvaticaSite;
import org.apache.calcite.avatica.AvaticaStatement;
import org.apache.calcite.avatica.ColumnMetaData;
import org.apache.calcite.avatica.Meta;
import org.apache.calcite.avatica.Meta.Frame;
import org.apache.calcite.avatica.Meta.Signature;
import org.apache.calcite.avatica.QueryState;
import org.apache.calcite.avatica.util.Cursor;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** {@link ResultSet} implementation used to access a {@link VectorSchemaRoot}. */
public class ArrowFlightJdbcVectorSchemaRootResultSet extends AvaticaResultSet {

  private static final Logger LOGGER =
      LoggerFactory.getLogger(ArrowFlightJdbcVectorSchemaRootResultSet.class);
  VectorSchemaRoot vectorSchemaRoot;

  ArrowFlightJdbcVectorSchemaRootResultSet(
      final AvaticaStatement statement,
      final QueryState state,
      final Signature signature,
      final ResultSetMetaData resultSetMetaData,
      final TimeZone timeZone,
      final Frame firstFrame)
      throws SQLException {
    super(statement, state, signature, resultSetMetaData, timeZone, firstFrame);
  }

  /**
   * Instantiate a ResultSet backed up by given VectorSchemaRoot.
   *
   * @param vectorSchemaRoot root from which the ResultSet will access.
   * @return a ResultSet which accesses the given VectorSchemaRoot
   */
  public static ArrowFlightJdbcVectorSchemaRootResultSet fromVectorSchemaRoot(
      final VectorSchemaRoot vectorSchemaRoot) throws SQLException {
    // Similar to how org.apache.calcite.avatica.util.ArrayFactoryImpl does

    final TimeZone timeZone = TimeZone.getDefault();
    final QueryState state = new QueryState();

    final Meta.Signature signature = ArrowFlightMetaImpl.buildDefaultSignature();

    final AvaticaResultSetMetaData resultSetMetaData =
        new AvaticaResultSetMetaData(null, null, signature);
    final ArrowFlightJdbcVectorSchemaRootResultSet resultSet =
        new ArrowFlightJdbcVectorSchemaRootResultSet(
            null, state, signature, resultSetMetaData, timeZone, null);

    resultSet.populateData(vectorSchemaRoot);
    return resultSet;
  }

  @Override
  protected AvaticaResultSet execute() throws SQLException {
    throw new RuntimeException("Can only execute with execute(VectorSchemaRoot)");
  }

  void populateData(final VectorSchemaRoot vectorSchemaRoot) {
    populateData(vectorSchemaRoot, null);
  }

  void populateData(final VectorSchemaRoot vectorSchemaRoot, final Schema schema) {
    Schema currentSchema = schema == null ? vectorSchemaRoot.getSchema() : schema;
    final List<ColumnMetaData> columns =
        ConvertUtils.convertArrowFieldsToColumnMetaDataList(currentSchema.getFields());
    signature.columns.clear();
    signature.columns.addAll(columns);

    this.vectorSchemaRoot = vectorSchemaRoot;
    execute2(new ArrowFlightJdbcCursor(vectorSchemaRoot), this.signature.columns);
  }

  /**
   * The default method in AvaticaResultSet does not properly handle TIMESTASMP_WITH_TIMEZONE, so we
   * override here to add support. Integer columns are read through their accessor, which returns a
   * class wide enough for unsigned values instead of the same-width signed one.
   *
   * @param columnIndex the first column is 1, the second is 2, ...
   * @return Object
   * @throws SQLException if there is an underlying exception
   */
  @Override
  public Object getObject(int columnIndex) throws SQLException {
    this.checkOpen();

    Cursor.Accessor accessor;
    try {
      accessor = accessorList.get(columnIndex - 1);
    } catch (IndexOutOfBoundsException e) {
      throw AvaticaConnection.HELPER.createException("invalid column ordinal: " + columnIndex);
    }

    ColumnMetaData metaData = columnMetaDataList.get(columnIndex - 1);
    if (metaData.type.id == Types.TIMESTAMP_WITH_TIMEZONE) {
      return accessor.getTimestamp(localCalendar);
    } else if (accessor instanceof ArrowFlightJdbcBaseIntVectorAccessor) {
      return accessor.getObject();
    } else {
      return AvaticaSite.get(accessor, metaData.type.id, true, localCalendar);
    }
  }

  @Override
  protected void cancel() {
    signature.columns.clear();
    super.cancel();
    try {
      AutoCloseables.close(vectorSchemaRoot);
    } catch (final Exception e) {
      throw new RuntimeException(e);
    }
  }

  @Override
  public void close() {
    final Set<Exception> exceptions = new HashSet<>();
    try {
      if (isClosed()) {
        return;
      }
    } catch (final SQLException e) {
      exceptions.add(e);
    }
    try {
      AutoCloseables.close(vectorSchemaRoot);
    } catch (final Exception e) {
      exceptions.add(e);
    }
    try {
      super.close();
    } catch (final Exception e) {
      exceptions.add(e);
    }
    exceptions.parallelStream().forEach(e -> LOGGER.error(e.getMessage(), e));
    exceptions.stream()
        .findAny()
        .ifPresent(
            e -> {
              throw new RuntimeException(e);
            });
  }
}
