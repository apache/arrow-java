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

import static org.apache.arrow.driver.jdbc.utils.FlightEndpointDataQueue.createNewQueue;

import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Iterator;
import java.util.List;
import java.util.Optional;
import java.util.TimeZone;
import java.util.concurrent.TimeUnit;
import org.apache.arrow.driver.jdbc.client.CloseableEndpointStreamPair;
import org.apache.arrow.driver.jdbc.utils.FlightEndpointDataQueue;
import org.apache.arrow.driver.jdbc.utils.VectorSchemaRootTransformer;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.calcite.avatica.AvaticaConnection;
import org.apache.calcite.avatica.AvaticaResultSet;
import org.apache.calcite.avatica.AvaticaResultSetMetaData;
import org.apache.calcite.avatica.AvaticaStatement;
import org.apache.calcite.avatica.Meta;
import org.apache.calcite.avatica.QueryState;

/**
 * {@link ResultSet} implementation for Arrow Flight used to access the results of multiple {@link
 * FlightStream} objects.
 */
public final class ArrowFlightJdbcFlightStreamResultSet
    extends ArrowFlightJdbcVectorSchemaRootResultSet {

  private final ArrowFlightConnection connection;
  private final FlightInfo flightInfo;
  private List<CloseableEndpointStreamPair> endpoints = List.of();
  private List<byte[]> closedEndpointMetadata;
  private CloseableEndpointStreamPair currentEndpointData;
  private FlightEndpointDataQueue flightEndpointDataQueue;
  private volatile boolean cancelled;

  private VectorSchemaRootTransformer transformer;
  private VectorSchemaRoot currentVectorSchemaRoot;

  private Schema schema;
  private Integer id = null; // used for metadata result sets only

  /** Public constructor used by ArrowFlightJdbcFactory. */
  ArrowFlightJdbcFlightStreamResultSet(
      final AvaticaStatement statement,
      final QueryState state,
      final Meta.Signature signature,
      final ResultSetMetaData resultSetMetaData,
      final TimeZone timeZone,
      final Meta.Frame firstFrame)
      throws SQLException {
    super(statement, state, signature, resultSetMetaData, timeZone, firstFrame);
    this.connection = (ArrowFlightConnection) statement.connection;
    this.flightInfo = ((ArrowFlightInfoStatement) statement).executeFlightInfoQuery();
  }

  /** Private constructor for fromFlightInfo. */
  private ArrowFlightJdbcFlightStreamResultSet(
      final ArrowFlightConnection connection,
      final QueryState state,
      final Meta.Signature signature,
      final ResultSetMetaData resultSetMetaData,
      final TimeZone timeZone,
      final Meta.Frame firstFrame,
      final FlightInfo flightInfo)
      throws SQLException {
    super(null, state, signature, resultSetMetaData, timeZone, firstFrame);
    this.connection = connection;
    this.flightInfo = flightInfo;
    this.id = connection.getNewMetadataResultSetId(this);
  }

  /**
   * Create a {@link ResultSet} which pulls data from given {@link FlightInfo}. This is used to
   * fetch result sets from DatabaseMetadata calls and skips the Avatica factory.
   *
   * @param connection The connection linked to the returned ResultSet.
   * @param flightInfo The FlightInfo from which data will be iterated by the returned ResultSet.
   * @param transformer Optional transformer for processing VectorSchemaRoot before access from
   *     ResultSet
   * @return A ResultSet which pulls data from given FlightInfo.
   */
  static ArrowFlightJdbcFlightStreamResultSet fromFlightInfo(
      final ArrowFlightConnection connection,
      final FlightInfo flightInfo,
      final VectorSchemaRootTransformer transformer)
      throws SQLException {
    // Similar to how org.apache.calcite.avatica.util.ArrayFactoryImpl does

    final TimeZone timeZone = TimeZone.getDefault();
    final QueryState state = new QueryState();

    final Meta.Signature signature = ArrowFlightMetaImpl.buildDefaultSignature();

    final AvaticaResultSetMetaData resultSetMetaData =
        new AvaticaResultSetMetaData(null, null, signature);
    final ArrowFlightJdbcFlightStreamResultSet resultSet =
        new ArrowFlightJdbcFlightStreamResultSet(
            connection, state, signature, resultSetMetaData, timeZone, null, flightInfo);

    resultSet.transformer = transformer;

    resultSet.populateData();
    return resultSet;
  }

  private void loadNewQueue() {
    Optional.ofNullable(flightEndpointDataQueue).ifPresent(AutoCloseables::closeNoChecked);
    flightEndpointDataQueue = createNewQueue(connection.getExecutorService());
  }

  private void loadNewFlightStream() throws SQLException {
    if (currentEndpointData != null) {
      AutoCloseables.closeNoChecked(currentEndpointData);
    }
    this.currentEndpointData = getNextEndpointStream(true);
  }

  @Override
  protected AvaticaResultSet execute() throws SQLException {
    if (flightInfo != null) {
      schema = flightInfo.getSchemaOptional().orElse(null);
      populateData();
    }
    return this;
  }

  private void populateData() throws SQLException {
    loadNewQueue();
    endpoints = connection.getClientHandler().getStreams(flightInfo);
    enqueueEndpointData(flightEndpointDataQueue, endpoints);
    loadNewFlightStream();

    // Ownership of the root will be passed onto the cursor.
    if (currentEndpointData != null) {
      populateDataForCurrentFlightStream();
    }
  }

  private void populateDataForCurrentFlightStream() throws SQLException {
    final VectorSchemaRoot originalRoot = currentEndpointData.getStream().getRoot();

    if (transformer != null) {
      try {
        currentVectorSchemaRoot = transformer.transform(originalRoot, currentVectorSchemaRoot);
      } catch (final Exception e) {
        throw new SQLException("Failed to transform VectorSchemaRoot.", e);
      }
    } else {
      currentVectorSchemaRoot = originalRoot;
    }

    populateData(currentVectorSchemaRoot, schema);
  }

  /** Expose appMetadata associated with the underlying FlightInfo for this ResultSet. */
  public byte[] getAppMetadata() {
    return flightInfo.getAppMetadata();
  }

  /**
   * Returns a copy of the application metadata attached to the currently loaded row batch, or null
   * if there is no such metadata. See {@link #getLatestMetadataByEndpoint()} for trailing metadata.
   */
  public byte[] getCurrentBatchMetadata() {
    if (currentEndpointData == null
        || currentEndpointData.getStream().getLatestMetadata() == null) {
      return null;
    }
    return currentEndpointData.getLatestMetadata();
  }

  /**
   * Returns a copy of the last non-null application metadata read from each endpoint, in {@link
   * FlightInfo#getEndpoints()} order. An entry is null until the driver reads metadata from that
   * endpoint. Each data or metadata-only message carrying metadata replaces the previous value.
   *
   * <p>The driver may read ahead on other endpoints. After {@link #next()} has reached the end of
   * all streams, the entries include any trailers, even from endpoints with no rows. The last
   * values read remain available after the result set closes, including when the statement uses
   * {@link java.sql.Statement#closeOnCompletion()}.
   */
  public synchronized List<byte[]> getLatestMetadataByEndpoint() {
    if (closedEndpointMetadata != null) {
      final List<byte[]> metadata = new ArrayList<>(closedEndpointMetadata.size());
      for (byte[] value : closedEndpointMetadata) {
        metadata.add(value == null ? null : value.clone());
      }
      return metadata;
    }
    final List<byte[]> metadata = new ArrayList<>(endpoints.size());
    for (CloseableEndpointStreamPair endpoint : endpoints) {
      metadata.add(endpoint.getLatestMetadata());
    }
    return metadata;
  }

  @Override
  public boolean next() throws SQLException {
    if (currentVectorSchemaRoot == null) {
      return false;
    }
    while (true) {
      final boolean hasNext = super.next();
      final int maxRows = statement != null ? statement.getMaxRows() : 0;
      if (maxRows != 0 && this.getRow() > maxRows) {
        if (statement.isCloseOnCompletion()) {
          statement.close();
        }
        return false;
      }

      if (hasNext) {
        return true;
      }

      try {
        if (currentEndpointData != null) {
          currentEndpointData.getStream().getRoot().clear();
          if (currentEndpointData.next()) {
            populateDataForCurrentFlightStream();
            continue;
          }

          enqueueEndpointData(currentEndpointData);
        }

        currentEndpointData = getNextEndpointStream(false);
      } catch (final FlightRuntimeException e) {
        // A concurrent statement.cancel() (or close) cancels in-flight FlightStreams,
        // which surface here as CANCELLED. Normalize to Avatica's "Statement canceled".
        if ((cancelled || flightEndpointDataQueue.isClosed())
            && e.status().code() == CallStatus.CANCELLED.code()) {
          throw AvaticaConnection.HELPER.createException("Statement canceled");
        }
        throw e;
      }

      if (currentEndpointData != null) {
        populateDataForCurrentFlightStream();
        continue;
      }

      // Cancellation can wake the reader before queue cleanup completes.
      if (cancelled || flightEndpointDataQueue.isClosed()) {
        throw AvaticaConnection.HELPER.createException("Statement canceled");
      }

      if (statement != null && statement.isCloseOnCompletion()) {
        statement.close();
      }

      return false;
    }
  }

  @Override
  protected void cancel() {
    cancelled = true;
    super.cancel();
    final CloseableEndpointStreamPair currentEndpoint = this.currentEndpointData;
    if (currentEndpoint != null) {
      currentEndpoint.getStream().cancel("Cancel", null);
    }

    if (flightEndpointDataQueue != null) {
      try {
        flightEndpointDataQueue.close();
      } catch (final Exception e) {
        throw new RuntimeException(e);
      }
    }
  }

  @Override
  public synchronized void close() {

    try {
      if (isClosed()) {
        return;
      }
      this.connection.onResultSetClose(id);
      if (flightEndpointDataQueue != null) {
        // flightStreamQueue should close currentFlightStream internally
        flightEndpointDataQueue.close();
      } else if (currentEndpointData != null) {
        // close is only called for currentFlightStream if there's no queue
        currentEndpointData.close();
      }

    } catch (final Exception e) {
      throw new RuntimeException(e);
    } finally {
      if (closedEndpointMetadata == null) {
        closedEndpointMetadata = getLatestMetadataByEndpoint();
        endpoints = List.of();
      }
      super.close();
    }
  }

  private CloseableEndpointStreamPair getNextEndpointStream(final boolean canTimeout)
      throws SQLException {
    try {
      if (canTimeout) {
        final int statementTimeout = statement != null ? statement.getQueryTimeout() : 0;
        return statementTimeout != 0
            ? flightEndpointDataQueue.next(statementTimeout, TimeUnit.SECONDS)
            : flightEndpointDataQueue.next();
      } else {
        return flightEndpointDataQueue.next();
      }
    } catch (final IllegalStateException e) {
      throw normalizeClosedQueueException(flightEndpointDataQueue, e);
    }
  }

  static void enqueueEndpointData(
      final FlightEndpointDataQueue queue,
      final Collection<CloseableEndpointStreamPair> endpointRequests)
      throws SQLException {
    final Iterator<CloseableEndpointStreamPair> endpointIterator = endpointRequests.iterator();
    while (endpointIterator.hasNext()) {
      final CloseableEndpointStreamPair endpointRequest = endpointIterator.next();
      try {
        queue.enqueue(endpointRequest);
      } catch (final IllegalStateException e) {
        final SQLException exception = normalizeClosedQueueException(queue, e);
        closeRejectedEndpoint(endpointRequest, exception);
        endpointIterator.forEachRemaining(endpoint -> closeRejectedEndpoint(endpoint, exception));
        throw exception;
      }
    }
  }

  private void enqueueEndpointData(final CloseableEndpointStreamPair endpointRequest)
      throws SQLException {
    try {
      flightEndpointDataQueue.enqueue(endpointRequest);
    } catch (final IllegalStateException e) {
      throw normalizeClosedQueueException(flightEndpointDataQueue, e);
    }
  }

  private static void closeRejectedEndpoint(
      final CloseableEndpointStreamPair endpoint, final SQLException exception) {
    try {
      endpoint.close();
    } catch (final Exception closeException) {
      exception.addSuppressed(closeException);
    }
  }

  private static SQLException normalizeClosedQueueException(
      final FlightEndpointDataQueue queue, final IllegalStateException exception) {
    if (queue.isClosed()) {
      return AvaticaConnection.HELPER.createException("Statement canceled");
    }
    throw exception;
  }
}
