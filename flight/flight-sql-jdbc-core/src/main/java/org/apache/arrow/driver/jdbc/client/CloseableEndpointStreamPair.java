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
package org.apache.arrow.driver.jdbc.client;

import org.apache.arrow.flight.FlightStream;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.util.AutoCloseables;
import org.apache.arrow.util.Preconditions;

/** Represents a connection to a {@link org.apache.arrow.flight.FlightEndpoint}. */
public class CloseableEndpointStreamPair implements AutoCloseable {

  private final FlightStream stream;
  private final FlightSqlClient client;
  // The queue worker can still be reading this endpoint while JDBC iterates another one.
  private volatile byte[] latestMetadata;

  public CloseableEndpointStreamPair(FlightStream stream, FlightSqlClient client) {
    this.stream = Preconditions.checkNotNull(stream);
    this.client = client;
  }

  public FlightStream getStream() {
    return stream;
  }

  /** Advances the stream and saves any metadata before the next message releases its buffer. */
  public boolean next() {
    if (!stream.next()) {
      return false;
    }
    ArrowBuf metadata = stream.getLatestMetadata();
    if (metadata != null) {
      latestMetadata =
          metadata.getBytesAsArray(
              metadata.readerIndex(), Math.toIntExact(metadata.readableBytes()));
    }
    return true;
  }

  /** Returns a copy of the last non-null metadata seen by {@link #next()}, or null if none. */
  public byte[] getLatestMetadata() {
    final byte[] value = latestMetadata;
    return value == null ? null : value.clone();
  }

  @Override
  public void close() throws Exception {
    AutoCloseables.close(stream, client);
  }
}
