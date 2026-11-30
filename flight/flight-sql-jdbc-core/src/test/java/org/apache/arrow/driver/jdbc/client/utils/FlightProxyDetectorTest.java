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
package org.apache.arrow.driver.jdbc.client.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.grpc.HttpConnectProxiedSocketAddress;
import io.grpc.ProxiedSocketAddress;
import java.net.InetSocketAddress;
import java.sql.SQLException;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

public class FlightProxyDetectorTest {
  private static final String PROXY_HOST = "localhost";
  private static final int PROXY_PORT = 3128;

  private static InetSocketAddress target(String host) {
    return InetSocketAddress.createUnresolved(host, 443);
  }

  @Test
  public void testProxyForTarget() throws Exception {
    final FlightProxyDetector detector =
        FlightProxyDetector.create(PROXY_HOST, PROXY_PORT, null, null, null);

    final ProxiedSocketAddress proxied = detector.proxyFor(target("flight.example.com"));

    final HttpConnectProxiedSocketAddress address =
        assertInstanceOf(HttpConnectProxiedSocketAddress.class, proxied);
    assertEquals(target("flight.example.com"), address.getTargetAddress());
    assertEquals(PROXY_PORT, ((InetSocketAddress) address.getProxyAddress()).getPort());
    assertEquals(PROXY_HOST, ((InetSocketAddress) address.getProxyAddress()).getHostString());
    assertNull(address.getUsername());
    assertNull(address.getPassword());
  }

  @Test
  public void testProxyCredentials() throws Exception {
    final FlightProxyDetector detector =
        FlightProxyDetector.create(PROXY_HOST, PROXY_PORT, "user", "secret", null);

    final HttpConnectProxiedSocketAddress address =
        assertInstanceOf(
            HttpConnectProxiedSocketAddress.class, detector.proxyFor(target("flight.example.com")));
    assertEquals("user", address.getUsername());
    assertEquals("secret", address.getPassword());
  }

  @ParameterizedTest
  @CsvSource({
    "localhost|*.internal, localhost, true",
    "localhost|*.internal, db.internal, true",
    "localhost|*.internal, flight.example.com, false",
    "*, flight.example.com, true",
  })
  public void testNonProxyHosts(String nonProxyHosts, String host, boolean direct)
      throws Exception {
    final FlightProxyDetector detector =
        FlightProxyDetector.create(PROXY_HOST, PROXY_PORT, null, null, nonProxyHosts);

    final ProxiedSocketAddress proxied = detector.proxyFor(target(host));

    if (direct) {
      assertNull(proxied);
    } else {
      assertInstanceOf(HttpConnectProxiedSocketAddress.class, proxied);
    }
  }

  @Test
  public void testInvalidConfigurations() {
    assertThrows(
        SQLException.class, () -> FlightProxyDetector.create(null, null, null, null, null));
    assertThrows(
        SQLException.class, () -> FlightProxyDetector.create(PROXY_HOST, 0, null, null, null));
    assertThrows(
        SQLException.class,
        () -> FlightProxyDetector.create(PROXY_HOST, PROXY_PORT, "user", null, null));
  }
}
