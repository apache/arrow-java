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

import static java.lang.Runtime.getRuntime;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.CATALOG;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.CONNECT_TIMEOUT_MILLIS;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.FOLLOW_ENDPOINT_LOCATIONS;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.HOST;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.HOSTNAME_OVERRIDE;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.PASSWORD;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.PORT;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.THREAD_POOL_SIZE;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.TLS_ROOT_CERTS;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.TRUST_STORE;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.USER;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.USE_CLIENT_CACHE;
import static org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty.USE_ENCRYPTION;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.nullValue;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.Duration;
import java.util.Properties;
import java.util.Random;
import java.util.function.Function;
import java.util.stream.Stream;
import org.apache.arrow.driver.jdbc.client.utils.FlightProxyDetector;
import org.apache.arrow.driver.jdbc.utils.ArrowFlightConnectionConfigImpl.ArrowFlightConnectionProperty;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

public final class ArrowFlightConnectionConfigImplTest {

  private static final Random RANDOM = new Random(12L);

  private Properties properties;
  private ArrowFlightConnectionConfigImpl arrowFlightConnectionConfig;

  public ArrowFlightConnectionProperty property;
  public Object value;
  public Function<ArrowFlightConnectionConfigImpl, ?> arrowFlightConnectionConfigFunction;

  @BeforeEach
  public void setUp() {
    properties = new Properties();
    arrowFlightConnectionConfig = new ArrowFlightConnectionConfigImpl(properties);
  }

  @ParameterizedTest
  @MethodSource("provideParameters")
  public void testGetProperty(
      ArrowFlightConnectionProperty property,
      Object value,
      Object expected,
      Function<ArrowFlightConnectionConfigImpl, ?> configFunction) {
    properties.put(property.camelName(), value);
    arrowFlightConnectionConfigFunction = configFunction;
    assertThat(configFunction.apply(arrowFlightConnectionConfig), is(expected));
    assertThat(
        arrowFlightConnectionConfigFunction.apply(arrowFlightConnectionConfig), is(expected));
  }

  @ParameterizedTest
  @ValueSource(strings = {"true", "TRUE", "True", "tRuE", "1"})
  public void testUseEncryptionAcceptsTruthyValuesCaseInsensitively(String value) {
    // A connection string value like "TRUE" must enable TLS. Parsing it as false would
    // silently downgrade the connection to plaintext and leak credentials.
    properties.put(USE_ENCRYPTION.camelName(), value);
    assertThat(arrowFlightConnectionConfig.useEncryption(), is(true));
  }

  @ParameterizedTest
  @ValueSource(strings = {"false", "FALSE", "0", ""})
  public void testUseEncryptionRejectsFalsyValues(String value) {
    properties.put(USE_ENCRYPTION.camelName(), value);
    assertThat(arrowFlightConnectionConfig.useEncryption(), is(false));
  }

  @Test
  public void testFollowEndpointLocationsDefaultsToTrue() {
    assertThat(arrowFlightConnectionConfig.followEndpointLocations(), is(true));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " "})
  public void testBlankHostnameOverrideIsNull(String value) {
    properties.put(HOSTNAME_OVERRIDE.camelName(), value);
    assertThat(arrowFlightConnectionConfig.getHostnameOverride(), is(nullValue()));
  }

  @Test
  public void testHostnameOverrideIsTrimmed() {
    properties.put(HOSTNAME_OVERRIDE.camelName(), " flight.example.com ");
    assertThat(arrowFlightConnectionConfig.getHostnameOverride(), is("flight.example.com"));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " "})
  public void testBlankTrustStoreIsNull(String value) {
    properties.put(TRUST_STORE.camelName(), value);
    assertThat(arrowFlightConnectionConfig.getTrustStorePath(), is(nullValue()));
  }

  @ParameterizedTest
  @ValueSource(strings = {"", " "})
  public void testBlankTlsRootCertsIsNull(String value) {
    properties.put(TLS_ROOT_CERTS.camelName(), value);
    assertThat(arrowFlightConnectionConfig.getTlsRootCertificatesPath(), is(nullValue()));
  }

  @Test
  public void testProxyDetectorDisabledByDefault() throws SQLException {
    properties.put("proxyHost", "localhost");
    properties.put("proxyPort", "3128");

    // The proxy properties are ignored unless useProxy is enabled.
    assertNull(arrowFlightConnectionConfig.getProxyDetector());
  }

  @Test
  public void testProxyDetectorEnabled() throws SQLException {
    properties.put("useProxy", "true");
    properties.put("proxyHost", "localhost");
    properties.put("proxyPort", "3128");
    properties.put("nonProxyHosts", "*.internal");

    final FlightProxyDetector proxyDetector = arrowFlightConnectionConfig.getProxyDetector();

    assertNotNull(proxyDetector);
  }

  @Test
  public void testProxyDetectorEnabledWithoutHostFails() {
    properties.put("useProxy", "true");

    assertThrows(SQLException.class, arrowFlightConnectionConfig::getProxyDetector);
  }

  @Test
  public void testInvalidProxyPort() {
    properties.put("useProxy", "true");
    properties.put("proxyHost", "localhost");
    properties.put("proxyPort", "not-a-port");

    assertThrows(SQLException.class, arrowFlightConnectionConfig::getProxyDetector);
  }

  @Test
  public void testProxyPropertiesAreNotHeaders() {
    properties.put("useProxy", "true");
    properties.put("proxyHost", "localhost");
    properties.put("proxyPort", "3128");
    properties.put("proxyUser", "user");
    properties.put("proxyPassword", "secret");
    properties.put("nonProxyHosts", "localhost");

    // Built-in properties must not be sent to the server as gRPC headers, least of all the proxy
    // credentials.
    assertTrue(arrowFlightConnectionConfig.getHeaderAttributes().isEmpty());
  }

  public static Stream<Arguments> provideParameters() {
    int port = RANDOM.nextInt(Short.toUnsignedInt(Short.MAX_VALUE));
    boolean useEncryption = RANDOM.nextBoolean();
    int threadPoolSize = RANDOM.nextInt(getRuntime().availableProcessors());
    return Stream.of(
        Arguments.of(
            HOST,
            "host",
            "host",
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getHost),
        Arguments.of(
            PORT,
            port,
            port,
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getPort),
        Arguments.of(
            USER,
            "user",
            "user",
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getUser),
        Arguments.of(
            PASSWORD,
            "password",
            "password",
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getPassword),
        Arguments.of(
            USE_ENCRYPTION,
            useEncryption,
            useEncryption,
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::useEncryption),
        Arguments.of(
            HOSTNAME_OVERRIDE,
            "flight.example.com",
            "flight.example.com",
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getHostnameOverride),
        Arguments.of(
            TRUST_STORE,
            "/path/to/truststore.jks",
            "/path/to/truststore.jks",
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getTrustStorePath),
        Arguments.of(
            TLS_ROOT_CERTS,
            "/path/to/ca.pem",
            "/path/to/ca.pem",
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getTlsRootCertificatesPath),
        Arguments.of(
            THREAD_POOL_SIZE,
            threadPoolSize,
            threadPoolSize,
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::threadPoolSize),
        Arguments.of(
            CATALOG,
            "catalog",
            "catalog",
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getCatalog),
        Arguments.of(
            CONNECT_TIMEOUT_MILLIS,
            5000,
            Duration.ofMillis(5000),
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::getConnectTimeout),
        Arguments.of(
            USE_CLIENT_CACHE,
            false,
            false,
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::useClientCache),
        Arguments.of(
            FOLLOW_ENDPOINT_LOCATIONS,
            false,
            false,
            (Function<ArrowFlightConnectionConfigImpl, ?>)
                ArrowFlightConnectionConfigImpl::followEndpointLocations));
  }
}
