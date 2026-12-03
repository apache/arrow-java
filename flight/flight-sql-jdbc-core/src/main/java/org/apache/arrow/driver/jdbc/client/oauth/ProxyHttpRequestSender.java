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
package org.apache.arrow.driver.jdbc.client.oauth;

import com.nimbusds.oauth2.sdk.http.HTTPRequestSender;
import com.nimbusds.oauth2.sdk.http.ReadOnlyHTTPRequest;
import com.nimbusds.oauth2.sdk.http.ReadOnlyHTTPResponse;
import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.Authenticator;
import java.net.InetSocketAddress;
import java.net.PasswordAuthentication;
import java.net.ProxySelector;
import java.net.Socket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import javax.net.ssl.SSLParameters;
import javax.net.ssl.SSLSocket;
import javax.net.ssl.SSLSocketFactory;
import org.checkerframework.checker.nullness.qual.Nullable;

/**
 * An {@link HTTPRequestSender} that sends the OAuth token requests through an HTTP proxy, with
 * optional proxy authentication.
 *
 * <p>HTTPS requests are sent through a CONNECT tunnel opened by this class, which sends the proxy
 * credentials preemptively. The JDK HTTP clients disable Basic proxy authentication for tunnels by
 * default ({@code jdk.http.auth.tunneling.disabledSchemes}) and offer no per-request way to
 * override it.
 */
final class ProxyHttpRequestSender implements HTTPRequestSender {
  // Headers that are managed by this sender and must not be copied from the request.
  private static final Set<String> RESTRICTED_HEADERS =
      Set.of("connection", "content-length", "expect", "host", "upgrade");

  private final InetSocketAddress proxyAddress;
  private final @Nullable String proxyUser;
  private final @Nullable String proxyPassword;

  ProxyHttpRequestSender(
      InetSocketAddress proxyAddress, @Nullable String proxyUser, @Nullable String proxyPassword) {
    this.proxyAddress = proxyAddress;
    this.proxyUser = proxyUser;
    this.proxyPassword = proxyPassword;
  }

  @Override
  public ReadOnlyHTTPResponse send(ReadOnlyHTTPRequest request) throws IOException {
    if ("https".equalsIgnoreCase(request.getURI().getScheme())) {
      return sendThroughTunnel(request);
    }
    return sendWithHttpClient(request);
  }

  /** Sends a plain HTTP request to the proxy, which forwards it to the target. */
  private ReadOnlyHTTPResponse sendWithHttpClient(ReadOnlyHTTPRequest request) throws IOException {
    final HttpClient.Builder clientBuilder =
        HttpClient.newBuilder().proxy(ProxySelector.of(proxyAddress));
    if (request.getConnectTimeout() > 0) {
      clientBuilder.connectTimeout(Duration.ofMillis(request.getConnectTimeout()));
    }
    if (proxyUser != null) {
      final PasswordAuthentication credentials =
          new PasswordAuthentication(
              proxyUser, proxyPassword == null ? new char[0] : proxyPassword.toCharArray());
      clientBuilder.authenticator(
          new Authenticator() {
            @Override
            protected PasswordAuthentication getPasswordAuthentication() {
              return getRequestorType() == RequestorType.PROXY ? credentials : null;
            }
          });
    }

    final HttpRequest.Builder requestBuilder = HttpRequest.newBuilder(request.getURI());
    if (request.getReadTimeout() > 0) {
      requestBuilder.timeout(Duration.ofMillis(request.getReadTimeout()));
    }
    for (Map.Entry<String, List<String>> header : request.getHeaderMap().entrySet()) {
      if (RESTRICTED_HEADERS.contains(header.getKey().toLowerCase(Locale.ROOT))) {
        continue;
      }
      for (String value : header.getValue()) {
        requestBuilder.header(header.getKey(), value);
      }
    }
    final String body = request.getBody();
    requestBuilder.method(
        request.getMethod().name(),
        body == null
            ? HttpRequest.BodyPublishers.noBody()
            : HttpRequest.BodyPublishers.ofString(body));

    final HttpResponse<String> response;
    try {
      response =
          clientBuilder.build().send(requestBuilder.build(), HttpResponse.BodyHandlers.ofString());
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IOException("Interrupted while sending the OAuth token request", e);
    }

    final Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    headers.putAll(response.headers().map());
    return newResponse(response.statusCode(), headers, response.body());
  }

  /** Sends an HTTPS request through a CONNECT tunnel opened with the proxy credentials. */
  private ReadOnlyHTTPResponse sendThroughTunnel(ReadOnlyHTTPRequest request) throws IOException {
    final URI uri = request.getURI();
    final String host = uri.getHost();
    final int port = uri.getPort() != -1 ? uri.getPort() : 443;
    final String authority = host + ":" + port;

    try (Socket socket = new Socket()) {
      socket.connect(
          proxyAddress, request.getConnectTimeout() > 0 ? request.getConnectTimeout() : 0);
      socket.setSoTimeout(Math.max(request.getReadTimeout(), 0));

      openTunnel(socket, authority);

      final SSLSocket sslSocket =
          (SSLSocket)
              ((SSLSocketFactory) SSLSocketFactory.getDefault())
                  .createSocket(socket, host, port, true);
      final SSLParameters sslParameters = sslSocket.getSSLParameters();
      sslParameters.setEndpointIdentificationAlgorithm("HTTPS");
      sslSocket.setSSLParameters(sslParameters);
      sslSocket.startHandshake();

      writeRequest(sslSocket.getOutputStream(), request, authority);
      return readResponse(sslSocket.getInputStream());
    }
  }

  private void openTunnel(Socket socket, String authority) throws IOException {
    final StringBuilder connect = new StringBuilder();
    connect.append("CONNECT ").append(authority).append(" HTTP/1.1\r\n");
    connect.append("Host: ").append(authority).append("\r\n");
    if (proxyUser != null) {
      final String credentials = proxyUser + ":" + (proxyPassword == null ? "" : proxyPassword);
      connect
          .append("Proxy-Authorization: Basic ")
          .append(Base64.getEncoder().encodeToString(credentials.getBytes(StandardCharsets.UTF_8)))
          .append("\r\n");
    }
    connect.append("\r\n");
    final OutputStream out = socket.getOutputStream();
    out.write(connect.toString().getBytes(StandardCharsets.ISO_8859_1));
    out.flush();

    // The input stream is not buffered, so no TLS bytes are consumed past the response headers.
    final InputStream in = socket.getInputStream();
    final String statusLine = readLine(in);
    if (statusLine == null) {
      throw new EOFException("The proxy closed the connection before answering CONNECT");
    }
    final String[] parts = statusLine.split(" ", 3);
    final int status;
    try {
      status = parts.length >= 2 ? Integer.parseInt(parts[1]) : -1;
    } catch (NumberFormatException e) {
      throw new IOException("Invalid proxy response to CONNECT: " + statusLine, e);
    }
    String line;
    while ((line = readLine(in)) != null && !line.isEmpty()) {
      // Skip the proxy response headers.
    }
    if (status < 200 || status > 299) {
      throw new IOException("The proxy refused the CONNECT to " + authority + ": " + statusLine);
    }
  }

  private static void writeRequest(OutputStream out, ReadOnlyHTTPRequest request, String authority)
      throws IOException {
    final URI uri = request.getURI();
    String path = uri.getRawPath();
    if (path == null || path.isEmpty()) {
      path = "/";
    }
    if (uri.getRawQuery() != null) {
      path += "?" + uri.getRawQuery();
    }
    final String body = request.getBody();
    final byte[] bodyBytes = body == null ? null : body.getBytes(StandardCharsets.UTF_8);

    final StringBuilder head = new StringBuilder();
    head.append(request.getMethod().name()).append(' ').append(path).append(" HTTP/1.1\r\n");
    head.append("Host: ").append(authority).append("\r\n");
    head.append("Connection: close\r\n");
    for (Map.Entry<String, List<String>> header : request.getHeaderMap().entrySet()) {
      if (RESTRICTED_HEADERS.contains(header.getKey().toLowerCase(Locale.ROOT))) {
        continue;
      }
      for (String value : header.getValue()) {
        head.append(header.getKey()).append(": ").append(value).append("\r\n");
      }
    }
    if (bodyBytes != null) {
      head.append("Content-Length: ").append(bodyBytes.length).append("\r\n");
    }
    head.append("\r\n");
    out.write(head.toString().getBytes(StandardCharsets.ISO_8859_1));
    if (bodyBytes != null) {
      out.write(bodyBytes);
    }
    out.flush();
  }

  private static ReadOnlyHTTPResponse readResponse(InputStream rawIn) throws IOException {
    final InputStream in = new java.io.BufferedInputStream(rawIn);
    final String statusLine = readLine(in);
    if (statusLine == null) {
      throw new EOFException("The server closed the connection without answering");
    }
    final String[] parts = statusLine.split(" ", 3);
    final int status;
    try {
      status = parts.length >= 2 ? Integer.parseInt(parts[1]) : -1;
    } catch (NumberFormatException e) {
      throw new IOException("Invalid HTTP response: " + statusLine, e);
    }

    final Map<String, List<String>> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
    String line;
    while ((line = readLine(in)) != null && !line.isEmpty()) {
      final int colon = line.indexOf(':');
      if (colon > 0) {
        headers
            .computeIfAbsent(line.substring(0, colon).trim(), k -> new ArrayList<>())
            .add(line.substring(colon + 1).trim());
      }
    }

    final byte[] bodyBytes;
    final List<String> transferEncoding = headers.get("Transfer-Encoding");
    final List<String> contentLength = headers.get("Content-Length");
    if (transferEncoding != null
        && transferEncoding.stream()
            .anyMatch(v -> v.toLowerCase(Locale.ROOT).contains("chunked"))) {
      bodyBytes = readChunked(in);
    } else if (contentLength != null && !contentLength.isEmpty()) {
      bodyBytes = in.readNBytes(Integer.parseInt(contentLength.get(0)));
    } else {
      bodyBytes = in.readAllBytes();
    }
    return newResponse(status, headers, new String(bodyBytes, StandardCharsets.UTF_8));
  }

  private static byte[] readChunked(InputStream in) throws IOException {
    final ByteArrayOutputStream body = new ByteArrayOutputStream();
    while (true) {
      final String sizeLine = readLine(in);
      if (sizeLine == null) {
        throw new EOFException("Unexpected end of the chunked response");
      }
      final int semicolon = sizeLine.indexOf(';');
      final int size =
          Integer.parseInt(
              (semicolon >= 0 ? sizeLine.substring(0, semicolon) : sizeLine).trim(), 16);
      if (size == 0) {
        // Skip the trailers.
        String line;
        while ((line = readLine(in)) != null && !line.isEmpty()) {
          // Ignore.
        }
        return body.toByteArray();
      }
      body.write(in.readNBytes(size));
      readLine(in);
    }
  }

  /** Reads a CRLF (or LF) terminated line byte by byte, or returns null at the end of stream. */
  private static @Nullable String readLine(InputStream in) throws IOException {
    final ByteArrayOutputStream buffer = new ByteArrayOutputStream();
    int b;
    while ((b = in.read()) != -1) {
      if (b == '\n') {
        break;
      }
      if (b != '\r') {
        buffer.write(b);
      }
    }
    if (b == -1 && buffer.size() == 0) {
      return null;
    }
    return buffer.toString(StandardCharsets.ISO_8859_1);
  }

  private static ReadOnlyHTTPResponse newResponse(
      int statusCode, Map<String, List<String>> headers, String body) {
    return new ReadOnlyHTTPResponse() {
      @Override
      public int getStatusCode() {
        return statusCode;
      }

      @Override
      public @Nullable String getStatusMessage() {
        return null;
      }

      @Override
      public Map<String, List<String>> getHeaderMap() {
        return headers;
      }

      @Override
      public String getBody() {
        return body;
      }
    };
  }
}
