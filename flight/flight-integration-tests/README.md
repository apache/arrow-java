<!---
  Licensed to the Apache Software Foundation (ASF) under one
  or more contributor license agreements.  See the NOTICE file
  distributed with this work for additional information
  regarding copyright ownership.  The ASF licenses this file
  to you under the Apache License, Version 2.0 (the
  "License"); you may not use this file except in compliance
  with the License.  You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

  Unless required by applicable law or agreed to in writing,
  software distributed under the License is distributed on an
  "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
  KIND, either express or implied.  See the License for the
  specific language governing permissions and limitations
  under the License.
-->

# Run a Flight JSON round trip

`IntegrationTestClient` expects an Arrow integration JSON file.
Use [integration_json_simple.json](../../tools/src/test/resources/integration_json_simple.json)
as a starting point. Its `schema` describes the fields and its `batches` array
stores the data by column. For example, the second value of `foo` in the
first batch is null because the second entry in `VALIDITY` is zero.

Run the following commands from the repository root with JDK 21.
Build the client and server and start the server in one terminal:

```bash
mvn package -pl flight/flight-integration-tests -am -DskipTests
java --add-opens=java.base/java.nio=ALL-UNNAMED \
  -cp flight/flight-integration-tests/target/flight-integration-tests-*-jar-with-dependencies.jar \
  org.apache.arrow.flight.integration.tests.IntegrationTestServer
```

Once the server is listening on port 31337, run the client in another terminal:

```bash
java --add-opens=java.base/java.nio=ALL-UNNAMED \
  -cp flight/flight-integration-tests/target/flight-integration-tests-*-jar-with-dependencies.jar \
  org.apache.arrow.flight.integration.tests.IntegrationTestClient \
  -j tools/src/test/resources/integration_json_simple.json
```

The client uploads the batches, downloads them and compares the returned
schema and data with the input file. It exits with status 0 on success.
Stop the server with Ctrl+C when finished.
