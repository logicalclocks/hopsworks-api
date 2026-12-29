/*
 *  Copyright (c) 2026. Hopsworks AB
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *
 *  See the License for the specific language governing permissions and limitations under the License.
 *
 */

package com.logicalclocks.hsfs;

import com.logicalclocks.hsfs.StorageConnector.SnowflakeConnector;
import com.logicalclocks.hsfs.metadata.StorageConnectorApi;
import com.logicalclocks.hsfs.util.Constants;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;

class TestSnowflakeConnector {

  @Test
  void testClientCredentialsReadWithATokenFetchedForTheRead() throws Exception {
    SnowflakeConnector connector = new SnowflakeConnector();
    connector.setName("sf");
    connector.setFeaturestoreId(67);
    connector.setUrl("https://acme.snowflakecomputing.com");
    connector.setClientId("client");
    connector.setTokenUrl("https://login.example.com/token");
    StorageConnectorApi api = Mockito.mock(StorageConnectorApi.class);
    Mockito.when(api.getSnowflakeBearer(67, "sf")).thenReturn("minted-1", "minted-2");
    connector.storageConnectorApi = api;

    Map<String, String> first = connector.sparkOptions(null);
    Map<String, String> second = connector.sparkOptions(null);

    assertEquals("oauth", first.get(Constants.SNOWFLAKE_AUTH));
    assertEquals("minted-1", first.get(Constants.SNOWFLAKE_TOKEN));
    assertEquals("minted-2", second.get(Constants.SNOWFLAKE_TOKEN));
  }

  @Test
  void testStoredOptionsDoNotReplaceTheMintedToken() throws Exception {
    SnowflakeConnector connector = new SnowflakeConnector();
    connector.setName("sf");
    connector.setFeaturestoreId(67);
    connector.setClientId("client");
    connector.setSfOptions(java.util.List.of(new com.logicalclocks.hsfs.metadata.Option(Constants.SNOWFLAKE_TOKEN,
        "stale"), new com.logicalclocks.hsfs.metadata.Option("keep", "me")));
    StorageConnectorApi api = Mockito.mock(StorageConnectorApi.class);
    Mockito.when(api.getSnowflakeBearer(67, "sf")).thenReturn("minted");
    connector.storageConnectorApi = api;

    Map<String, String> options = connector.sparkOptions(null);

    assertEquals("minted", options.get(Constants.SNOWFLAKE_TOKEN));
    assertEquals("me", options.get("keep"));
  }

  @Test
  void testStoredAuthenticationOptionsStayWithoutACredentialOfTheConnector() throws Exception {
    SnowflakeConnector connector = new SnowflakeConnector();
    connector.setName("sf");
    connector.setFeaturestoreId(67);
    connector.setSfOptions(java.util.List.of(
        new com.logicalclocks.hsfs.metadata.Option(Constants.SNOWFLAKE_AUTH, "externalbrowser"),
        new com.logicalclocks.hsfs.metadata.Option(Constants.SNOWFLAKE_TOKEN, "stored")));
    connector.storageConnectorApi = Mockito.mock(StorageConnectorApi.class);

    Map<String, String> options = connector.sparkOptions(null);

    assertEquals("externalbrowser", options.get(Constants.SNOWFLAKE_AUTH));
    assertEquals("stored", options.get(Constants.SNOWFLAKE_TOKEN));
  }

  @Test
  void testTheConnectorTokenIsSentWithTheOauthAuthenticator() throws Exception {
    SnowflakeConnector connector = new SnowflakeConnector();
    connector.setToken("legacy");
    connector.setSfOptions(java.util.List.of(
        new com.logicalclocks.hsfs.metadata.Option(Constants.SNOWFLAKE_TOKEN, "stale")));

    Map<String, String> options = connector.sparkOptions(null);

    assertEquals("oauth", options.get(Constants.SNOWFLAKE_AUTH));
    assertEquals("legacy", options.get(Constants.SNOWFLAKE_TOKEN));
  }
}
