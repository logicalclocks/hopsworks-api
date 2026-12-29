/*
 *  Copyright (c) 2023. Hopsworks AB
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

import com.fasterxml.jackson.annotation.JsonInclude;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.logicalclocks.hsfs.StorageConnector.SqlConnector;

import org.apache.log4j.Appender;
import org.apache.log4j.spi.LoggingEvent;
import org.junit.Assert;
import org.junit.jupiter.api.Test;
import org.apache.log4j.Logger;
import org.mockito.ArgumentCaptor;
import org.mockito.Mockito;
import org.apache.log4j.Level;

import java.util.Arrays;


class TestStreamFeatureGroup {
  @Test
  void testParsingJson() throws JsonProcessingException {
    // Arrange
    // Capture on the logger under test, not the root logger. An appender on root sees every
    // library's output, so any unrelated line logged while this JSON is parsed - which is what
    // a fresh JVM does on a CI runner - is counted as a deprecation warning and fails the
    // assertion. Removing the appender afterwards also leaves the root logger's own
    // configuration alone, which removeAllAppenders() did not.
    Logger logger = Logger.getLogger(FeatureGroupBase.class);
    Appender appender = Mockito.mock(Appender.class);
    logger.addAppender(appender);

    ArgumentCaptor<LoggingEvent> argument = ArgumentCaptor.forClass(LoggingEvent.class);

    ObjectMapper objectMapper = new ObjectMapper();
    String json = "{\"name\":\"test_fg\",\"version\":1,\"deprecated\":false}";

    // Act
    StreamFeatureGroup fg = objectMapper.readValue(json, StreamFeatureGroup.class);

    // Assert
    Assert.assertEquals(false, fg.getDeprecated());
    Mockito.verify(appender, Mockito.times(0)).doAppend(argument.capture());
    logger.removeAppender(appender);
  }

  @Test
  void testParsingJsonWhenDeprecated() throws JsonProcessingException {
    // Arrange
    Logger logger = Logger.getLogger(FeatureGroupBase.class);
    Appender appender = Mockito.mock(Appender.class);
    logger.addAppender(appender);

    ArgumentCaptor<LoggingEvent> argument = ArgumentCaptor.forClass(LoggingEvent.class);

    ObjectMapper objectMapper = new ObjectMapper();
    String json = "{\"name\":\"test_fg\",\"version\":1,\"deprecated\":true}";

    // Act
    StreamFeatureGroup fg = objectMapper.readValue(json, StreamFeatureGroup.class);

    // Assert
    Assert.assertEquals(true, fg.getDeprecated());
    Mockito.verify(appender, Mockito.times(1)).doAppend(argument.capture());
    Assert.assertEquals(Level.WARN, argument.getValue().getLevel());
    Assert.assertEquals("Feature Group `test_fg`, version `1` is deprecated", argument.getValue().getMessage());
    Assert.assertEquals("com.logicalclocks.hsfs.FeatureGroupBase", argument.getValue().getLoggerName());
    logger.removeAppender(appender);
  }

  @Test
  void testParsingJsonPartitionKey() throws JsonProcessingException {
    // Arrange
    ObjectMapper objectMapper = new ObjectMapper();
    String json = "{\"name\":\"test_fg\",\"version\":1,\"partitionKey\":[\"region\",\"year\"]}";

    // Act
    StreamFeatureGroup fg = objectMapper.readValue(json, StreamFeatureGroup.class);

    // Assert
    Assert.assertEquals(Arrays.asList("region", "year"), fg.getPartitionKeys());
  }

  @Test
  void testSerializingPartitionKey() throws JsonProcessingException {
    // Arrange
    ObjectMapper objectMapper = new ObjectMapper();
    objectMapper.setSerializationInclusion(JsonInclude.Include.NON_NULL);
    StreamFeatureGroup fg = new StreamFeatureGroup();
    fg.setName("test_fg");
    fg.setPartitionKeys(Arrays.asList("region", "year"));

    // Act
    JsonNode json = objectMapper.readTree(objectMapper.writeValueAsString(fg));

    // Assert
    Assert.assertEquals("[\"region\",\"year\"]", json.get("partitionKey").toString());
    Assert.assertFalse(json.has("partitionKeys"));
  }

  @Test
  void testDataSourceUpdateStorageConnector() throws JsonProcessingException {
    // Arrange
    SqlConnector sc = new SqlConnector();
    sc.setStorageConnectorType(StorageConnectorType.SQL);

    DataSource ds = Mockito.spy(DataSource.class);
    ds.setStorageConnector(sc);

    StreamFeatureGroup fg = new StreamFeatureGroup();

    // Act
    fg.setDataSource(ds);

    // Assert
    Mockito.verify(ds, Mockito.times(1)).updateStorageConnector(sc);
  }
}
