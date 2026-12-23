/*
 *  Copyright (c) 2024. Hopsworks AB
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

package com.logicalclocks.hsfs.engine;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;

import org.junit.Assert;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.logicalclocks.hsfs.Feature;
import com.logicalclocks.hsfs.FeatureGroupBase;
import com.logicalclocks.hsfs.FeatureStoreException;
import com.logicalclocks.hsfs.Storage;
import com.logicalclocks.hsfs.StreamFeatureGroup;
import scala.collection.JavaConverters;

public class TestFeatureGroupUtils {

  private FeatureGroupUtils featureGroupUtils = new FeatureGroupUtils();

  // Declared order puts year before region.
  private StreamFeatureGroup partitionedFeatureGroup() throws FeatureStoreException {
    StreamFeatureGroup featureGroup = new StreamFeatureGroup();
    featureGroup.setFeatures(Arrays.asList(
        new Feature("id", "bigint", true, false),
        new Feature("year", "int", false, true),
        new Feature("region", "string", false, true)));
    return featureGroup;
  }

  @Test
  void testGetPartitionColumnsUsesPartitionKeys() throws FeatureStoreException {
    // Arrange
    StreamFeatureGroup featureGroup = partitionedFeatureGroup();
    featureGroup.setPartitionKeys(Arrays.asList("region", "year"));

    // Act
    List<String> partitionColumns =
        JavaConverters.seqAsJavaList(featureGroupUtils.getPartitionColumns(featureGroup));

    // Assert
    Assert.assertEquals(Arrays.asList("region", "year"), partitionColumns);
  }

  @Test
  void testGetPartitionColumnsWithEmptyPartitionKeysUsesFeatureOrder() throws FeatureStoreException {
    // Arrange
    StreamFeatureGroup featureGroup = partitionedFeatureGroup();
    featureGroup.setPartitionKeys(Arrays.asList());

    // Act
    List<String> partitionColumns =
        JavaConverters.seqAsJavaList(featureGroupUtils.getPartitionColumns(featureGroup));

    // Assert
    Assert.assertEquals(Arrays.asList("year", "region"), partitionColumns);
  }

  @Test
  void testGetPartitionColumnsWithoutPartitionKeysUsesFeatureOrder() throws FeatureStoreException {
    // Act
    List<String> partitionColumns =
        JavaConverters.seqAsJavaList(featureGroupUtils.getPartitionColumns(partitionedFeatureGroup()));

    // Assert
    Assert.assertEquals(Arrays.asList("year", "region"), partitionColumns);
  }

  @Test
  void testGetDatasetTypeHIVEDB() throws JsonProcessingException {
    // Arrange
    String path = "/apps/hive/warehouse/temp_featurestore.db/storage_connector_resources/kafka__tstore.jks";

    // Act
    String databaseType = featureGroupUtils.getDatasetType(path);

    // Assert
    Assert.assertEquals("HIVEDB", databaseType);
  }

  @Test
  void testGetDatasetTypeHIVEDBWithDfs() throws JsonProcessingException {
    // Arrange
    String path = "hdfs:///apps/hive/warehouse/temp_featurestore.db/storage_connector_resources/kafka__tstore.jks";

    // Act
    String databaseType = featureGroupUtils.getDatasetType(path);

    // Assert
    Assert.assertEquals("HIVEDB", databaseType);
  }

  @Test
  void testGetDatasetTypeDATASET() throws JsonProcessingException {
    // Arrange
    String path = "/Projects/temp/Resources/kafka__tstore.jks";

    // Act
    String databaseType = featureGroupUtils.getDatasetType(path);

    // Assert
    Assert.assertEquals("DATASET", databaseType);
  }

  @Test
  void testGetDatasetTypeDATASETWithDfs() throws JsonProcessingException {
    // Arrange
    String path = "hdfs:///Projects/temp/Resources/kafka__tstore.jks";

    // Act
    String databaseType = featureGroupUtils.getDatasetType(path);

    // Assert
    Assert.assertEquals("DATASET", databaseType);
  }

  @Test
  void testGetHeadersStorageOffline() throws Exception {
    // Arrange
    FeatureGroupBase featureGroup = Mockito.mock(FeatureGroupBase.class, Mockito.RETURNS_DEEP_STUBS);
    Mockito.when(featureGroup.getOnlineEnabled()).thenReturn(true);

    // Act
    Map<String, byte[]> headers = FeatureGroupUtils.getHeaders(featureGroup, 10L, null, null, Storage.OFFLINE);

    // Assert: "0" is what OnlineFS before 2.4 skips too, and an offline-only write creates no online ingestion.
    Assert.assertEquals("0", new String(headers.get("storage"), StandardCharsets.UTF_8));
    Assert.assertFalse(headers.containsKey("onlineIngestionId"));
  }

  @Test
  void testGetHeadersStorageOnline() throws Exception {
    // Arrange
    FeatureGroupBase featureGroup = Mockito.mock(FeatureGroupBase.class, Mockito.RETURNS_DEEP_STUBS);
    Mockito.when(featureGroup.getOnlineEnabled()).thenReturn(false);

    // Act
    Map<String, byte[]> headers = FeatureGroupUtils.getHeaders(featureGroup, 10L, null, null, Storage.ONLINE);

    // Assert
    Assert.assertEquals("online", new String(headers.get("storage"), StandardCharsets.UTF_8));
  }
}
