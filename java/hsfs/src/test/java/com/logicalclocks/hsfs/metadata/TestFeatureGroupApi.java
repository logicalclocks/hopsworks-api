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

package com.logicalclocks.hsfs.metadata;

import com.logicalclocks.hsfs.Feature;
import com.logicalclocks.hsfs.StreamFeatureGroup;

import org.junit.Assert;
import org.junit.jupiter.api.Test;
import org.mockito.Mockito;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.mockito.ArgumentMatchers.any;

class TestFeatureGroupApi {

  private StreamFeatureGroup requested() throws Exception {
    StreamFeatureGroup featureGroup = new StreamFeatureGroup();
    featureGroup.setName("test_fg");
    featureGroup.setVersion(1);
    featureGroup.setFeatures(new ArrayList<>(Arrays.asList(
        new Feature("id", "bigint", true, false),
        new Feature("year", "int", false, false),
        new Feature("region", "string", false, false))));
    featureGroup.setPartitionKeys(Arrays.asList("region", "year"));
    return featureGroup;
  }

  private StreamFeatureGroup saveWithResponse(List<String> responsePartitionKey) throws Exception {
    StreamFeatureGroup response = new StreamFeatureGroup();
    response.setId(1);
    response.setVersion(1);
    response.setPartitionKeys(responsePartitionKey);
    FeatureGroupApi featureGroupApi = Mockito.spy(new FeatureGroupApi());
    Mockito.doReturn(response).when(featureGroupApi).save(any(), any());

    StreamFeatureGroup featureGroup = requested();
    featureGroupApi.saveFeatureGroupMetaData(featureGroup, featureGroup.getPartitionKeys(), "id", null, null,
        StreamFeatureGroup.class);
    return featureGroup;
  }

  @Test
  void testSaveKeepsBackendPartitionKey() throws Exception {
    Assert.assertEquals(Arrays.asList("region", "year"),
        saveWithResponse(Arrays.asList("region", "year")).getPartitionKeys());
  }

  @Test
  void testSaveDropsRequestedPartitionKeyWhenBackendStoresNone() throws Exception {
    Assert.assertNull(saveWithResponse(null).getPartitionKeys());
  }
}
