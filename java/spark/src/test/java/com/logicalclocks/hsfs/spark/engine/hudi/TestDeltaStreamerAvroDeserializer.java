/*
 *  Copyright (c) 2026-2026. Hopsworks AB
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

package com.logicalclocks.hsfs.spark.engine.hudi;

import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;
import org.apache.avro.generic.GenericDatumWriter;
import org.apache.avro.generic.GenericRecord;
import org.apache.avro.io.BinaryEncoder;
import org.apache.avro.io.DatumWriter;
import org.apache.avro.io.Encoder;
import org.apache.avro.io.EncoderFactory;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Map;

public class TestDeltaStreamerAvroDeserializer {

  private static final String TOPIC = "test_topic";
  private static final String SUBJECT = "7";
  private static final String FEATURE_GROUP = "10";
  private static final String SCHEMA_STRING =
      "{\"type\":\"record\",\"name\":\"test_fg\",\"namespace\":\"test_featurestore.db\",\"fields\":"
      + "[{\"name\":\"id\",\"type\":[\"null\",\"long\"]}]}";

  private DeltaStreamerAvroDeserializer deserializer() {
    Map<String, String> configs = new HashMap<>();
    configs.put(HudiEngine.SUBJECT_ID, SUBJECT);
    configs.put(HudiEngine.FEATURE_GROUP_ID, FEATURE_GROUP);
    configs.put(HudiEngine.FEATURE_GROUP_SCHEMA, SCHEMA_STRING);
    configs.put(HudiEngine.FEATURE_GROUP_ENCODED_SCHEMA, SCHEMA_STRING);
    configs.put(HudiEngine.FEATURE_GROUP_COMPLEX_FEATURES, "[]");

    DeltaStreamerAvroDeserializer deserializer = new DeltaStreamerAvroDeserializer();
    deserializer.configure(configs, false);
    return deserializer;
  }

  private byte[] encodedRow(long id) throws IOException {
    Schema schema = new Schema.Parser().parse(SCHEMA_STRING);
    GenericRecord record = new GenericData.Record(schema);
    record.put("id", id);

    DatumWriter<GenericRecord> writer = new GenericDatumWriter<>(schema);
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    BinaryEncoder encoder = EncoderFactory.get().binaryEncoder(out, null);
    writer.write(record, encoder);
    encoder.flush();
    return out.toByteArray();
  }

  private Headers headers(String subjectId, String featureGroupId, String operation) {
    return headers(subjectId, featureGroupId, operation, null);
  }

  private Headers headers(String subjectId, String featureGroupId, String operation, String storage) {
    RecordHeaders headers = new RecordHeaders();
    headers.add("subjectId", subjectId.getBytes(StandardCharsets.UTF_8));
    headers.add("featureGroupId", featureGroupId.getBytes(StandardCharsets.UTF_8));
    if (operation != null) {
      headers.add("operation", operation.getBytes(StandardCharsets.UTF_8));
    }
    if (storage != null) {
      headers.add("storage", storage.getBytes(StandardCharsets.UTF_8));
    }
    return headers;
  }

  @Test
  void testDeleteTombstoneIsDropped() throws IOException {
    Headers headers = headers(SUBJECT, FEATURE_GROUP, "delete");

    Assertions.assertNull(deserializer().deserialize(TOPIC, headers, encodedRow(2L)));
  }

  @Test
  void testOperationHeaderMatchesDeleteExactly() throws IOException {
    for (String operation : new String[] {"Delete", "DELETE", " delete", "deleted", "upsert"}) {
      Headers headers = headers(SUBJECT, FEATURE_GROUP, operation);

      GenericRecord record = deserializer().deserialize(TOPIC, headers, encodedRow(2L));

      Assertions.assertNotNull(record, "operation header " + operation + " must not delete");
      Assertions.assertEquals(2L, record.get("id"));
    }
  }

  @Test
  void testMissingOperationHeaderIsAnUpsert() throws IOException {
    Headers headers = headers(SUBJECT, FEATURE_GROUP, null);

    GenericRecord record = deserializer().deserialize(TOPIC, headers, encodedRow(2L));

    Assertions.assertNotNull(record);
    Assertions.assertEquals(2L, record.get("id"));
  }

  @Test
  void testOnlineOnlyRecordIsDropped() throws IOException {
    Headers headers = headers(SUBJECT, FEATURE_GROUP, null, "online");

    Assertions.assertNull(deserializer().deserialize(TOPIC, headers, encodedRow(2L)));
  }

  @Test
  void testStorageHeaderOtherThanOnlineIsMaterialized() throws IOException {
    // "offline" is for this job alone, and "1"/"0" are what clients that predate the storage
    // header sent for "ingest online"/"skip online" — neither ever excluded the offline table.
    for (String storage : new String[] {"offline", "1", "0", "Online", "ONLINE", " online"}) {
      Headers headers = headers(SUBJECT, FEATURE_GROUP, null, storage);

      GenericRecord record = deserializer().deserialize(TOPIC, headers, encodedRow(2L));

      Assertions.assertNotNull(record, "storage header " + storage + " must be materialized");
      Assertions.assertEquals(2L, record.get("id"));
    }
  }

  @Test
  void testHeaderWithoutValueReadsAsAbsent() throws IOException {
    Headers noSubject = headers(SUBJECT, FEATURE_GROUP, null);
    noSubject.add("subjectId", null);

    Assertions.assertNull(deserializer().deserialize(TOPIC, noSubject, encodedRow(2L)));

    for (String key : new String[] {"storage", "operation"}) {
      Headers headers = headers(SUBJECT, FEATURE_GROUP, null);
      headers.add(key, null);

      GenericRecord record = deserializer().deserialize(TOPIC, headers, encodedRow(2L));

      Assertions.assertNotNull(record, key + " header without a value must be materialized");
      Assertions.assertEquals(2L, record.get("id"));
    }
  }

  @Test
  void testOtherFeatureGroupIsDropped() throws IOException {
    Headers otherSubject = headers("8", FEATURE_GROUP, null);
    Headers otherFeatureGroup = headers(SUBJECT, "11", null);

    Assertions.assertNull(deserializer().deserialize(TOPIC, otherSubject, encodedRow(2L)));
    Assertions.assertNull(deserializer().deserialize(TOPIC, otherFeatureGroup, encodedRow(2L)));
  }

  private static final String COMPLEX_SCHEMA_STRING =
      "{\"type\":\"record\",\"name\":\"test_fg\",\"namespace\":\"test_featurestore.db\",\"fields\":["
      + "{\"name\":\"id\",\"type\":[\"null\",\"long\"]},"
      + "{\"name\":\"name\",\"type\":[\"null\",\"string\"]},"
      + "{\"name\":\"tags\",\"type\":[\"null\",{\"type\":\"array\",\"items\":[\"null\",\"string\"]}]}]}";

  private static final String COMPLEX_ENCODED_SCHEMA_STRING =
      "{\"type\":\"record\",\"name\":\"test_fg\",\"namespace\":\"test_featurestore.db\",\"fields\":["
      + "{\"name\":\"id\",\"type\":[\"null\",\"long\"]},"
      + "{\"name\":\"name\",\"type\":[\"null\",\"string\"]},"
      + "{\"name\":\"tags\",\"type\":[\"null\",\"bytes\"]}]}";

  private DeltaStreamerAvroDeserializer complexDeserializer() {
    Map<String, String> configs = new HashMap<>();
    configs.put(HudiEngine.SUBJECT_ID, SUBJECT);
    configs.put(HudiEngine.FEATURE_GROUP_ID, FEATURE_GROUP);
    configs.put(HudiEngine.FEATURE_GROUP_SCHEMA, COMPLEX_SCHEMA_STRING);
    configs.put(HudiEngine.FEATURE_GROUP_ENCODED_SCHEMA, COMPLEX_ENCODED_SCHEMA_STRING);
    configs.put(HudiEngine.FEATURE_GROUP_COMPLEX_FEATURES, "[\"tags\"]");

    DeltaStreamerAvroDeserializer deserializer = new DeltaStreamerAvroDeserializer();
    deserializer.configure(configs, false);
    return deserializer;
  }

  private interface RawValue {
    void write(Encoder encoder) throws IOException;
  }

  // A value written field by field, so that it can be cut short or carry bytes no writer produces.
  private static byte[] raw(RawValue value) throws IOException {
    ByteArrayOutputStream out = new ByteArrayOutputStream();
    Encoder encoder = EncoderFactory.get().directBinaryEncoder(out, null);
    value.write(encoder);
    encoder.flush();
    return out.toByteArray();
  }

  // A value of COMPLEX_ENCODED_SCHEMA_STRING with id 2, name "a" and the given encoded tags.
  private static byte[] withTags(byte[] tags) throws IOException {
    return raw(encoder -> {
      encoder.writeIndex(1);
      encoder.writeLong(2L);
      encoder.writeIndex(1);
      encoder.writeString("a");
      encoder.writeIndex(1);
      encoder.writeBytes(tags);
    });
  }

  @Test
  void testComplexFeatureDecodesAndBothNullEncodingsAreNull() throws IOException {
    // arrange - tags ["x"]; null as the absent bytes of the outer union and as the inner union's null branch
    byte[] tags = raw(encoder -> {
      encoder.writeIndex(1);
      encoder.writeArrayStart();
      encoder.setItemCount(1);
      encoder.startItem();
      encoder.writeIndex(1);
      encoder.writeString("x");
      encoder.writeArrayEnd();
    });
    byte[] absentTags = raw(encoder -> {
      encoder.writeIndex(1);
      encoder.writeLong(2L);
      encoder.writeIndex(0);
      encoder.writeIndex(0);
    });

    // act
    GenericRecord record = complexDeserializer().deserialize(TOPIC, withTags(tags));
    GenericRecord withEncodedNull = complexDeserializer().deserialize(TOPIC, withTags(new byte[] {0}));
    GenericRecord withAbsentTags = complexDeserializer().deserialize(TOPIC, absentTags);

    // assert
    Assertions.assertEquals(2L, record.get("id"));
    Assertions.assertEquals("[x]", record.get("tags").toString());
    Assertions.assertNotNull(withEncodedNull);
    Assertions.assertNull(withEncodedNull.get("tags"));
    Assertions.assertNotNull(withAbsentTags);
    Assertions.assertNull(withAbsentTags.get("tags"));
  }

  @Test
  void testRecordThatCannotBeDeserializedIsDropped() throws IOException {
    // arrange - values the schema cannot decode
    byte[] badUnionIndex = {10};
    byte[] cutShort = raw(encoder -> {
      encoder.writeIndex(1);
      encoder.writeLong(2L);
      encoder.writeIndex(1);
      encoder.writeLong(10L);
    });
    byte[] badTags = withTags(new byte[] {10});

    // act + assert
    Assertions.assertNull(complexDeserializer().deserialize(TOPIC, (byte[]) null));
    Assertions.assertNull(complexDeserializer().deserialize(TOPIC, badUnionIndex));
    Assertions.assertNull(complexDeserializer().deserialize(TOPIC, cutShort));
    Assertions.assertNull(complexDeserializer().deserialize(TOPIC, badTags));
    Assertions.assertNull(complexDeserializer().deserialize(TOPIC, headers(SUBJECT, FEATURE_GROUP, null), badTags));
  }
}
