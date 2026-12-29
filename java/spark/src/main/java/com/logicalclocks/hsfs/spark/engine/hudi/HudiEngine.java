/*
 *  Copyright (c) 2021-2023. Hopsworks AB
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

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.text.ParseException;
import java.util.Arrays;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.stream.Collectors;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hudi.HoodieDataSourceHelpers;
import org.apache.hudi.client.common.HoodieSparkEngineContext;
import org.apache.hudi.common.config.HoodieMetadataConfig;
import org.apache.hudi.common.engine.HoodieLocalEngineContext;
import org.apache.hudi.common.model.HoodieBaseFile;
import org.apache.hudi.common.model.HoodieCommitMetadata;
import org.apache.hudi.common.model.HoodieFailedWritesCleaningPolicy;
import org.apache.hudi.common.table.HoodieTableConfig;
import org.apache.hudi.common.table.HoodieTableMetaClient;
import org.apache.hudi.common.table.timeline.HoodieInstant;
import org.apache.hudi.common.table.timeline.HoodieTimeline;
import org.apache.hudi.common.table.timeline.versioning.v2.CommitMetadataSerDeV2;
import org.apache.hudi.common.table.view.FileSystemViewManager;
import org.apache.hudi.common.table.view.HoodieTableFileSystemView;
import org.apache.hudi.common.util.Option;
import org.apache.hudi.config.HoodieWriteConfig;
import org.apache.hudi.hadoop.fs.HadoopFSUtils;
import org.apache.hudi.common.table.HoodieTableVersion;
import org.apache.hudi.metadata.HoodieMetadataWriteUtils;
import org.apache.hudi.metadata.HoodieTableMetadata;
import org.apache.hudi.metadata.NativeTableMetadataFactory;
import org.apache.hudi.storage.StorageConfiguration;
import org.apache.hudi.storage.hadoop.HoodieHadoopStorage;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndTimestamp;
import org.apache.kafka.common.PartitionInfo;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.parquet.Strings;
import org.apache.spark.api.java.JavaSparkContext;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.json.JSONArray;

import com.codahale.metrics.Histogram;
import com.codahale.metrics.UniformReservoir;
import com.logicalclocks.hsfs.Feature;
import com.logicalclocks.hsfs.FeatureGroupBase;
import com.logicalclocks.hsfs.FeatureGroupCommit;
import com.logicalclocks.hsfs.FeatureStoreException;
import com.logicalclocks.hsfs.EntityEndpointType;
import com.logicalclocks.hsfs.HudiOperationType;
import com.logicalclocks.hsfs.constructor.FeatureGroupAlias;
import com.logicalclocks.hsfs.engine.FeatureGroupUtils;
import com.logicalclocks.hsfs.metadata.FeatureGroupApi;
import com.logicalclocks.hsfs.spark.FeatureGroup;
import com.logicalclocks.hsfs.spark.FeatureStore;
import com.logicalclocks.hsfs.spark.StreamFeatureGroup;
import com.logicalclocks.hsfs.spark.engine.StatisticsEngine;

import scala.collection.Seq;

public class HudiEngine {
  private static Logger LOGGER = Logger.getLogger(HudiEngine.class.getName());
  public static final String HUDI_SPARK_FORMAT = "org.apache.hudi";

  protected static final String HUDI_TABLE_VERSION = "hoodie.table.version";
  protected static final String HUDI_BASE_PATH = "hoodie.base.path";
  protected static final String HUDI_TABLE_NAME = "hoodie.table.name";
  protected static final String HUDI_TABLE_TYPE = "hoodie.datasource.write.table.type";
  protected static final String HUDI_TABLE_STORAGE_TYPE = "hoodie.datasource.write.storage.type";
  protected static final String HUDI_TABLE_OPERATION = "hoodie.datasource.write.operation";
  protected static final String HUDI_METADATA_ENABLE = "hoodie.metadata.enable";
  
  protected static final String HUDI_TABLE_RECORD_KEY_FIELD = "hoodie.table.recordkey.fields";
  protected static final String HUDI_TABLE_PARTITION_KEY_FIELDS = "hoodie.table.partition.fields";
  protected static final String HUDI_TABLE_KEY_GENERATOR_CLASS = "hoodie.table.keygenerator.class";
  protected static final String HUDI_TABLE_PRECOMBINE_FIELD = "hoodie.table.precombine.field";
  protected static final String HUDI_TABLE_BASE_FILE_FORMAT = "hoodie.table.base.file.format";
  protected static final String HUDI_TABLE_METADATA_PARTITIONS = "hoodie.table.metadata.partitions";

  protected static final String HUDI_KEY_GENERATOR_OPT_KEY = "hoodie.datasource.write.keygenerator.class";
  protected static final String HUDI_COMPLEX_KEY_GENERATOR_OPT_VAL = "org.apache.hudi.keygen.CustomKeyGenerator";
  protected static final String HUDI_WRITE_RECORD_KEY = "hoodie.datasource.write.recordkey.field";
  protected static final String HUDI_PARTITION_FIELD = "hoodie.datasource.write.partitionpath.field";
  protected static final String HUDI_WRITE_PRECOMBINE_FIELD = "hoodie.datasource.write.precombine.field";

  protected static final String HUDI_HIVE_SYNC_ENABLE = "hoodie.datasource.hive_sync.enable";
  protected static final String HUDI_HIVE_SYNC_TABLE = "hoodie.datasource.hive_sync.table";
  protected static final String HUDI_HIVE_SYNC_DB = "hoodie.datasource.hive_sync.database";
  protected static final String HUDI_HIVE_SYNC_MODE =
      "hoodie.datasource.hive_sync.mode";
  protected static final String HUDI_HIVE_SYNC_MODE_VAL = "hms";
  protected static final String HUDI_HIVE_SYNC_PARTITION_FIELDS =
      "hoodie.datasource.hive_sync.partition_fields";
  protected static final String HIVE_PARTITION_EXTRACTOR_CLASS_OPT_KEY =
      "hoodie.datasource.hive_sync.partition_extractor_class";
  private static final String HUDI_HIVE_SYNC_SUPPORT_TIMESTAMP =
      "hoodie.datasource.hive_sync.support_timestamp";
  protected static final String DEFAULT_HIVE_PARTITION_EXTRACTOR_CLASS_OPT_VAL =
      "org.apache.hudi.hive.MultiPartKeysValueExtractor";
  protected static final String HIVE_NON_PARTITION_EXTRACTOR_CLASS_OPT_VAL =
      "org.apache.hudi.hive.NonPartitionedExtractor";
  protected static final String HIVE_AUTO_CREATE_DATABASE_OPT_KEY = "hoodie.datasource.hive_sync.auto_create_database";
  protected static final String HIVE_AUTO_CREATE_DATABASE_OPT_VAL = "false";

  protected static final String HUDI_COPY_ON_WRITE = "COPY_ON_WRITE";
  protected static final String HUDI_QUERY_TYPE_OPT_KEY = "hoodie.datasource.query.type";
  protected static final String HUDI_QUERY_TYPE_INCREMENTAL_OPT_VAL = "incremental";
  protected static final String HUDI_QUERY_TYPE_SNAPSHOT_OPT_VAL = "snapshot";
  protected static final String HUDI_QUERY_TIME_TRAVEL_AS_OF_INSTANT = "as.of.instant";
  protected static final String HUDI_BEGIN_INSTANTTIME_OPT_KEY = "hoodie.datasource.read.begin.instanttime";
  protected static final String HUDI_END_INSTANTTIME_OPT_KEY = "hoodie.datasource.read.end.instanttime";

  protected static final String HUDI_WRITE_INSERT_DROP_DUPLICATES = "hoodie.datasource.write.insert.drop.duplicates";


  protected static final String HUDI_KAFKA_TOPIC = "hoodie.streamer.source.kafka.topic";
  protected static final String COMMIT_METADATA_KEYPREFIX_OPT_KEY = "hoodie.datasource.write.commitmeta.key.prefix";
  protected static final String STREAMER_CHECKPOINT_KEY_V2 = "streamer.checkpoint.key.v2";
  protected static final String DELTASTREAMER_CHECKPOINT_KEY = "deltastreamer.checkpoint.key";
  protected static final String INITIAL_CHECKPOINT_STRING = "initialCheckPointString";
  // Named as in the Python materialization job, which reads the same option out of the
  // same job configuration: a feature group configured once behaves the same whichever
  // time travel format it uses.
  protected static final String INITIAL_OFFSET_MARGIN_HOURS = "initial_offset_margin_hours";
  protected static final String FEATURE_GROUP_SCHEMA = "com.logicalclocks.hsfs.spark.StreamFeatureGroup.avroSchema";
  protected static final String FEATURE_GROUP_ENCODED_SCHEMA =
      "com.logicalclocks.hsfs.spark.StreamFeatureGroup.encodedAvroSchema";
  protected static final String FEATURE_GROUP_COMPLEX_FEATURES =
      "com.logicalclocks.hsfs.spark.StreamFeatureGroup.complexFeatures";
  protected static final String KAFKA_SOURCE = "com.logicalclocks.hsfs.spark.engine.hudi.DeltaStreamerKafkaSource";
  protected static final String SCHEMA_PROVIDER =
      "com.logicalclocks.hsfs.spark.engine.hudi.DeltaStreamerSchemaProvider";
  protected static final String DELTA_STREAMER_TRANSFORMER =
      "com.logicalclocks.hsfs.spark.engine.hudi.DeltaStreamerTransformer";
  protected static final String DELTA_SOURCE_ORDERING_FIELD_OPT_KEY = "sourceOrderingField";

  protected static final String MIN_SYNC_INTERVAL_SECONDS = "minSyncIntervalSeconds";
  protected static final String PROJECT_ID = "projectId";
  protected static final String FEATURE_STORE_NAME = "featureStoreName";
  protected static final String SUBJECT_ID = "subjectId";
  protected static final String FEATURE_GROUP_ID = "featureGroupId";
  protected static final String FEATURE_GROUP_NAME = "featureGroupName";
  protected static final String FEATURE_GROUP_VERSION = "featureGroupVersion";
  protected static final String FUNCTION_TYPE = "functionType";
  protected static final String STREAMING_QUERY = "streamingQuery";

  private static final Map<String, String> HUDI_DEFAULT_PARALLELISM = new HashMap<String, String>() {
    {
      put("hoodie.bulkinsert.shuffle.parallelism", "5");
      put("hoodie.insert.shuffle.parallelism", "5");
      put("hoodie.upsert.shuffle.parallelism", "5");
    }
  };


  private FeatureGroupUtils utils = new FeatureGroupUtils();
  private FeatureGroupApi featureGroupApi = new FeatureGroupApi();
  private FeatureGroupCommit fgCommitMetadata = new FeatureGroupCommit();
  private DeltaStreamerConfig deltaStreamerConfig = new DeltaStreamerConfig();

  protected static HudiEngine INSTANCE = null;

  public static synchronized HudiEngine getInstance() {
    if (INSTANCE == null) {
      INSTANCE = new HudiEngine();
    }
    return INSTANCE;
  }

  // To make sure everyone uses getInstance
  private HudiEngine() {
  }

  public void saveHudiFeatureGroup(SparkSession sparkSession, FeatureGroupBase featureGroup,
                                   Dataset<Row> dataset, HudiOperationType operation,
                                   Map<String, String> writeOptions, Integer validationId)
      throws IOException, FeatureStoreException, ParseException {

    Map<String, String> hudiArgs = setupHudiWriteOpts(featureGroup, operation, writeOptions);

    dataset.write()
        .format(HUDI_SPARK_FORMAT)
        .options(hudiArgs)
        .mode(SaveMode.Append)
        .save(featureGroup.getLocation());

    FeatureGroupCommit fgCommit = getLastCommitMetadata(sparkSession, featureGroup.getLocation());
    if (fgCommit != null) {
      fgCommit.setValidationId(validationId);
      featureGroupApi.featureGroupCommit(featureGroup, fgCommit);
    }
  }

  public FeatureGroupCommit deleteRecord(SparkSession sparkSession, FeatureGroupBase featureGroup,
                                             Dataset<Row> deleteDF, Map<String, String> writeOptions)
      throws IOException, FeatureStoreException,
      ParseException {

    // Hudi's native delete operation. Overriding the payload class with
    // EmptyHoodieRecordPayload on an upsert is the pre-1.x idiom; since Hudi 1.1 the
    // payload is validated against the table's hoodie.record.merge.mode and that
    // pairing is rejected on tables created at table version 9.
    Map<String, String> hudiArgs = setupHudiWriteOpts(featureGroup, HudiOperationType.DELETE, writeOptions);

    // Hudi's delete resolves each record's partition path from the frame it is given. A
    // delete frame that omits the partition columns matches nothing, and Hudi still writes
    // a commit -- a silent no-op. Fail loudly.
    List<String> frameColumns = Arrays.asList(deleteDF.columns());
    List<String> missingPartitionColumns =
        Arrays.stream(hudiArgs.getOrDefault(HUDI_PARTITION_FIELD, "").split(","))
            .filter(field -> !field.isEmpty())
            .map(field -> field.split(":")[0])
            .filter(column -> !frameColumns.contains(column))
            .collect(Collectors.toList());
    if (!missingPartitionColumns.isEmpty()) {
      throw new FeatureStoreException(
          "Cannot delete records from partitioned feature group `" + featureGroup.getName()
              + "`: the delete frame is missing the partition column(s) " + missingPartitionColumns
              + ". Hudi resolves the partition path from the frame, so a delete without them would "
              + "silently match no records. Include the partition columns in the delete frame.");
    }

    deleteDF.write().format(HUDI_SPARK_FORMAT)
        .options(hudiArgs)
        .mode(SaveMode.Append)
        .save(featureGroup.getLocation());

    FeatureGroupCommit fgCommit = getLastCommitMetadata(sparkSession, featureGroup.getLocation());
    if (fgCommit != null) {
      FeatureGroupCommit apiFgCommit = featureGroupApi.featureGroupCommit(featureGroup, fgCommit);
      apiFgCommit.setCommitID(apiFgCommit.getCommitID());
      return apiFgCommit;
    } else {
      throw new FeatureStoreException("No commit information was found for this feature group");
    }
  }

  private HoodieTimeline getHoodieTimeline(SparkSession sparkSession, String basePath)
      throws IOException {
    FileSystem hopsfsConf = FileSystem.get(sparkSession.sparkContext().hadoopConfiguration());
    return HoodieDataSourceHelpers.allCompletedCommitsCompactions(hopsfsConf, basePath);
  }

  private HoodieCommitMetadata getCommitMetadata(HoodieTimeline commitTimeline, HoodieInstant instant)
      throws IOException {
    byte[] commitsToReturn = commitTimeline.getInstantDetails(instant).get();
    return new CommitMetadataSerDeV2().deserialize(instant,
        new ByteArrayInputStream(commitsToReturn), () -> false, HoodieCommitMetadata.class);
  }
  
  /**
   * Whether any instant completed after {@code lastBefore} wrote, updated or deleted a record.
   * Fails open: when the timeline cannot be read, the run is treated as having written, so a data
   * commit is never left unregistered.
   */
  private boolean wroteRecordsSince(SparkSession sparkSession, String basePath, Option<HoodieInstant> lastBefore) {
    try {
      HoodieTimeline timeline = getHoodieTimeline(sparkSession, basePath);
      List<HoodieInstant> newInstants = lastBefore.isPresent()
          ? timeline.findInstantsAfter(lastBefore.get().requestedTime()).getInstants()
          : timeline.getInstants();
      for (HoodieInstant instant : newInstants) {
        if (recordsWritten(getCommitMetadata(timeline, instant)) > 0) {
          return true;
        }
      }
      return false;
    } catch (Exception e) {
      LOGGER.log(Level.WARNING, "Could not tell whether this run wrote records, registering its commit", e);
      return true;
    }
  }

  static long recordsWritten(HoodieCommitMetadata commitMetadata) {
    return commitMetadata.fetchTotalInsertRecordsWritten() + commitMetadata.fetchTotalUpdateRecordsWritten()
        + commitMetadata.getTotalRecordsDeleted();
  }

  private FeatureGroupCommit getLastCommitMetadata(SparkSession sparkSession, String basePath)
      throws IOException, FeatureStoreException, ParseException {
    HoodieTimeline commitTimeline = getHoodieTimeline(sparkSession, basePath);
    Option<HoodieInstant> lastInstant = commitTimeline.lastInstant();
    if (lastInstant.isPresent()) {
      fgCommitMetadata.setCommitDateString(lastInstant.get().getCompletionTime());
      fgCommitMetadata.setCommitTime(
          FeatureGroupUtils.getTimeStampFromDateString(lastInstant.get().getCompletionTime()));
      fgCommitMetadata.setLastActiveCommitTime(
          FeatureGroupUtils.getTimeStampFromDateString(commitTimeline.firstInstant().get().getCompletionTime())
      );

      HoodieCommitMetadata commitMetadata = getCommitMetadata(commitTimeline, lastInstant.get());
      fgCommitMetadata.setRowsUpdated(commitMetadata.fetchTotalUpdateRecordsWritten());
      fgCommitMetadata.setRowsInserted(commitMetadata.fetchTotalInsertRecordsWritten());
      fgCommitMetadata.setRowsDeleted(commitMetadata.getTotalRecordsDeleted());
      fgCommitMetadata.setTableSize(getHudiTableSize(JavaSparkContext.fromSparkContext(sparkSession.sparkContext()),
          basePath));
      return fgCommitMetadata;
    } else {
      return null;
    }
  }
  
  /**
   * Extract the topic name from the last commit's checkpoint.
   * The checkpoint format is "topicName,partition:offset,partition:offset,...".
   * Returns null if no checkpoint exists or the format is unexpected.
   */
  private String getCheckpointTopic(HoodieTimeline commitTimeline) {
    try {
      Option<HoodieInstant> lastInstant = commitTimeline.lastInstant();
      if (!lastInstant.isPresent()) {
        return null;
      }
      HoodieCommitMetadata commitMetadata = getCommitMetadata(commitTimeline, lastInstant.get());
      Map<String, String> extraMetadata = commitMetadata.getExtraMetadata();
      String checkpoint = extraMetadata.get(STREAMER_CHECKPOINT_KEY_V2);
      if (checkpoint == null) {
        checkpoint = extraMetadata.get(DELTASTREAMER_CHECKPOINT_KEY);
      }
      if (checkpoint == null || checkpoint.isEmpty()) {
        return null;
      }
      // Topic name is the part before the first comma
      int commaIdx = checkpoint.indexOf(',');
      return commaIdx > 0 ? checkpoint.substring(0, commaIdx) : null;
    } catch (Exception e) {
      LOGGER.log(Level.WARNING, "Failed to read checkpoint topic from commit metadata", e);
      return null;
    }
  }

  /**
   * The instant a first read of the topic should start at, or null when it cannot be established.
   *
   * <p>No record of a feature group can predate the feature group, so its creation time is a sound
   * floor. Kafka stamps a record with the producing client's clock by default, so a client whose
   * clock lags the backend's could stamp one just before that time; {@code
   * initial_offset_margin_hours} (1 by default) is how far back the floor is moved to absorb the
   * skew, and raising it costs only a longer read.</p>
   */
  private Long creationFloor(StreamFeatureGroup streamFeatureGroup, Map<String, String> writeOptions) {
    Date created = streamFeatureGroup.getCreated();
    if (created == null) {
      return null;
    }
    double marginHours = 1;
    if (writeOptions != null && writeOptions.containsKey(INITIAL_OFFSET_MARGIN_HOURS)) {
      try {
        marginHours = Double.parseDouble(writeOptions.get(INITIAL_OFFSET_MARGIN_HOURS));
      } catch (NumberFormatException e) {
        LOGGER.log(Level.WARNING, "Ignoring unparseable {0}: {1}",
            new Object[] {INITIAL_OFFSET_MARGIN_HOURS, writeOptions.get(INITIAL_OFFSET_MARGIN_HOURS)});
      }
    }
    return created.getTime() - (long) (marginHours * 60 * 60 * 1000);
  }

  /**
   * The offsets to read each partition from so that nothing older than {@code sinceTimestamp} is
   * read, keyed by partition.
   *
   * <p>A partition whose records all predate the timestamp contributes the end offset it had before
   * the lookup, since it held nothing worth reading then; a record appended after the lookup lands
   * at or past that offset and is still read. A partition Kafka could not answer for contributes its
   * beginning offset, so an unanswered lookup reads too much rather than too little.</p>
   */
  static Map<org.apache.kafka.common.TopicPartition, Long> offsetsSince(
      Consumer<byte[], byte[]> consumer,
      List<org.apache.kafka.common.TopicPartition> topicPartitions,
      long sinceTimestamp) {
    // Captured before the lookup: an end offset read after it could already be past a record
    // appended in between, which the lookup did not see and the read would then skip.
    Map<org.apache.kafka.common.TopicPartition, Long> endOffsets = consumer.endOffsets(topicPartitions);
    Map<org.apache.kafka.common.TopicPartition, Long> lookups = new HashMap<>();
    for (org.apache.kafka.common.TopicPartition tp : topicPartitions) {
      lookups.put(tp, sinceTimestamp);
    }
    Map<org.apache.kafka.common.TopicPartition, OffsetAndTimestamp> found =
        consumer.offsetsForTimes(lookups);
    // Read after the lookup, since retention can drop the record any offset below points at.
    Map<org.apache.kafka.common.TopicPartition, Long> beginningOffsets =
        consumer.beginningOffsets(topicPartitions);

    Map<org.apache.kafka.common.TopicPartition, Long> startOffsets = new HashMap<>();
    for (org.apache.kafka.common.TopicPartition tp : topicPartitions) {
      OffsetAndTimestamp atOrAfter = found.get(tp);
      if (atOrAfter == null) {
        startOffsets.put(tp, Math.max(endOffsets.get(tp), beginningOffsets.get(tp)));
      } else {
        startOffsets.put(tp, Math.max(atOrAfter.offset(), beginningOffsets.get(tp)));
      }
    }
    return startOffsets;
  }

  /**
   * Build a checkpoint string for the topic, starting no earlier than {@code sinceTimestamp}.
   * Format: "topicName,0:offset,1:offset,2:offset,..."
   *
   * <p>A null {@code sinceTimestamp} means no floor could be established, and every partition is
   * read from its earliest available offset.</p>
   */
  private String buildResetCheckpoint(String topic, Map<String, String> writeOptions, Long sinceTimestamp) {
    Properties kafkaProps = new Properties();
    // writeOptions keys are Spark-formatted with "kafka." prefix (e.g. "kafka.bootstrap.servers").
    // Strip the prefix to get standard Kafka consumer property names.
    writeOptions.entrySet().stream()
        .filter(e -> e.getKey().startsWith("kafka."))
        .forEach(e -> kafkaProps.put(e.getKey().substring("kafka.".length()), e.getValue()));
    kafkaProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    kafkaProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class.getName());
    kafkaProps.put(ConsumerConfig.GROUP_ID_CONFIG, "materialization-job-group-" + java.util.UUID.randomUUID());
    kafkaProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");

    try (KafkaConsumer<byte[], byte[]> consumer = new KafkaConsumer<>(kafkaProps)) {
      List<PartitionInfo> partitions = consumer.partitionsFor(topic);
      if (partitions == null || partitions.isEmpty()) {
        LOGGER.log(Level.WARNING, "No partitions found for Kafka topic \"{0}\" while building reset checkpoint", topic);
        return null;
      }
      List<org.apache.kafka.common.TopicPartition> topicPartitions = partitions.stream()
          .map(p -> new org.apache.kafka.common.TopicPartition(topic, p.partition()))
          .collect(Collectors.toList());
      Map<org.apache.kafka.common.TopicPartition, Long> startOffsets = sinceTimestamp == null
          ? consumer.beginningOffsets(topicPartitions)
          : offsetsSince(consumer, topicPartitions, sinceTimestamp);
      StringBuilder sb = new StringBuilder(topic);
      for (org.apache.kafka.common.TopicPartition tp : topicPartitions) {
        sb.append(",").append(tp.partition()).append(":").append(startOffsets.get(tp));
      }
      return sb.toString();
    }
  }

  private String getPrimaryColumns(FeatureGroupBase featureGroup) {
    String primaryColumns = utils.getPrimaryColumns(featureGroup).mkString(",");
    if (!Strings.isNullOrEmpty(featureGroup.getEventTime())) {
      primaryColumns = primaryColumns + "," + featureGroup.getEventTime();
    }
    return primaryColumns;
  }

  private Map<String, String> setupHudiWriteOpts(FeatureGroupBase featureGroup, HudiOperationType operation,
                                                 Map<String, String> writeOptions)
      throws FeatureStoreException {
    Map<String, String> hudiArgs = new HashMap<String, String>();

    hudiArgs.put(HUDI_TABLE_TYPE, HUDI_COPY_ON_WRITE);
    hudiArgs.put(HUDI_TABLE_STORAGE_TYPE, HUDI_COPY_ON_WRITE);

    hudiArgs.put(HUDI_KEY_GENERATOR_OPT_KEY, HUDI_COMPLEX_KEY_GENERATOR_OPT_VAL);
    hudiArgs.put(HUDI_TABLE_KEY_GENERATOR_CLASS, HUDI_COMPLEX_KEY_GENERATOR_OPT_VAL);
    
    String primaryColumns = getPrimaryColumns(featureGroup);
    hudiArgs.put(HUDI_WRITE_RECORD_KEY, primaryColumns);
    hudiArgs.put(HUDI_TABLE_RECORD_KEY_FIELD, primaryColumns);

    // table name
    String tableName = utils.getFgName(featureGroup);
    hudiArgs.put(HUDI_TABLE_NAME, tableName);

    // partition keys
    Seq<String> partitionColumns = utils.getPartitionColumns(featureGroup);
    if (!partitionColumns.isEmpty()) {
      String partitionPath = partitionColumns.mkString(":SIMPLE,") + ":SIMPLE";
      hudiArgs.put(HUDI_TABLE_PARTITION_KEY_FIELDS, partitionPath);
      hudiArgs.put(HUDI_PARTITION_FIELD, partitionPath);
      hudiArgs.put(HUDI_HIVE_SYNC_PARTITION_FIELDS, partitionColumns.mkString(","));
      hudiArgs.put(HIVE_PARTITION_EXTRACTOR_CLASS_OPT_KEY, DEFAULT_HIVE_PARTITION_EXTRACTOR_CLASS_OPT_VAL);
    } else {
      hudiArgs.put(HUDI_PARTITION_FIELD, "");
      hudiArgs.put(HUDI_TABLE_PARTITION_KEY_FIELDS, "");
      hudiArgs.put(HIVE_PARTITION_EXTRACTOR_CLASS_OPT_KEY, HIVE_NON_PARTITION_EXTRACTOR_CLASS_OPT_VAL);
    }

    List<Feature> features = featureGroup.getFeatures();
    String precombineKey = features.stream().filter(Feature::getHudiPrecombineKey).findFirst()
        .orElseThrow(() -> new FeatureStoreException("Can't find hudi precombine key")).getName();

    hudiArgs.put(HUDI_WRITE_PRECOMBINE_FIELD, precombineKey);
    hudiArgs.put(HUDI_TABLE_PRECOMBINE_FIELD, precombineKey);
    hudiArgs.put(HUDI_TABLE_BASE_FILE_FORMAT, "PARQUET");
    //hudiArgs.put(HUDI_TABLE_METADATA_PARTITIONS, "column_stats,files");

    // Hive args
    hudiArgs.put(HUDI_HIVE_SYNC_ENABLE, "true");
    hudiArgs.put(HUDI_HIVE_SYNC_MODE, HUDI_HIVE_SYNC_MODE_VAL);
    hudiArgs.put(HUDI_HIVE_SYNC_TABLE, tableName);
    hudiArgs.put(HUDI_HIVE_SYNC_DB, featureGroup.getFeatureStore().getName());
    hudiArgs.put(HIVE_AUTO_CREATE_DATABASE_OPT_KEY, HIVE_AUTO_CREATE_DATABASE_OPT_VAL);
    hudiArgs.put(HUDI_HIVE_SYNC_SUPPORT_TIMESTAMP, "true");
    if (operation != null) {
      hudiArgs.put(HUDI_TABLE_OPERATION, operation.getValue());
    }
    hudiArgs.putAll(HUDI_DEFAULT_PARALLELISM);
    
    hudiArgs.put(HUDI_METADATA_ENABLE, "true");

    // Overwrite with user provided options if any
    if (writeOptions != null && !writeOptions.isEmpty()) {
      hudiArgs.putAll(writeOptions);
    }

    return hudiArgs;
  }

  public Map<String, String> setupHudiReadOpts(Long startTimestamp, Long endTimestamp,
                                                Map<String, String> readOptions) {
    Map<String, String> hudiArgs = new HashMap<>();
    if (endTimestamp == null && (startTimestamp == null || startTimestamp == 0)) {
      // snapshot query latest state
      hudiArgs.put(HUDI_QUERY_TYPE_OPT_KEY, HUDI_QUERY_TYPE_SNAPSHOT_OPT_VAL);
    } else if (endTimestamp != null && (startTimestamp == null || startTimestamp == 0)) {
      // snapshot query with end time
      hudiArgs.put(HUDI_QUERY_TYPE_OPT_KEY, HUDI_QUERY_TYPE_SNAPSHOT_OPT_VAL);
      hudiArgs.put(HUDI_QUERY_TIME_TRAVEL_AS_OF_INSTANT, utils.timeStampToHudiFormat(endTimestamp));
    } else if (endTimestamp == null && startTimestamp != null) {
      // incremental query with start time until now
      hudiArgs.put(HUDI_QUERY_TYPE_OPT_KEY, HUDI_QUERY_TYPE_INCREMENTAL_OPT_VAL);
      hudiArgs.put(HUDI_BEGIN_INSTANTTIME_OPT_KEY, utils.timeStampToHudiFormat(startTimestamp));
    } else {
      // incremental query with start and end time
      hudiArgs.put(HUDI_QUERY_TYPE_OPT_KEY, HUDI_QUERY_TYPE_INCREMENTAL_OPT_VAL);
      hudiArgs.put(HUDI_BEGIN_INSTANTTIME_OPT_KEY, utils.timeStampToHudiFormat(startTimestamp));
      hudiArgs.put(HUDI_END_INSTANTTIME_OPT_KEY, utils.timeStampToHudiFormat(endTimestamp));
    }

    // Overwrite with user provided options if any
    if (readOptions != null && !readOptions.isEmpty()) {
      hudiArgs.putAll(readOptions);
    }
    return hudiArgs;
  }

  private void createEmptyTable(SparkSession sparkSession, StreamFeatureGroup streamFeatureGroup)
      throws IOException, FeatureStoreException {
    Properties properties = new Properties();
    properties.putAll(setupHudiWriteOpts(streamFeatureGroup, null, null));
    properties.setProperty(HoodieTableConfig.NAME.key(), utils.getFgName(streamFeatureGroup));
    LOGGER.log(Level.INFO, "Creating empty table with properties: " + properties);
    Configuration configuration = sparkSession.sparkContext().hadoopConfiguration();
    HoodieTableMetaClient.newTableBuilder()
        .fromProperties(properties)
        .setTableType(HUDI_COPY_ON_WRITE)
        .setTableName(utils.getFgName(streamFeatureGroup))
        .initTable(HadoopFSUtils.getStorageConfWithCopy(configuration), streamFeatureGroup.getLocation());
    
    // Bootstrap the metadata table
    HoodieWriteConfig hudiWriteConfig = HoodieWriteConfig.newBuilder()
        .withProperties(properties)
        .withPath(streamFeatureGroup.getLocation())
        .forTable(utils.getFgName(streamFeatureGroup))
        .build();
    
    HoodieWriteConfig hoodieWriteConfig = HoodieMetadataWriteUtils.createMetadataWriteConfig(hudiWriteConfig,
        HoodieFailedWritesCleaningPolicy.EAGER, HoodieTableVersion.current());
    
    HoodieTableMetaClient.newTableBuilder()
        .fromProperties(hoodieWriteConfig.getProps())
        .setTableName(hoodieWriteConfig.getTableName())
        .setTableType(hoodieWriteConfig.getTableType())
        .initTable(HadoopFSUtils.getStorageConfWithCopy(configuration), hoodieWriteConfig.getBasePath());
  }

  public void reconcileHudiSchema(SparkSession sparkSession,
                                  FeatureGroupAlias featureGroupAlias, Map<String, String> hudiArgs)
          throws FeatureStoreException {
    String fgTableName = utils.getTableName(featureGroupAlias.getFeatureGroup());
    String[] hudiSchema = sparkSession.table(featureGroupAlias.getAlias()).columns();
    String[] hiveSchema = sparkSession.table(fgTableName).columns();
    if (!sparkSchemasMatch(hudiSchema, hiveSchema)) {
      Dataset dataframe = sparkSession.table(fgTableName).limit(0);

      FeatureStore featureStore = (FeatureStore) featureGroupAlias.getFeatureGroup().getFeatureStore();

      try {
        FeatureGroup fullFG = featureStore.getFeatureGroup(
                featureGroupAlias.getFeatureGroup().getName(),
                featureGroupAlias.getFeatureGroup().getVersion());
        saveHudiFeatureGroup(sparkSession, fullFG, dataframe,
                  HudiOperationType.UPSERT, new HashMap<>(), null);
      } catch (IOException | ParseException e) {
        throw new FeatureStoreException("Error while reconciling HUDI schema.", e);
      }

      sparkSession.read()
              .format(HudiEngine.HUDI_SPARK_FORMAT)
              .options(hudiArgs)
              .load(featureGroupAlias.getFeatureGroup().getLocation())
              .createOrReplaceTempView(featureGroupAlias.getAlias());
    }
  }

  public boolean sparkSchemasMatch(String[] schema1, String[] schema2) {
    if (schema1 == null || schema2 == null) {
      return false;
    }
    if (schema1.length != schema2.length) {
      return false;
    }

    Arrays.sort(schema1);
    Arrays.sort(schema2);

    for (int i = 0; i < schema1.length; i++) {
      if (!schema1[i].equals(schema2[i])) {
        return false;
      }
    }
    return true;
  }

  public void streamToHoodieTable(SparkSession sparkSession, StreamFeatureGroup streamFeatureGroup,
                                  Map<String, String> writeOptions) throws Exception {
    Map<String, String> hudiWriteOpts = setupHudiWriteOpts(streamFeatureGroup, HudiOperationType.UPSERT,
        writeOptions);
    hudiWriteOpts.put(PROJECT_ID, String.valueOf(streamFeatureGroup.getFeatureStore().getProjectId()));
    hudiWriteOpts.put(FEATURE_STORE_NAME, streamFeatureGroup.getFeatureStore().getName());
    hudiWriteOpts.put(SUBJECT_ID, String.valueOf(streamFeatureGroup.getSubject().getId()));
    hudiWriteOpts.put(FEATURE_GROUP_ID, String.valueOf(streamFeatureGroup.getId()));
    hudiWriteOpts.put(FEATURE_GROUP_NAME, streamFeatureGroup.getName());
    hudiWriteOpts.put(FEATURE_GROUP_VERSION, String.valueOf(streamFeatureGroup.getVersion()));
    hudiWriteOpts.put(HUDI_TABLE_NAME, utils.getFgName(streamFeatureGroup));
    hudiWriteOpts.put(HUDI_BASE_PATH, streamFeatureGroup.getLocation());
    hudiWriteOpts.put(HUDI_KAFKA_TOPIC, streamFeatureGroup.getOnlineTopicName());
    hudiWriteOpts.put(FEATURE_GROUP_SCHEMA, streamFeatureGroup.getAvroSchema());
    hudiWriteOpts.put(FEATURE_GROUP_ENCODED_SCHEMA, streamFeatureGroup.getEncodedAvroSchema());
    hudiWriteOpts.put(FEATURE_GROUP_COMPLEX_FEATURES,
        new JSONArray(streamFeatureGroup.getComplexFeatures()).toString());
    hudiWriteOpts.put(DELTA_SOURCE_ORDERING_FIELD_OPT_KEY,
        hudiWriteOpts.get(HUDI_WRITE_PRECOMBINE_FIELD));

    // set consumer group id
    hudiWriteOpts.put(ConsumerConfig.GROUP_ID_CONFIG, String.valueOf(streamFeatureGroup.getId()));

    // Nothing tells this run where to start: the Hudi table carries no checkpoint of its own
    // yet, or it carries one for a topic the feature group no longer writes to.
    boolean noCheckpointToResumeFrom = false;

    // check if table was initiated and if not initiate
    Path basePath = new Path(streamFeatureGroup.getLocation());
    FileSystem fs = basePath.getFileSystem(sparkSession.sparkContext().hadoopConfiguration());
    if (!fs.exists(new Path(basePath, HoodieTableMetaClient.METAFOLDER_NAME))) {
      createEmptyTable(sparkSession, streamFeatureGroup);
      noCheckpointToResumeFrom = true;
    }

    // it is possible that table was generated from empty topic
    HoodieTimeline commitTimeline = getHoodieTimeline(sparkSession, streamFeatureGroup.getLocation());
    String currentTopic = streamFeatureGroup.getOnlineTopicName();
    if (commitTimeline.empty()) {
      noCheckpointToResumeFrom = true;
    } else if (!writeOptions.containsKey(HudiEngine.INITIAL_CHECKPOINT_STRING)) {
      // Detect topic change: if the checkpoint references a different topic, reset offsets
      String checkpointTopic = getCheckpointTopic(commitTimeline);
      if (checkpointTopic != null && !checkpointTopic.equals(currentTopic)) {
        LOGGER.warning("Kafka topic changed from '" + checkpointTopic + "' to '" + currentTopic
            + "'. Resetting checkpoint to read from the new topic.");
        noCheckpointToResumeFrom = true;
      }
    }

    // A checkpoint the caller handed us wins: the Python client computes one from the
    // offsets it saw before it produced, which is more precise than anything derivable here.
    if (noCheckpointToResumeFrom && !writeOptions.containsKey(HudiEngine.INITIAL_CHECKPOINT_STRING)) {
      // Reading from the earliest offset means reading the whole retained topic, and the
      // topic is by default `<project>_onlinefs`, shared by every online-enabled feature
      // group in the project. No record of a feature group can predate the feature group,
      // so its creation time is a sound floor; `earliest` stays as the fallback for when
      // that floor cannot be established.
      hudiWriteOpts.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
      String checkpoint = buildResetCheckpoint(currentTopic, hudiWriteOpts,
          creationFloor(streamFeatureGroup, writeOptions));
      if (checkpoint != null) {
        LOGGER.info("No saved offsets, starting from the feature group's creation: " + checkpoint);
        hudiWriteOpts.put(INITIAL_CHECKPOINT_STRING, checkpoint);
      }
    }
    
    // Testing...
    hudiWriteOpts.put("hoodie.streamer.source.kafka.append.offsets", "true");

    deltaStreamerConfig.streamToHoodieTable(hudiWriteOpts, sparkSession);
    // Hudi commits an empty instant whenever the Kafka checkpoint moves, even if every record was for
    // OnlineFS alone or another feature group; such a run must not add a commit (FSTORE-1660).
    if (!wroteRecordsSince(sparkSession, streamFeatureGroup.getLocation(), commitTimeline.lastInstant())) {
      LOGGER.info("No records for the offline table in this range, not registering a commit");
      return;
    }
    FeatureGroupCommit fgCommit = getLastCommitMetadata(sparkSession, streamFeatureGroup.getLocation());
    if (fgCommit != null) {
      featureGroupApi.featureGroupCommit(streamFeatureGroup, fgCommit);
      if (streamFeatureGroup.getStatisticsConfig().getEnabled()
          && new StatisticsEngine(EntityEndpointType.FEATURE_GROUP)
              .incrementalStatisticsEnabled(streamFeatureGroup.getStatisticsConfig())) {
        // The ingestion statistics run the commit triggers profiles the table and merges into the previous
        // snapshot. A full profile saved here would be reused by that run as the commit's statistics, so no
        // merge would ever happen.
        LOGGER.info("Incremental statistics are on, leaving the statistics of commit "
            + fgCommit.getCommitID() + " to the ingestion statistics run");
      } else {
        streamFeatureGroup.computeStatistics();
      }
    }
  }
  
  // Extracted from org.apache.hudi.utilities.TableSizeStats
  public Long getHudiTableSize(JavaSparkContext jsc, String basePath) throws IOException {
    LOGGER.info("Calculating Hudi table size for base path: " + basePath);
    HoodieMetadataConfig metadataConfig = HoodieMetadataConfig.newBuilder()
        .enable(true)
        .build();
    HoodieSparkEngineContext engineContext = new HoodieSparkEngineContext(jsc);
    StorageConfiguration<?> storageConf = HadoopFSUtils.getStorageConfWithCopy(jsc.hadoopConfiguration());
    HoodieTableMetadata tableMetadata = NativeTableMetadataFactory.getInstance().create(
        engineContext, new HoodieHadoopStorage(basePath, storageConf), metadataConfig, basePath);
    List<String> allPartitions = tableMetadata.getAllPartitionPaths();
    final Histogram tableHistogram = new Histogram(new UniformReservoir(1_000_000));
    HoodieTableMetaClient metaClientLocal = HoodieTableMetaClient.builder()
        .setBasePath(basePath)
        .setConf(storageConf.newInstance()).build();
    HoodieMetadataConfig metadataConfig1 = HoodieMetadataConfig.newBuilder()
        .enable(false)
        .build();
    allPartitions.forEach(partition -> {
      HoodieTableFileSystemView fileSystemView = FileSystemViewManager
          .createInMemoryFileSystemView(new HoodieLocalEngineContext(storageConf), metaClientLocal, metadataConfig1);
      List<HoodieBaseFile> baseFiles = fileSystemView.getLatestBaseFiles(partition).collect(Collectors.toList());
      baseFiles.forEach(baseFile -> {
        tableHistogram.update(baseFile.getFileSize());
      });
    });
    Long totalSize = Arrays.stream(tableHistogram.getSnapshot().getValues()).sum();
    LOGGER.info("Total size of Hudi table at base path " + basePath + " is: " + totalSize + " bytes");
    return totalSize;
  }
}
