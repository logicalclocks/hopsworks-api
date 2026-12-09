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

package com.logicalclocks.hsfs.spark.engine.profile;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.datasketches.kll.KllDoublesSketch;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Serialises column profiles to JSON matching the Deequ 2.0.7-spark-3.5 wire format.
 *
 * <p>Key ordering is preserved via {@link LinkedHashMap}. Numeric columns emit:
 * {@code column, dataType, isDataTypeInferred, completeness, numRecordsNonNull, numRecordsNull,
 * distinctness, entropy, uniqueness, approximateNumDistinctValues, exactNumDistinctValues,
 * mean, maximum, minimum, sum, stdDev, correlations, histogram, kll, approxPercentiles}.
 * The uniqueness-family keys ({@code distinctness, entropy, uniqueness, exactNumDistinctValues})
 * are omitted when exactUniqueness is disabled — a deliberate divergence from Deequ's
 * always-keys-present shape, so consumers see them as absent instead of a bogus 0.
 *
 * <p>Categorical/Boolean columns omit {@code mean, maximum, minimum, sum, stdDev, correlations,
 * kll, approxPercentiles}.
 *
 * <p>Top-level envelope: {@code {"columns": [...]}}. No additional top-level keys (Deequ
 * does not emit a top-level {@code count} field — verified against the captured baseline).
 *
 * <p>KLL divergence from Deequ: this serialiser emits {@code kll} only when the profile
 * carries non-null {@link ColumnProfile#getKllBytes()}. Deequ always-emits {@code kll}
 * for numeric columns. When emitted, the Phase 1.5 native format is:
 * <pre>{@code
 *   "kll": {
 *     "kllFormat": "datasketches-native-v1",
 *     "bytes": "<base64(KllDoublesSketch.toByteArray())>",
 *     "buckets": [{"low_value":..,"high_value":..,"count":..,"ratio":..}, ...]
 *   }
 * }</pre>
 */
class ProfileJsonSerializer {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** Buckets in the KLL-derived histogram. ColumnProfiler needs it to check the grid. */
  static final int KLL_BUCKETS = 20;

  /**
   * Serialises a list of column profiles to the Deequ-compatible JSON envelope.
   *
   * @param profiles list of column profile objects produced by ColumnProfiler
   * @return JSON string with top-level {@code {"columns": [...]}}
   * @throws JsonProcessingException if Jackson serialisation fails
   */
  String toJson(List<ColumnProfile> profiles) throws JsonProcessingException {
    List<Map<String, Object>> columnList = new ArrayList<Map<String, Object>>(profiles.size());
    for (ColumnProfile profile : profiles) {
      columnList.add(toMap(profile));
    }
    Map<String, Object> envelope = new LinkedHashMap<String, Object>();
    envelope.put("columns", columnList);
    return MAPPER.writeValueAsString(envelope);
  }

  private Map<String, Object> toMap(ColumnProfile profile) {
    if (profile.isNumeric()) {
      return toNumericMap(profile);
    } else {
      return toCategoricalMap(profile);
    }
  }

  private Map<String, Object> toNumericMap(ColumnProfile profile) {
    Map<String, Object> map = new LinkedHashMap<String, Object>();
    map.put("column", profile.getColumnName());
    map.put("dataType", profile.getDataType());
    map.put("isDataTypeInferred", "false");
    map.put("completeness", profile.getCompleteness());
    map.put("numRecordsNonNull", profile.getNumRecordsNonNull());
    map.put("numRecordsNull", profile.getNumRecordsNull());
    putUniquenessFamily(map, profile);
    // Spark's avg/min/max/sum/stddev_pop return null over an all-null column.
    // Emitting "mean": null (etc.) would crash the has()->getDouble() parsers
    // (org.json has() is true for JSON null, getDouble throws on it), so omit
    // the key instead: "absent = not computed", the same contract as the
    // uniqueness family above.
    putIfNotNull(map, "mean", profile.getMean());
    putIfNotNull(map, "maximum", profile.getMaximum());
    putIfNotNull(map, "minimum", profile.getMinimum());
    putIfNotNull(map, "sum", profile.getSum());
    putIfNotNull(map, "stdDev", profile.getStdDev());
    if (profile.getCorrelations() != null) {
      map.put("correlations", buildCorrelationsList(profile.getCorrelations()));
    }
    if (profile.getHistogram() != null) {
      map.put("histogram", profile.getHistogram());
    }
    if (profile.getKllBytes() != null) {
      map.put("kll", buildKllMap(profile.getKllBytes()));
    }
    if (profile.getApproxPercentiles() != null) {
      map.put("approxPercentiles", toDoubleList(profile.getApproxPercentiles()));
    }
    putMergeable(map, profile);
    return map;
  }

  private Map<String, Object> toCategoricalMap(ColumnProfile profile) {
    Map<String, Object> map = new LinkedHashMap<String, Object>();
    map.put("column", profile.getColumnName());
    map.put("dataType", profile.getDataType());
    map.put("isDataTypeInferred", "false");
    map.put("completeness", profile.getCompleteness());
    map.put("numRecordsNonNull", profile.getNumRecordsNonNull());
    map.put("numRecordsNull", profile.getNumRecordsNull());
    putUniquenessFamily(map, profile);
    if (profile.getHistogram() != null) {
      map.put("histogram", profile.getHistogram());
    }
    putMergeable(map, profile);
    return map;
  }

  /**
   * Emits the uniqueness-family stats, omitting the keys when they were not computed
   * (exactUniqueness disabled) so consumers deserialize them as absent instead of a
   * bogus 0.
   * Divergence from Deequ's always-keys-present shape is deliberate.
   */
  private void putUniquenessFamily(Map<String, Object> map, ColumnProfile profile) {
    if (profile.getDistinctness() != null) {
      map.put("distinctness", profile.getDistinctness());
    }
    if (profile.getEntropy() != null) {
      map.put("entropy", profile.getEntropy());
    }
    if (profile.getUniqueness() != null) {
      map.put("uniqueness", profile.getUniqueness());
    }
    map.put("approximateNumDistinctValues", profile.getApproximateNumDistinctValues());
    if (profile.getExactNumDistinctValues() != null) {
      map.put("exactNumDistinctValues", profile.getExactNumDistinctValues());
    }
  }

  private static void putIfNotNull(Map<String, Object> map, String key, Object value) {
    if (value != null) {
      map.put(key, value);
    }
  }

  private List<Map<String, Object>> buildCorrelationsList(Map<String, Double> correlations) {
    List<Map<String, Object>> list = new ArrayList<Map<String, Object>>(correlations.size());
    for (Map.Entry<String, Double> entry : correlations.entrySet()) {
      Map<String, Object> corr = new LinkedHashMap<String, Object>();
      corr.put("column", entry.getKey());
      corr.put("correlation", entry.getValue());
      list.add(corr);
    }
    return list;
  }

  /**
   * The state {@link ProfileMerger} merges a later profile into: the sketches as base64 and the
   * moments of the non-null values as strings, so that NaN and the infinities survive the JSON
   * round trip (the descriptive statistics DTO drops non-finite numbers).
   */
  private void putMergeable(Map<String, Object> map, ColumnProfile profile) {
    if (profile.getMergeableHll() == null && profile.getMergeableKll() == null) {
      return;
    }
    Map<String, Object> mergeable = new LinkedHashMap<String, Object>();
    mergeable.put("format", ProfileMerger.FORMAT);
    if (profile.getMergeableHll() != null) {
      mergeable.put("hll", Base64.getEncoder().encodeToString(profile.getMergeableHll()));
    }
    if (profile.getMergeableKll() != null) {
      mergeable.put("kll", Base64.getEncoder().encodeToString(profile.getMergeableKll()));
    }
    Map<String, Object> moments = new LinkedHashMap<String, Object>();
    moments.put("n", profile.getNumRecordsNonNull());
    if (profile.getMean() != null) {
      moments.put("sum", Double.toString(profile.getSum()));
      moments.put("mean", Double.toString(profile.getMean()));
      moments.put("m2", Double.toString(profile.getStdDev() * profile.getStdDev() * profile.getNumRecordsNonNull()));
      moments.put("min", Double.toString(profile.getMinimum()));
      moments.put("max", Double.toString(profile.getMaximum()));
    }
    mergeable.put("moments", moments);
    // a full profile starts the count of commits merged into it
    mergeable.put("merges", 0);
    map.put("mergeable", mergeable);
  }

  /**
   * Builds the Phase 1.5 native KLL map.
   *
   * <p>The {@code buckets} field is derived from the sketch CDF using 20 equal-width bin edges
   * matching the numeric histogram, so read-time consumers have a histogram-from-sketch shape
   * without re-merging.
   */
  static Map<String, Object> buildKllMap(byte[] kllBytes) {
    KllDoublesSketch sketch = KllAggregator.heapify(kllBytes);
    Map<String, Object> kll = new LinkedHashMap<String, Object>();
    kll.put("kllFormat", "datasketches-native-v1");
    kll.put("bytes", Base64.getEncoder().encodeToString(kllBytes));
    kll.put("buckets", buildKllBuckets(sketch));
    return kll;
  }

  /**
   * Bins the sketch over its own range and weight rather than the column's.
   *
   * <p>KllAggregator feeds the sketch finite values only, while the profile's maximum goes
   * non-finite as soon as the column holds one NaN or infinity and numRecordsNonNull counts
   * rows the sketch never saw. Reading either from the profile misplaces every bin edge and
   * scales every count by the non-finite fraction; a non-finite bound also collapses the
   * split points, which {@code getCDF} rejects. The sketch's own min/max/N are finite by
   * construction and describe exactly the values it holds.
   *
   * <p>getMinItem/getMaxItem throw on an empty sketch; ColumnProfiler only sets kllBytes
   * for a non-empty one, so this is unreachable with an empty sketch. Likewise, getCDF
   * rejects split points that do not strictly increase; ColumnProfiler.hasUsableBinGrid
   * checks that with the same {@code min + i * binWidth} formula used below, so the two
   * must change together.
   *
   * <p>A sketch holding a single value has a width of 0, so every edge sits on that value.
   * Like the numeric histogram, all its rows go to the first bucket.
   */
  private static List<Map<String, Object>> buildKllBuckets(KllDoublesSketch sketch) {
    double minValue = sketch.getMinItem();
    double maxValue = sketch.getMaxItem();
    long totalRows = sketch.getN();
    int numBuckets = KLL_BUCKETS;
    double binWidth = (maxValue - minValue) / numBuckets;
    double[] cdf = cumulativeFractions(sketch, minValue, binWidth, numBuckets);

    List<Map<String, Object>> buckets = new ArrayList<Map<String, Object>>(numBuckets);
    for (int ii = 0; ii < numBuckets; ii++) {
      double low = minValue + ii * binWidth;
      double high = low + binWidth;
      double fraction = (ii == 0) ? cdf[0] : cdf[ii] - cdf[ii - 1];
      long count = Math.round(fraction * totalRows);
      double ratio = totalRows > 0 ? (double) count / totalRows : 0.0;

      Map<String, Object> bucket = new LinkedHashMap<String, Object>();
      bucket.put("low_value", low);
      bucket.put("high_value", high);
      bucket.put("count", count);
      bucket.put("ratio", ratio);
      buckets.add(bucket);
    }
    return buckets;
  }

  /**
   * Fraction of the sketch's weight at or below each bucket's upper edge.
   *
   * <p>A width of 0 puts every split point on the one value the sketch holds, and getCDF
   * rejects repeated split points, so that case is answered without it.
   */
  private static double[] cumulativeFractions(KllDoublesSketch sketch, double minValue,
      double binWidth, int numBuckets) {
    if (binWidth == 0.0) {
      double[] cdf = new double[numBuckets];
      Arrays.fill(cdf, 1.0);
      return cdf;
    }
    double[] splitPoints = new double[numBuckets - 1];
    for (int ii = 0; ii < numBuckets - 1; ii++) {
      splitPoints[ii] = minValue + (ii + 1) * binWidth;
    }
    return sketch.getCDF(splitPoints);
  }

  private List<Double> toDoubleList(double[] arr) {
    List<Double> list = new ArrayList<Double>(arr.length);
    for (double value : arr) {
      list.add(value);
    }
    return list;
  }
}
