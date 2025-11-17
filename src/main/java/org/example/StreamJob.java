package org.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.RichFlatMapFunction;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.java.tuple.Tuple2;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.datastream.DataStreamSource;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.util.Collector;

import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.connector.kafka.sink.KafkaSink;
import org.apache.flink.connector.kafka.sink.KafkaRecordSerializationSchema;

import org.apache.flink.api.common.typeinfo.TypeHint;
import org.apache.flink.api.common.typeinfo.TypeInformation;

import redis.clients.jedis.Jedis;

/**
 * Simple pipeline:
 * Kafka topic "page_events" (value like "user1,/home")
 * -> Flink: count views per user
 * -> update Redis: user:<userId> -> views = count
 * -> when count is multiple of THRESHOLD, emit alert string
 * -> Kafka topic "user_alerts"
 */
public class StreamJob {

    // Threshold for "high activity" alert
    private static final int THRESHOLD = 10;

    public static void main(String[] args) throws Exception {

        // 1. Flink environment
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();

        // 2. Kafka source (reads from page_events)
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
                .setBootstrapServers("localhost:9092") // <-- THIS
                .setTopics("page_events")
                .setGroupId("flink-page-consumer")
                .setStartingOffsets(OffsetsInitializer.earliest())
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .build();

        DataStreamSource<String> rawStream = env.fromSource(kafkaSource, WatermarkStrategy.noWatermarks(),
                "KafkaSource");

        // 3. Parse incoming messages into (userId, page)
        // Expected format: "userId,page"
        DataStream<Tuple2<String, String>> events = rawStream
                .map(line -> {
                    String[] parts = line.split(",", 2);
                    if (parts.length < 2) {
                        return new Tuple2<>("unknown", line);
                    }
                    return new Tuple2<>(parts[0].trim(), parts[1].trim());
                })
                .returns(TypeInformation.of(new TypeHint<Tuple2<String, String>>() {
                }));

        // 4. Key by userId and apply counting + Redis + alert
        DataStream<String> alerts = events
                .keyBy(event -> event.f0) // key by userId
                .flatMap(new UserActivityCounter("localhost", 6379, THRESHOLD));

        // 5. Kafka sink for alerts
        KafkaSink<String> kafkaSink = KafkaSink.<String>builder()
                .setBootstrapServers("localhost:9092")
                .setRecordSerializer(
                        KafkaRecordSerializationSchema.builder()
                                .setTopic("user_alerts")
                                .setValueSerializationSchema(new SimpleStringSchema())
                                .build())
                .build();

        alerts.sinkTo(kafkaSink).name("KafkaAlertSink");

        // 6. For debugging, also print alerts to console
        alerts.print("ALERT");

        env.execute("Kafka → Flink → Redis → Kafka user activity job");
    }

    /**
     * For each user:
     * - Maintain a running count of events.
     * - Update Redis with the latest count.
     * - Every N events (threshold), emit an alert string.
     */
    public static class UserActivityCounter extends RichFlatMapFunction<Tuple2<String, String>, String> {

        private final String redisHost;
        private final int redisPort;
        private final int threshold;

        // Per-key state: event count per user
        private transient ValueState<Integer> countState;

        // Redis client
        private transient Jedis jedis;

        public UserActivityCounter(String redisHost, int redisPort, int threshold) {
            this.redisHost = redisHost;
            this.redisPort = redisPort;
            this.threshold = threshold;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            // Initialize Flink state
            ValueStateDescriptor<Integer> descriptor = new ValueStateDescriptor<>("userEventCount", Integer.class);
            countState = getRuntimeContext().getState(descriptor);

            // Initialize Redis client
            jedis = new Jedis(redisHost, redisPort);
        }

        @Override
        public void flatMap(Tuple2<String, String> event, Collector<String> out) throws Exception {
            String userId = event.f0;
            String page = event.f1;

            // Get current count (default 0)
            Integer currentCount = countState.value();
            if (currentCount == null) {
                currentCount = 0;
            }

            // Increment count
            currentCount += 1;
            countState.update(currentCount);

            // Update Redis: key user:<userId>, field "views"
            String redisKey = "user:" + userId;
            jedis.hset(redisKey, "views", String.valueOf(currentCount));
            jedis.hset(redisKey, "lastPage", page);

            // If count hits a multiple of threshold, emit an alert
            // if (currentCount % threshold == 0) {
            String alert = String.format(
                    "HIGH_ACTIVITY user=%s views=%d lastPage=%s",
                    userId, currentCount, page);
            out.collect(alert);
            // }
        }

        @Override
        public void close() throws Exception {
            if (jedis != null) {
                jedis.close();
            }
        }
    }
}
