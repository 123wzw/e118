package com.loganalysis;

import com.loganalysis.functions.AnomalyDetectionProcessFunction;
import com.loganalysis.functions.LogWindowAggregator;
import com.loganalysis.functions.RootCauseAnalysisCoProcessFunction;
import com.loganalysis.model.AnomalyResult;
import com.loganalysis.model.LogEntry;
import com.loganalysis.model.LogWindowMetrics;
import com.loganalysis.model.NginxLog;
import com.loganalysis.model.graph.RootCauseResult;
import com.loganalysis.parser.GenericLogParser;
import com.loganalysis.parser.NginxLogParser;
import com.loganalysis.sink.ElasticsearchSinkFactory;
import com.loganalysis.sink.Neo4jSink;
import com.loganalysis.sink.RootCauseElasticsearchSink;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.CheckpointConfig;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.http.HttpHost;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;

public class AnomalyDetectionJob {
    private static final Logger LOG = LoggerFactory.getLogger(AnomalyDetectionJob.class);

    private static final String KAFKA_NGINX_TOPIC = "nginx-logs";
    private static final String KAFKA_APP_TOPIC = "app-logs";
    private static final String KAFKA_BOOTSTRAP_SERVERS = "localhost:9092";
    private static final String ES_INDEX = "anomaly-results";
    private static final String ES_RCA_INDEX = "root-cause-results";
    private static final String ES_HOST = "localhost";
    private static final int ES_PORT = 9200;
    private static final String NEO4J_URI = "bolt://localhost:7687";
    private static final String NEO4J_USERNAME = "neo4j";
    private static final String NEO4J_PASSWORD = "neo4j123";

    public static void main(String[] args) throws Exception {
        StreamExecutionEnvironment env;
        
        if (args.length > 0 && "local".equals(args[0])) {
            Configuration conf = new Configuration();
            conf.setString("rest.address", "localhost");
            conf.setInteger("rest.port", 8081);
            env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);
        } else {
            env = StreamExecutionEnvironment.getExecutionEnvironment();
        }

        env.enableCheckpointing(60000, CheckpointingMode.EXACTLY_ONCE);
        
        CheckpointConfig checkpointConfig = env.getCheckpointConfig();
        checkpointConfig.setCheckpointTimeout(300000);
        checkpointConfig.setMinPauseBetweenCheckpoints(30000);
        checkpointConfig.setMaxConcurrentCheckpoints(1);
        checkpointConfig.setTolerableCheckpointFailureNumber(3);
        checkpointConfig.enableExternalizedCheckpoints(
                CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        checkpointConfig.enableUnalignedCheckpoints(true);
        
        env.setRestartStrategy(RestartStrategies.failureRateRestart(
                3,
                Time.minutes(5),
                Time.seconds(10)
        ));

        String kafkaBootstrap = System.getenv().getOrDefault("KAFKA_BOOTSTRAP_SERVERS", KAFKA_BOOTSTRAP_SERVERS);
        String esHost = System.getenv().getOrDefault("ES_HOST", ES_HOST);
        int esPort = Integer.parseInt(System.getenv().getOrDefault("ES_PORT", String.valueOf(ES_PORT)));
        String esIndex = System.getenv().getOrDefault("ES_INDEX", ES_INDEX);
        String esRcaIndex = System.getenv().getOrDefault("ES_RCA_INDEX", ES_RCA_INDEX);
        String neo4jUri = System.getenv().getOrDefault("NEO4J_URI", NEO4J_URI);
        String neo4jUsername = System.getenv().getOrDefault("NEO4J_USERNAME", NEO4J_USERNAME);
        String neo4jPassword = System.getenv().getOrDefault("NEO4J_PASSWORD", NEO4J_PASSWORD);

        LOG.info("Starting Anomaly Detection Job with Root Cause Analysis:");
        LOG.info("  Kafka Bootstrap: {}", kafkaBootstrap);
        LOG.info("  Elasticsearch: {}:{}/{}", esHost, esPort, esIndex);
        LOG.info("  Neo4j: {}", neo4jUri);

        KafkaSource<String> nginxSource = createKafkaSource(kafkaBootstrap, KAFKA_NGINX_TOPIC, "nginx-consumer");
        KafkaSource<String> appSource = createKafkaSource(kafkaBootstrap, KAFKA_APP_TOPIC, "app-consumer");

        DataStream<String> nginxStream = env.fromSource(
                nginxSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka Nginx Source"
        ).uid("kafka-nginx-source");

        DataStream<String> appStream = env.fromSource(
                appSource,
                WatermarkStrategy.noWatermarks(),
                "Kafka App Source"
        ).uid("kafka-app-source");

        NginxLogParser nginxLogParser = new NginxLogParser();
        GenericLogParser genericLogParser = new GenericLogParser();
        
        SingleOutputStreamOperator<NginxLog> parsedNginxLogs = nginxStream
                .map(nginxLogParser::parse)
                .uid("parse-nginx-logs")
                .filter(log -> log != null)
                .uid("filter-valid-nginx-logs")
                .name("Parse Nginx Logs");

        SingleOutputStreamOperator<NginxLog> logsWithWatermarks = parsedNginxLogs
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<NginxLog>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                                .withIdleness(Duration.ofMinutes(1))
                                .withTimestampAssigner((event, timestamp) -> 
                                        event.getTimestamp() != null ? event.getTimestamp().toEpochMilli() : Instant.now().toEpochMilli())
                )
                .uid("assign-timestamps")
                .name("Assign Timestamps");

        SingleOutputStreamOperator<LogWindowMetrics> windowedMetrics = logsWithWatermarks
                .keyBy(log -> "global")
                .window(TumblingEventTimeWindows.of(org.apache.flink.streaming.api.windowing.time.Time.minutes(1)))
                .aggregate(new LogWindowAggregator(), 
                    (window, aggregates, out) -> {
                        LogWindowMetrics metrics = aggregates.iterator().next();
                        metrics.setWindowStart(Instant.ofEpochMilli(window.getStart()));
                        metrics.setWindowEnd(Instant.ofEpochMilli(window.getEnd()));
                        out.collect(metrics);
                    })
                .uid("window-aggregation")
                .name("Window Aggregation");

        SingleOutputStreamOperator<AnomalyResult> anomalyResults = windowedMetrics
                .keyBy(metrics -> "global")
                .process(new AnomalyDetectionProcessFunction(100, 256, 0.05, 50))
                .uid("anomaly-detection-process")
                .name("Anomaly Detection");

        anomalyResults
                .filter(AnomalyResult::isAnomaly)
                .uid("filter-anomalies")
                .printToErr()
                .name("Print Anomalies");

        anomalyResults.addSink(
                new ElasticsearchSinkFactory.IdempotentElasticsearchSink(
                        Collections.singletonList(new HttpHost(esHost, esPort, "http")),
                        esIndex,
                        100,
                        1000,
                        null,
                        null
                )
        ).uid("elasticsearch-sink")
         .name("Elasticsearch Sink")
         .setParallelism(1);

        SingleOutputStreamOperator<LogEntry> parsedAppLogs = appStream
                .map(log -> genericLogParser.parse(log, "app"))
                .uid("parse-app-logs")
                .filter(log -> log != null)
                .uid("filter-valid-app-logs")
                .name("Parse App Logs");

        SingleOutputStreamOperator<LogEntry> appLogsWithWatermarks = parsedAppLogs
                .assignTimestampsAndWatermarks(
                        WatermarkStrategy.<LogEntry>forBoundedOutOfOrderness(Duration.ofSeconds(30))
                                .withIdleness(Duration.ofMinutes(1))
                                .withTimestampAssigner((event, timestamp) -> 
                                        event.getTimestamp() != null ? event.getTimestamp().toEpochMilli() : Instant.now().toEpochMilli())
                )
                .uid("assign-app-timestamps")
                .name("Assign App Log Timestamps");

        SingleOutputStreamOperator<RootCauseResult> rootCauseResults = anomalyResults
                .keyBy(anomaly -> "global")
                .connect(appLogsWithWatermarks.keyBy(log -> "global"))
                .process(new RootCauseAnalysisCoProcessFunction())
                .uid("root-cause-analysis")
                .name("Root Cause Analysis");

        rootCauseResults.print().name("Print Root Cause Results");

        rootCauseResults.addSink(
                new RootCauseElasticsearchSink(
                        Collections.singletonList(new RootCauseElasticsearchSink.HttpHost(esHost, esPort, "http")),
                        esRcaIndex,
                        50,
                        5000,
                        null,
                        null
                )
        ).uid("elasticsearch-rca-sink")
         .name("Elasticsearch RCA Sink")
         .setParallelism(1);

        rootCauseResults.addSink(
                new Neo4jSink(neo4jUri, neo4jUsername, neo4jPassword, 20, 5000)
        ).uid("neo4j-sink")
         .name("Neo4j Graph Sink")
         .setParallelism(1);

        LOG.info("Job configured successfully, starting execution...");
        env.execute("Nginx Log Anomaly Detection with Root Cause Analysis");
    }

    private static KafkaSource<String> createKafkaSource(String bootstrapServers, String topic, String groupIdSuffix) {
        return KafkaSource.<String>builder()
                .setBootstrapServers(bootstrapServers)
                .setTopics(Collections.singletonList(topic))
                .setGroupId("flink-anomaly-detection-" + groupIdSuffix)
                .setStartingOffsets(OffsetsInitializer.committedOffsets(
                        org.apache.kafka.clients.consumer.OffsetResetStrategy.LATEST))
                .setValueOnlyDeserializer(new SimpleStringSchema())
                .setProperty("enable.auto.commit", "false")
                .setProperty("auto.offset.reset", "latest")
                .setProperty("fetch.min.bytes", "1024")
                .setProperty("fetch.max.wait.ms", "500")
                .build();
    }
}
