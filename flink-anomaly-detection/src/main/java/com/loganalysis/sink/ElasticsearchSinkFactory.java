package com.loganalysis.sink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.loganalysis.model.AnomalyResult;
import org.apache.flink.api.common.functions.RuntimeContext;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.connector.elasticsearch.sink.Elasticsearch7SinkBuilder;
import org.apache.flink.connector.elasticsearch.sink.RequestIndexer;
import org.apache.flink.runtime.state.FunctionInitializationContext;
import org.apache.flink.runtime.state.FunctionSnapshotContext;
import org.apache.flink.streaming.api.checkpoint.CheckpointedFunction;
import org.apache.flink.streaming.api.functions.sink.SinkFunction;
import org.apache.http.HttpHost;
import org.apache.http.auth.AuthScope;
import org.apache.http.auth.UsernamePasswordCredentials;
import org.apache.http.client.CredentialsProvider;
import org.apache.http.impl.client.BasicCredentialsProvider;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.index.IndexRequest;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.client.core.MainResponse;
import org.elasticsearch.xcontent.XContentType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;
import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

public class ElasticsearchSinkFactory {
    private static final Logger LOG = LoggerFactory.getLogger(ElasticsearchSinkFactory.class);
    private static final ObjectMapper objectMapper = new ObjectMapper();

    static {
        objectMapper.registerModule(new JavaTimeModule());
        objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    public static org.apache.flink.connector.elasticsearch.sink.ElasticsearchSink<AnomalyResult> createSink(
            List<HttpHost> httpHosts, String indexName) {

        return new Elasticsearch7SinkBuilder<AnomalyResult>()
                .setHosts(httpHosts.toArray(new HttpHost[0]))
                .setEmitter((AnomalyResult result, RuntimeContext context, RequestIndexer indexer) -> {
                    indexer.add(createUpsertRequest(result, indexName));
                })
                .setBulkFlushMaxActions(100)
                .setBulkFlushInterval(1000)
                .setBulkFlushMaxSizeMb(5)
                .setConnectionUsername(null)
                .setConnectionPassword(null)
                .build();
    }

    private static IndexRequest createUpsertRequest(AnomalyResult result, String indexName) {
        try {
            Map<String, Object> jsonMap = convertToMap(result);
            String json = objectMapper.writeValueAsString(jsonMap);
            
            return new IndexRequest(indexName)
                    .id(result.getId())
                    .source(json, XContentType.JSON);
        } catch (Exception e) {
            LOG.error("Failed to create index request: {}", e.getMessage());
            return new IndexRequest(indexName)
                    .source("error", "serialization_failed");
        }
    }

    public static class IdempotentElasticsearchSink implements SinkFunction<AnomalyResult>, 
            CheckpointedFunction, Serializable {
        private static final long serialVersionUID = 1L;
        
        private final List<HttpHost> httpHosts;
        private final String indexName;
        private final int bulkSize;
        private final long bulkIntervalMs;
        @Nullable
        private final String username;
        @Nullable
        private final String password;
        
        private transient RestHighLevelClient client;
        private transient List<AnomalyResult> pendingResults;
        private transient long lastFlushTime;
        private transient Map<String, Boolean> processedIds;
        private transient AtomicLong totalProcessedCount;
        
        private transient ListState<AnomalyResult> checkpointedState;
        private transient volatile boolean isClosed;

        public IdempotentElasticsearchSink(List<HttpHost> httpHosts, String indexName) {
            this(httpHosts, indexName, 100, 1000, null, null);
        }

        public IdempotentElasticsearchSink(List<HttpHost> httpHosts, String indexName, 
                                           int bulkSize, long bulkIntervalMs,
                                           @Nullable String username, @Nullable String password) {
            this.httpHosts = httpHosts;
            this.indexName = indexName;
            this.bulkSize = bulkSize;
            this.bulkIntervalMs = bulkIntervalMs;
            this.username = username;
            this.password = password;
        }

        @Override
        public void open(Configuration parameters) throws Exception {
            client = createClient();
            pendingResults = new ArrayList<>();
            lastFlushTime = System.currentTimeMillis();
            processedIds = new ConcurrentHashMap<>();
            totalProcessedCount = new AtomicLong(0);
            isClosed = false;
            
            verifyConnection();
            ensureIndexExists();
            
            LOG.info("IdempotentElasticsearchSink opened, index: {}, bulkSize: {}", indexName, bulkSize);
        }

        private RestHighLevelClient createClient() {
            RestClient.Builder builder = RestClient.builder(httpHosts.toArray(new HttpHost[0]));
            
            if (username != null && password != null) {
                CredentialsProvider credentialsProvider = new BasicCredentialsProvider();
                credentialsProvider.setCredentials(AuthScope.ANY,
                        new UsernamePasswordCredentials(username, password));
                builder.setHttpClientConfigCallback(httpClientBuilder -> 
                        httpClientBuilder.setDefaultCredentialsProvider(credentialsProvider));
            }
            
            return new RestHighLevelClient(builder);
        }

        private void verifyConnection() throws IOException {
            MainResponse response = client.info(RequestOptions.DEFAULT);
            LOG.info("Connected to Elasticsearch cluster: {}, version: {}", 
                    response.getClusterName(), response.getVersion().getNumber());
        }

        private void ensureIndexExists() throws IOException {
            org.elasticsearch.client.indices.GetIndexRequest getIndexRequest = 
                    new org.elasticsearch.client.indices.GetIndexRequest(indexName);
            
            if (!client.indices().exists(getIndexRequest, RequestOptions.DEFAULT)) {
                LOG.info("Index {} does not exist, creating...", indexName);
                createIndex();
            }
        }

        private void createIndex() throws IOException {
            Map<String, Object> settings = new HashMap<>();
            settings.put("number_of_shards", 3);
            settings.put("number_of_replicas", 1);
            settings.put("refresh_interval", "5s");

            Map<String, Object> properties = new HashMap<>();
            properties.put("id", Map.of("type", "keyword"));
            properties.put("detectionTime", Map.of("type", "date"));
            properties.put("windowStart", Map.of("type", "date"));
            properties.put("windowEnd", Map.of("type", "date"));
            properties.put("isAnomaly", Map.of("type", "boolean"));
            properties.put("anomalyScore", Map.of("type", "float"));
            properties.put("threshold", Map.of("type", "float"));
            properties.put("anomalyType", Map.of("type", "keyword"));
            properties.put("description", Map.of("type", "text"));
            properties.put("totalRequests", Map.of("type", "long"));
            properties.put("error404Count", Map.of("type", "long"));
            properties.put("error5xxCount", Map.of("type", "long"));
            properties.put("error404Rate", Map.of("type", "float"));
            properties.put("error5xxRate", Map.of("type", "float"));
            properties.put("avgResponseTime", Map.of("type", "float"));
            properties.put("requestRate", Map.of("type", "float"));
            properties.put("severity", Map.of("type", "keyword"));

            Map<String, Object> mapping = Map.of("properties", properties);
            Map<String, Object> source = Map.of(
                    "settings", settings,
                    "mappings", mapping
            );

            org.elasticsearch.client.indices.CreateIndexRequest createIndexRequest = 
                    new org.elasticsearch.client.indices.CreateIndexRequest(indexName).source(source);
            
            client.indices().create(createIndexRequest, RequestOptions.DEFAULT);
            LOG.info("Index {} created successfully", indexName);
        }

        @Override
        public void invoke(AnomalyResult value, Context context) throws Exception {
            if (isClosed) {
                throw new IllegalStateException("Sink is closed");
            }
            
            String id = value.getId();
            if (processedIds.containsKey(id)) {
                LOG.debug("Skipping duplicate record: {}", id);
                return;
            }
            
            synchronized (this) {
                pendingResults.add(value);
                processedIds.put(id, true);
                
                long currentTime = System.currentTimeMillis();
                if (pendingResults.size() >= bulkSize || 
                    (currentTime - lastFlushTime) >= bulkIntervalMs) {
                    flush();
                }
            }
        }

        private synchronized void flush() throws IOException {
            if (pendingResults.isEmpty()) {
                return;
            }

            BulkRequest bulkRequest = new BulkRequest();
            
            for (AnomalyResult result : pendingResults) {
                try {
                    Map<String, Object> jsonMap = convertToMap(result);
                    String json = objectMapper.writeValueAsString(jsonMap);
                    
                    UpdateRequest updateRequest = new UpdateRequest(indexName, result.getId())
                            .doc(json, XContentType.JSON)
                            .docAsUpsert(true)
                            .retryOnConflict(3);
                    
                    bulkRequest.add(updateRequest);
                } catch (Exception e) {
                    LOG.error("Failed to process result for id {}: {}", result.getId(), e.getMessage());
                }
            }

            if (bulkRequest.numberOfActions() > 0) {
                BulkResponse bulkResponse = client.bulk(bulkRequest, RequestOptions.DEFAULT);
                
                if (bulkResponse.hasFailures()) {
                    LOG.error("Bulk write had failures: {}", bulkResponse.buildFailureMessage());
                } else {
                    LOG.debug("Successfully wrote {} records to Elasticsearch", 
                            bulkResponse.getItems().length);
                    totalProcessedCount.addAndGet(bulkResponse.getItems().length);
                }
            }

            pendingResults.clear();
            lastFlushTime = System.currentTimeMillis();
            
            if (processedIds.size() > 100000) {
                processedIds.clear();
                LOG.debug("Cleared processed IDs cache");
            }
        }

        @Override
        public void snapshotState(FunctionSnapshotContext context) throws Exception {
            LOG.debug("Snapshotting state for checkpoint {}", context.getCheckpointId());
            
            checkpointedState.clear();
            synchronized (this) {
                flush();
                for (AnomalyResult result : pendingResults) {
                    checkpointedState.add(result);
                }
            }
        }

        @Override
        public void initializeState(FunctionInitializationContext context) throws Exception {
            LOG.info("Initializing state from checkpoint");
            
            ListStateDescriptor<AnomalyResult> descriptor =
                    new ListStateDescriptor<>("pending-results", AnomalyResult.class);
            
            checkpointedState = context.getOperatorStateStore().getListState(descriptor);
            
            if (context.isRestored()) {
                int restoredCount = 0;
                for (AnomalyResult result : checkpointedState.get()) {
                    if (result.getId() != null && !processedIds.containsKey(result.getId())) {
                        pendingResults.add(result);
                        processedIds.put(result.getId(), true);
                        restoredCount++;
                    }
                }
                LOG.info("Restored {} pending results from checkpoint", restoredCount);
            }
        }

        @Override
        public void finish() throws Exception {
            SinkFunction.super.finish();
            flush();
        }

        @Override
        public void close() throws Exception {
            isClosed = true;
            
            try {
                flush();
            } catch (Exception e) {
                LOG.warn("Error during final flush: {}", e.getMessage());
            }
            
            if (client != null) {
                client.close();
                client = null;
            }
            
            LOG.info("IdempotentElasticsearchSink closed, total processed records: {}", 
                    totalProcessedCount.get());
        }
    }

    private static Map<String, Object> convertToMap(AnomalyResult result) {
        Map<String, Object> map = new HashMap<>();
        map.put("id", result.getId());
        map.put("detectionTime", result.getDetectionTime() != null ? result.getDetectionTime().toString() : null);
        map.put("windowStart", result.getWindowStart() != null ? result.getWindowStart().toString() : null);
        map.put("windowEnd", result.getWindowEnd() != null ? result.getWindowEnd().toString() : null);
        map.put("isAnomaly", result.isAnomaly());
        map.put("anomalyScore", result.getAnomalyScore());
        map.put("threshold", result.getThreshold());
        map.put("anomalyType", result.getAnomalyType());
        map.put("description", result.getDescription());
        map.put("totalRequests", result.getTotalRequests());
        map.put("error404Count", result.getError404Count());
        map.put("error5xxCount", result.getError5xxCount());
        map.put("error404Rate", result.getError404Rate());
        map.put("error5xxRate", result.getError5xxRate());
        map.put("avgResponseTime", result.getAvgResponseTime());
        map.put("requestRate", result.getRequestRate());
        map.put("severity", result.getSeverity());
        
        if (result.getMetrics() != null) {
            map.putAll(result.getMetrics());
        }
        
        return map;
    }
}
