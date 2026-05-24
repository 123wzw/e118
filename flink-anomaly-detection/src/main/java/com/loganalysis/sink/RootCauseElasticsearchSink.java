package com.loganalysis.sink;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.loganalysis.model.graph.RootCauseResult;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.elasticsearch.action.bulk.BulkRequest;
import org.elasticsearch.action.bulk.BulkResponse;
import org.elasticsearch.action.update.UpdateRequest;
import org.elasticsearch.client.RequestOptions;
import org.elasticsearch.client.RestClient;
import org.elasticsearch.client.RestHighLevelClient;
import org.elasticsearch.xcontent.XContentType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class RootCauseElasticsearchSink extends RichSinkFunction<RootCauseResult> implements Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(RootCauseElasticsearchSink.class);
    private static final long serialVersionUID = 1L;
    private static final ObjectMapper objectMapper = new ObjectMapper();

    static {
        objectMapper.registerModule(new JavaTimeModule());
        objectMapper.disable(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS);
    }

    private final List<HttpHost> httpHosts;
    private final String indexName;
    private final int bulkSize;
    private final long bulkIntervalMs;
    @Nullable
    private final String username;
    @Nullable
    private final String password;

    private transient RestHighLevelClient client;
    private transient List<RootCauseResult> pendingResults;
    private transient long lastFlushTime;

    public RootCauseElasticsearchSink(List<HttpHost> httpHosts, String indexName,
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
        RestClient.Builder builder = RestClient.builder(
                httpHosts.stream().map(h -> 
                        new org.apache.http.HttpHost(h.getHostName(), h.getPort(), h.getScheme()))
                        .toArray(org.apache.http.HttpHost[]::new)
        );

        if (username != null && password != null) {
            final org.apache.http.auth.CredentialsProvider credentialsProvider = 
                    new org.apache.http.impl.client.BasicCredentialsProvider();
            credentialsProvider.setCredentials(
                    org.apache.http.auth.AuthScope.ANY,
                    new org.apache.http.auth.UsernamePasswordCredentials(username, password)
            );
            builder.setHttpClientConfigCallback(httpClientBuilder -> 
                    httpClientBuilder.setDefaultCredentialsProvider(credentialsProvider));
        }

        client = new RestHighLevelClient(builder);
        pendingResults = new ArrayList<>();
        lastFlushTime = System.currentTimeMillis();

        ensureIndexExists();

        LOG.info("RootCauseElasticsearchSink opened, index: {}", indexName);
    }

    private void ensureIndexExists() throws Exception {
        org.elasticsearch.client.indices.GetIndexRequest getIndexRequest = 
                new org.elasticsearch.client.indices.GetIndexRequest(indexName);
        
        if (!client.indices().exists(getIndexRequest, RequestOptions.DEFAULT)) {
            LOG.info("Index {} does not exist, creating...", indexName);
            createIndex();
        }
    }

    private void createIndex() throws Exception {
        Map<String, Object> settings = new HashMap<>();
        settings.put("number_of_shards", 3);
        settings.put("number_of_replicas", 1);

        Map<String, Object> properties = new HashMap<>();
        properties.put("anomalyId", Map.of("type", "keyword"));
        properties.put("detectionTime", Map.of("type", "date"));
        properties.put("windowStart", Map.of("type", "date"));
        properties.put("windowEnd", Map.of("type", "date"));
        properties.put("anomalyType", Map.of("type", "keyword"));
        properties.put("anomalyScore", Map.of("type", "float"));
        properties.put("analysisSummary", Map.of("type", "text"));
        properties.put("recommendedAction", Map.of("type", "text"));
        properties.put("nodes", Map.of("type", "object"));
        properties.put("relationships", Map.of("type", "object"));
        properties.put("potentialRootCauses", Map.of("type", "nested"));

        Map<String, Object> mapping = Map.of("properties", properties);
        Map<String, Object> source = Map.of("settings", settings, "mappings", mapping);

        org.elasticsearch.client.indices.CreateIndexRequest createIndexRequest = 
                new org.elasticsearch.client.indices.CreateIndexRequest(indexName).source(source);
        
        client.indices().create(createIndexRequest, RequestOptions.DEFAULT);
        LOG.info("Index {} created successfully", indexName);
    }

    @Override
    public void invoke(RootCauseResult value, Context context) throws Exception {
        pendingResults.add(value);
        
        long currentTime = System.currentTimeMillis();
        if (pendingResults.size() >= bulkSize || (currentTime - lastFlushTime) >= bulkIntervalMs) {
            flush();
        }
    }

    private void flush() throws Exception {
        if (pendingResults.isEmpty()) {
            return;
        }

        BulkRequest bulkRequest = new BulkRequest();
        
        for (RootCauseResult result : pendingResults) {
            try {
                String json = objectMapper.writeValueAsString(convertToMap(result));
                
                UpdateRequest updateRequest = new UpdateRequest(indexName, result.getAnomalyId())
                        .doc(json, XContentType.JSON)
                        .docAsUpsert(true)
                        .retryOnConflict(3);
                
                bulkRequest.add(updateRequest);
            } catch (Exception e) {
                LOG.error("Failed to process root cause result: {}", e.getMessage());
            }
        }

        if (bulkRequest.numberOfActions() > 0) {
            BulkResponse bulkResponse = client.bulk(bulkRequest, RequestOptions.DEFAULT);
            
            if (bulkResponse.hasFailures()) {
                LOG.error("Bulk write had failures: {}", bulkResponse.buildFailureMessage());
            } else {
                LOG.debug("Successfully wrote {} root cause results to Elasticsearch", 
                        bulkResponse.getItems().length);
            }
        }

        pendingResults.clear();
        lastFlushTime = System.currentTimeMillis();
    }

    private Map<String, Object> convertToMap(RootCauseResult rca) {
        Map<String, Object> map = new HashMap<>();
        map.put("anomalyId", rca.getAnomalyId());
        map.put("detectionTime", rca.getDetectionTime() != null ? rca.getDetectionTime().toString() : null);
        map.put("windowStart", rca.getWindowStart() != null ? rca.getWindowStart().toString() : null);
        map.put("windowEnd", rca.getWindowEnd() != null ? rca.getWindowEnd().toString() : null);
        map.put("anomalyType", rca.getAnomalyType());
        map.put("anomalyDescription", rca.getAnomalyDescription());
        map.put("anomalyScore", rca.getAnomalyScore());
        map.put("analysisSummary", rca.getAnalysisSummary());
        map.put("recommendedAction", rca.getRecommendedAction());
        map.put("nodeCount", rca.getNodes() != null ? rca.getNodes().size() : 0);
        map.put("relationshipCount", rca.getRelationships() != null ? rca.getRelationships().size() : 0);
        map.put("rootCauseCount", rca.getPotentialRootCauses() != null ? rca.getPotentialRootCauses().size() : 0);
        
        if (rca.getSortedRootCauses() != null && !rca.getSortedRootCauses().isEmpty()) {
            RootCauseResult.CandidateRootCause topCause = rca.getSortedRootCauses().get(0);
            map.put("topRootCause", topCause.getNodeName());
            map.put("topRootCauseConfidence", topCause.getConfidence());
            map.put("topRootCauseSeverity", topCause.getSeverity());
        }
        
        return map;
    }

    @Override
    public void close() throws Exception {
        flush();
        
        if (client != null) {
            client.close();
            client = null;
        }
        
        LOG.info("RootCauseElasticsearchSink closed");
    }

    public static class HttpHost implements Serializable {
        private final String hostName;
        private final int port;
        private final String scheme;

        public HttpHost(String hostName, int port, String scheme) {
            this.hostName = hostName;
            this.port = port;
            this.scheme = scheme;
        }

        public String getHostName() { return hostName; }
        public int getPort() { return port; }
        public String getScheme() { return scheme; }
    }
}
