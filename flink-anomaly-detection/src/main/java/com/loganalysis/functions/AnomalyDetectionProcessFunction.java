package com.loganalysis.functions;

import com.loganalysis.ml.IsolationForest;
import com.loganalysis.model.AnomalyResult;
import com.loganalysis.model.LogWindowMetrics;
import org.apache.flink.api.common.state.ListState;
import org.apache.flink.api.common.state.ListStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.CheckpointListener;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Base64;

public class AnomalyDetectionProcessFunction extends KeyedProcessFunction<String, LogWindowMetrics, AnomalyResult> 
        implements CheckpointListener, Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(AnomalyDetectionProcessFunction.class);
    private static final long serialVersionUID = 1L;
    
    private transient ValueState<IsolationForest> modelState;
    private transient ListState<double[]> historicalDataState;
    private transient ValueState<Long> windowCountState;
    private transient ValueState<Long> lastProcessedWindowEndState;
    
    private final int numTrees;
    private final int maxSamples;
    private final double contamination;
    private final int retrainInterval;
    private final int maxHistoricalSamples;
    
    private transient long windowCount;
    private transient long lastProcessedWindowEnd;
    private transient MessageDigest md5Digest;

    public AnomalyDetectionProcessFunction(int numTrees, int maxSamples, double contamination, int retrainInterval) {
        this.numTrees = numTrees;
        this.maxSamples = maxSamples;
        this.contamination = contamination;
        this.retrainInterval = retrainInterval;
        this.maxHistoricalSamples = 1000;
        this.windowCount = 0;
        this.lastProcessedWindowEnd = 0;
    }

    @Override
    public void open(Configuration parameters) throws Exception {
        modelState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("isolationForest", IsolationForest.class));
        
        historicalDataState = getRuntimeContext().getListState(
                new ListStateDescriptor<>("historicalData", double[].class));
        
        windowCountState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("windowCount", Long.class));
        
        lastProcessedWindowEndState = getRuntimeContext().getState(
                new ValueStateDescriptor<>("lastProcessedWindowEnd", Long.class));
        
        try {
            md5Digest = MessageDigest.getInstance("MD5");
        } catch (NoSuchAlgorithmException e) {
            throw new RuntimeException("MD5 algorithm not available", e);
        }
        
        restoreState();
    }
    
    private void restoreState() throws Exception {
        Long savedWindowCount = windowCountState.value();
        if (savedWindowCount != null) {
            this.windowCount = savedWindowCount;
            LOG.info("Restored windowCount from state: {}", windowCount);
        } else {
            this.windowCount = 0;
        }
        
        Long savedLastWindowEnd = lastProcessedWindowEndState.value();
        if (savedLastWindowEnd != null) {
            this.lastProcessedWindowEnd = savedLastWindowEnd;
            LOG.info("Restored lastProcessedWindowEnd from state: {}", lastProcessedWindowEnd);
        } else {
            this.lastProcessedWindowEnd = 0;
        }
        
        IsolationForest savedModel = modelState.value();
        if (savedModel != null) {
            LOG.info("Restored Isolation Forest model from state");
        }
    }

    @Override
    public void processElement(LogWindowMetrics metrics, Context ctx, Collector<AnomalyResult> out) throws Exception {
        long windowEndTime = metrics.getWindowEnd() != null ? metrics.getWindowEnd().toEpochMilli() : 0;
        
        if (windowEndTime <= lastProcessedWindowEnd) {
            LOG.debug("Skipping duplicate window: windowEnd={}, lastProcessed={}", 
                    windowEndTime, lastProcessedWindowEnd);
            return;
        }
        
        IsolationForest model = modelState.value();
        double[] featureVector = metrics.toFeatureVector();
        
        if (model == null) {
            model = new IsolationForest(numTrees, maxSamples, contamination);
            LOG.info("Initialized new Isolation Forest model");
        }
        
        historicalDataState.add(featureVector);
        windowCount++;
        
        pruneHistoricalData();
        
        if (windowCount % retrainInterval == 0 || windowCount <= maxSamples) {
            List<double[]> historicalData = new ArrayList<>();
            for (double[] data : historicalDataState.get()) {
                historicalData.add(data);
            }
            
            if (historicalData.size() >= 10) {
                double[][] dataArray = historicalData.toArray(new double[0][]);
                model.fit(dataArray);
                modelState.update(model);
                LOG.info("Retrained Isolation Forest model with {} samples, windowCount={}", 
                        historicalData.size(), windowCount);
            }
        }
        
        double anomalyScore = model.anomalyScore(featureVector);
        boolean isAnomaly = model.isAnomaly(featureVector);
        
        String anomalyType = determineAnomalyType(metrics, anomalyScore);
        String severity = determineSeverity(anomalyScore);
        String description = generateDescription(metrics, anomalyType, anomalyScore);
        
        String deterministicId = generateDeterministicId(metrics);
        
        AnomalyResult result = AnomalyResult.builder()
                .id(deterministicId)
                .detectionTime(Instant.now())
                .windowStart(metrics.getWindowStart())
                .windowEnd(metrics.getWindowEnd())
                .isAnomaly(isAnomaly)
                .anomalyScore(anomalyScore)
                .threshold(model.getThreshold())
                .anomalyType(anomalyType)
                .description(description)
                .totalRequests(metrics.getTotalRequests())
                .error404Count(metrics.getError404Count())
                .error5xxCount(metrics.getError5xxCount())
                .error404Rate(metrics.getError404Rate())
                .error5xxRate(metrics.getError5xxRate())
                .avgResponseTime(metrics.getAvgResponseTime())
                .requestRate(calculateRequestRate(metrics))
                .metrics(buildMetricsMap(metrics))
                .severity(severity)
                .build();
        
        out.collect(result);
        
        lastProcessedWindowEnd = windowEndTime;
        windowCountState.update(windowCount);
        lastProcessedWindowEndState.update(lastProcessedWindowEnd);
        
        if (isAnomaly) {
            LOG.warn("Anomaly detected! ID: {}, Score: {}, Type: {}, 404 rate: {}", 
                    deterministicId, anomalyScore, anomalyType, metrics.getError404Rate());
        }
    }
    
    private String generateDeterministicId(LogWindowMetrics metrics) {
        String windowKey = String.format("anomaly-%d-%d-%d",
                metrics.getWindowStart() != null ? metrics.getWindowStart().toEpochMilli() : 0,
                metrics.getWindowEnd() != null ? metrics.getWindowEnd().toEpochMilli() : 0,
                metrics.getTotalRequests());
        
        byte[] hash = md5Digest.digest(windowKey.getBytes(StandardCharsets.UTF_8));
        return Base64.getUrlEncoder().withoutPadding().encodeToString(hash);
    }
    
    private void pruneHistoricalData() throws Exception {
        List<double[]> allData = new ArrayList<>();
        for (double[] data : historicalDataState.get()) {
            allData.add(data);
        }
        
        if (allData.size() > maxHistoricalSamples) {
            List<double[]> prunedData = allData.subList(allData.size() - maxHistoricalSamples, allData.size());
            historicalDataState.clear();
            for (double[] data : prunedData) {
                historicalDataState.add(data);
            }
            LOG.debug("Pruned historical data from {} to {}", allData.size(), prunedData.size());
        }
    }
    
    @Override
    public void notifyCheckpointComplete(long checkpointId) {
        LOG.debug("Checkpoint {} completed successfully", checkpointId);
    }
    
    @Override
    public void notifyCheckpointAborted(long checkpointId) {
        LOG.warn("Checkpoint {} aborted", checkpointId);
    }

    private String determineAnomalyType(LogWindowMetrics metrics, double score) {
        double error404Rate = metrics.getError404Rate();
        double error5xxRate = metrics.getError5xxRate();
        double avgResponseTime = metrics.getAvgResponseTime();
        
        if (error404Rate > 0.3) {
            return "HIGH_404_ERROR_RATE";
        } else if (error5xxRate > 0.1) {
            return "HIGH_5XX_ERROR_RATE";
        } else if (avgResponseTime > 5.0) {
            return "HIGH_RESPONSE_TIME";
        } else if (metrics.getTotalRequests() > 10000) {
            return "TRAFFIC_SPIKE";
        } else if (score > 0.7) {
            return "COMBINED_ANOMALY";
        }
        return "NORMAL";
    }

    private String determineSeverity(double score) {
        if (score >= 0.8) {
            return "CRITICAL";
        } else if (score >= 0.6) {
            return "HIGH";
        } else if (score >= 0.4) {
            return "MEDIUM";
        } else {
            return "LOW";
        }
    }

    private String generateDescription(LogWindowMetrics metrics, String anomalyType, double score) {
        switch (anomalyType) {
            case "HIGH_404_ERROR_RATE":
                return String.format("High 404 error rate detected: %.2f%% (%d requests)", 
                        metrics.getError404Rate() * 100, metrics.getError404Count());
            case "HIGH_5XX_ERROR_RATE":
                return String.format("High 5xx error rate detected: %.2f%% (%d requests)", 
                        metrics.getError5xxRate() * 100, metrics.getError5xxCount());
            case "HIGH_RESPONSE_TIME":
                return String.format("High average response time detected: %.2fs", 
                        metrics.getAvgResponseTime());
            case "TRAFFIC_SPIKE":
                return String.format("Traffic spike detected: %d requests in window", 
                        metrics.getTotalRequests());
            case "COMBINED_ANOMALY":
                return String.format("Combined anomaly detected with score: %.2f", score);
            default:
                return "Normal traffic pattern";
        }
    }

    private double calculateRequestRate(LogWindowMetrics metrics) {
        if (metrics.getWindowStart() == null || metrics.getWindowEnd() == null) {
            return 0.0;
        }
        long windowDurationSeconds = (metrics.getWindowEnd().getEpochSecond() - metrics.getWindowStart().getEpochSecond());
        return windowDurationSeconds > 0 ? (double) metrics.getTotalRequests() / windowDurationSeconds : 0.0;
    }

    private Map<String, Object> buildMetricsMap(LogWindowMetrics metrics) {
        Map<String, Object> metricsMap = new HashMap<>();
        metricsMap.put("maxResponseTime", metrics.getMaxResponseTime());
        metricsMap.put("minResponseTime", metrics.getMinResponseTime());
        metricsMap.put("successCount", metrics.getSuccessCount());
        metricsMap.put("uniqueIpCount", metrics.getUniqueIpCount());
        return metricsMap;
    }
}
