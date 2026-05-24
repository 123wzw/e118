package com.loganalysis.config;

import java.io.Serializable;

public class JobConfig implements Serializable {
    private static final long serialVersionUID = 1L;

    private String kafkaBootstrapServers = "localhost:9092";
    private String kafkaTopic = "nginx-logs";
    private String kafkaGroupId = "flink-anomaly-detection";
    
    private String esHost = "localhost";
    private int esPort = 9200;
    private String esIndex = "anomaly-results";
    private String esUsername = null;
    private String esPassword = null;
    
    private long checkpointIntervalMs = 60000;
    private long checkpointTimeoutMs = 300000;
    private long minPauseBetweenCheckpointsMs = 30000;
    
    private int numTrees = 100;
    private int maxSamples = 256;
    private double contamination = 0.05;
    private int retrainInterval = 50;
    
    private long windowSizeMs = 60000;
    private long watermarkDelayMs = 30000;
    
    private int esBulkSize = 100;
    private long esBulkIntervalMs = 1000;
    
    private int checkpointFailureTolerance = 3;
    private int restartAttempts = 3;
    private long restartDelayMs = 10000;
    private long failureIntervalMs = 300000;
    
    private boolean enableUnalignedCheckpoints = true;
    private boolean enableExternalizedCheckpoints = true;

    public JobConfig() {
    }

    public static JobConfig fromEnv() {
        JobConfig config = new JobConfig();
        
        config.kafkaBootstrapServers = System.getenv().getOrDefault(
                "KAFKA_BOOTSTRAP_SERVERS", config.kafkaBootstrapServers);
        config.kafkaTopic = System.getenv().getOrDefault(
                "KAFKA_TOPIC", config.kafkaTopic);
        config.kafkaGroupId = System.getenv().getOrDefault(
                "KAFKA_GROUP_ID", config.kafkaGroupId);
        
        config.esHost = System.getenv().getOrDefault(
                "ES_HOST", config.esHost);
        config.esPort = Integer.parseInt(System.getenv().getOrDefault(
                "ES_PORT", String.valueOf(config.esPort)));
        config.esIndex = System.getenv().getOrDefault(
                "ES_INDEX", config.esIndex);
        config.esUsername = System.getenv("ES_USERNAME");
        config.esPassword = System.getenv("ES_PASSWORD");
        
        return config;
    }

    public String getKafkaBootstrapServers() {
        return kafkaBootstrapServers;
    }

    public void setKafkaBootstrapServers(String kafkaBootstrapServers) {
        this.kafkaBootstrapServers = kafkaBootstrapServers;
    }

    public String getKafkaTopic() {
        return kafkaTopic;
    }

    public void setKafkaTopic(String kafkaTopic) {
        this.kafkaTopic = kafkaTopic;
    }

    public String getKafkaGroupId() {
        return kafkaGroupId;
    }

    public void setKafkaGroupId(String kafkaGroupId) {
        this.kafkaGroupId = kafkaGroupId;
    }

    public String getEsHost() {
        return esHost;
    }

    public void setEsHost(String esHost) {
        this.esHost = esHost;
    }

    public int getEsPort() {
        return esPort;
    }

    public void setEsPort(int esPort) {
        this.esPort = esPort;
    }

    public String getEsIndex() {
        return esIndex;
    }

    public void setEsIndex(String esIndex) {
        this.esIndex = esIndex;
    }

    public String getEsUsername() {
        return esUsername;
    }

    public void setEsUsername(String esUsername) {
        this.esUsername = esUsername;
    }

    public String getEsPassword() {
        return esPassword;
    }

    public void setEsPassword(String esPassword) {
        this.esPassword = esPassword;
    }

    public long getCheckpointIntervalMs() {
        return checkpointIntervalMs;
    }

    public void setCheckpointIntervalMs(long checkpointIntervalMs) {
        this.checkpointIntervalMs = checkpointIntervalMs;
    }

    public long getCheckpointTimeoutMs() {
        return checkpointTimeoutMs;
    }

    public void setCheckpointTimeoutMs(long checkpointTimeoutMs) {
        this.checkpointTimeoutMs = checkpointTimeoutMs;
    }

    public long getMinPauseBetweenCheckpointsMs() {
        return minPauseBetweenCheckpointsMs;
    }

    public void setMinPauseBetweenCheckpointsMs(long minPauseBetweenCheckpointsMs) {
        this.minPauseBetweenCheckpointsMs = minPauseBetweenCheckpointsMs;
    }

    public int getNumTrees() {
        return numTrees;
    }

    public void setNumTrees(int numTrees) {
        this.numTrees = numTrees;
    }

    public int getMaxSamples() {
        return maxSamples;
    }

    public void setMaxSamples(int maxSamples) {
        this.maxSamples = maxSamples;
    }

    public double getContamination() {
        return contamination;
    }

    public void setContamination(double contamination) {
        this.contamination = contamination;
    }

    public int getRetrainInterval() {
        return retrainInterval;
    }

    public void setRetrainInterval(int retrainInterval) {
        this.retrainInterval = retrainInterval;
    }

    public long getWindowSizeMs() {
        return windowSizeMs;
    }

    public void setWindowSizeMs(long windowSizeMs) {
        this.windowSizeMs = windowSizeMs;
    }

    public long getWatermarkDelayMs() {
        return watermarkDelayMs;
    }

    public void setWatermarkDelayMs(long watermarkDelayMs) {
        this.watermarkDelayMs = watermarkDelayMs;
    }

    public int getEsBulkSize() {
        return esBulkSize;
    }

    public void setEsBulkSize(int esBulkSize) {
        this.esBulkSize = esBulkSize;
    }

    public long getEsBulkIntervalMs() {
        return esBulkIntervalMs;
    }

    public void setEsBulkIntervalMs(long esBulkIntervalMs) {
        this.esBulkIntervalMs = esBulkIntervalMs;
    }

    public int getCheckpointFailureTolerance() {
        return checkpointFailureTolerance;
    }

    public void setCheckpointFailureTolerance(int checkpointFailureTolerance) {
        this.checkpointFailureTolerance = checkpointFailureTolerance;
    }

    public int getRestartAttempts() {
        return restartAttempts;
    }

    public void setRestartAttempts(int restartAttempts) {
        this.restartAttempts = restartAttempts;
    }

    public long getRestartDelayMs() {
        return restartDelayMs;
    }

    public void setRestartDelayMs(long restartDelayMs) {
        this.restartDelayMs = restartDelayMs;
    }

    public long getFailureIntervalMs() {
        return failureIntervalMs;
    }

    public void setFailureIntervalMs(long failureIntervalMs) {
        this.failureIntervalMs = failureIntervalMs;
    }

    public boolean isEnableUnalignedCheckpoints() {
        return enableUnalignedCheckpoints;
    }

    public void setEnableUnalignedCheckpoints(boolean enableUnalignedCheckpoints) {
        this.enableUnalignedCheckpoints = enableUnalignedCheckpoints;
    }

    public boolean isEnableExternalizedCheckpoints() {
        return enableExternalizedCheckpoints;
    }

    public void setEnableExternalizedCheckpoints(boolean enableExternalizedCheckpoints) {
        this.enableExternalizedCheckpoints = enableExternalizedCheckpoints;
    }
}
