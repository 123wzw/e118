package com.loganalysis.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AnomalyResult implements Serializable {
    private String id;
    private Instant detectionTime;
    private Instant windowStart;
    private Instant windowEnd;
    private boolean isAnomaly;
    private double anomalyScore;
    private double threshold;
    private String anomalyType;
    private String description;
    private long totalRequests;
    private long error404Count;
    private long error5xxCount;
    private double error404Rate;
    private double error5xxRate;
    private double avgResponseTime;
    private double requestRate;
    private Map<String, Object> metrics;
    private String severity;
}
