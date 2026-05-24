package com.loganalysis.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LogWindowMetrics implements Serializable {
    private Instant windowStart;
    private Instant windowEnd;
    private long totalRequests;
    private long error404Count;
    private long error5xxCount;
    private long successCount;
    private double totalResponseTime;
    private double maxResponseTime;
    private double minResponseTime;
    private long uniqueIpCount;

    public double getError404Rate() {
        return totalRequests > 0 ? (double) error404Count / totalRequests : 0.0;
    }

    public double getError5xxRate() {
        return totalRequests > 0 ? (double) error5xxCount / totalRequests : 0.0;
    }

    public double getAvgResponseTime() {
        return totalRequests > 0 ? totalResponseTime / totalRequests : 0.0;
    }

    public double[] toFeatureVector() {
        return new double[]{
                getError404Rate(),
                getError5xxRate(),
                getAvgResponseTime(),
                maxResponseTime,
                (double) totalRequests,
                (double) uniqueIpCount
        };
    }
}
