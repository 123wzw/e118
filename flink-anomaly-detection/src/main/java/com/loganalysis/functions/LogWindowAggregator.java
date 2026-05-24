package com.loganalysis.functions;

import com.loganalysis.model.LogWindowMetrics;
import com.loganalysis.model.NginxLog;
import org.apache.flink.api.common.functions.AggregateFunction;

import java.util.HashSet;
import java.util.Set;

public class LogWindowAggregator implements AggregateFunction<NginxLog, LogWindowMetrics.Accumulator, LogWindowMetrics> {

    public static class Accumulator {
        long totalRequests = 0;
        long error404Count = 0;
        long error5xxCount = 0;
        long successCount = 0;
        double totalResponseTime = 0.0;
        double maxResponseTime = Double.MIN_VALUE;
        double minResponseTime = Double.MAX_VALUE;
        Set<String> uniqueIps = new HashSet<>();
    }

    @Override
    public LogWindowMetrics.Accumulator createAccumulator() {
        return new LogWindowMetrics.Accumulator();
    }

    @Override
    public LogWindowMetrics.Accumulator add(NginxLog log, LogWindowMetrics.Accumulator acc) {
        acc.totalRequests++;
        acc.uniqueIps.add(log.getRemoteAddr());
        
        int status = log.getStatus();
        if (status == 404) {
            acc.error404Count++;
        } else if (status >= 500 && status < 600) {
            acc.error5xxCount++;
        } else if (status >= 200 && status < 400) {
            acc.successCount++;
        }

        double rt = log.getRequestTime();
        acc.totalResponseTime += rt;
        acc.maxResponseTime = Math.max(acc.maxResponseTime, rt);
        acc.minResponseTime = Math.min(acc.minResponseTime, rt);

        return acc;
    }

    @Override
    public LogWindowMetrics getResult(LogWindowMetrics.Accumulator acc) {
        return LogWindowMetrics.builder()
                .totalRequests(acc.totalRequests)
                .error404Count(acc.error404Count)
                .error5xxCount(acc.error5xxCount)
                .successCount(acc.successCount)
                .totalResponseTime(acc.totalResponseTime)
                .maxResponseTime(acc.maxResponseTime == Double.MIN_VALUE ? 0 : acc.maxResponseTime)
                .minResponseTime(acc.minResponseTime == Double.MAX_VALUE ? 0 : acc.minResponseTime)
                .uniqueIpCount(acc.uniqueIps.size())
                .build();
    }

    @Override
    public LogWindowMetrics.Accumulator merge(LogWindowMetrics.Accumulator a, LogWindowMetrics.Accumulator b) {
        LogWindowMetrics.Accumulator merged = new LogWindowMetrics.Accumulator();
        merged.totalRequests = a.totalRequests + b.totalRequests;
        merged.error404Count = a.error404Count + b.error404Count;
        merged.error5xxCount = a.error5xxCount + b.error5xxCount;
        merged.successCount = a.successCount + b.successCount;
        merged.totalResponseTime = a.totalResponseTime + b.totalResponseTime;
        merged.maxResponseTime = Math.max(a.maxResponseTime, b.maxResponseTime);
        merged.minResponseTime = Math.min(a.minResponseTime, b.minResponseTime);
        merged.uniqueIps.addAll(a.uniqueIps);
        merged.uniqueIps.addAll(b.uniqueIps);
        return merged;
    }
}
