package com.loganalysis.functions;

import com.loganalysis.model.AnomalyResult;
import com.loganalysis.model.LogEntry;
import com.loganalysis.model.graph.RootCauseResult;
import com.loganalysis.rootcause.RootCauseAnalyzer;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

public class RootCauseAnalysisCoProcessFunction 
        extends KeyedCoProcessFunction<String, AnomalyResult, LogEntry, RootCauseResult>
        implements Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(RootCauseAnalysisCoProcessFunction.class);
    private static final long serialVersionUID = 1L;

    private static final long WINDOW_EXTEND_MS = Duration.ofMinutes(5).toMillis();
    private static final long MAX_LOG_AGE_MS = Duration.ofHours(1).toMillis();

    private transient MapState<Long, List<LogEntry>> logsByWindow;
    private transient ValueState<Long> lastCleanupTime;
    private transient RootCauseAnalyzer analyzer;

    @Override
    public void open(Configuration parameters) {
        MapStateDescriptor<Long, List<LogEntry>> logsDesc = new MapStateDescriptor<>(
                "logsByWindow",
                Long.class,
                org.apache.flink.api.common.typeinfo.TypeInformation.of(
                        new org.apache.flink.api.java.typeutils.ListTypeInfo<>(LogEntry.class))
        );
        logsByWindow = getRuntimeContext().getMapState(logsDesc);

        ValueStateDescriptor<Long> cleanupDesc = new ValueStateDescriptor<>(
                "lastCleanupTime", Long.class);
        lastCleanupTime = getRuntimeContext().getState(cleanupDesc);

        analyzer = new RootCauseAnalyzer();

        LOG.info("RootCauseAnalysisCoProcessFunction opened");
    }

    @Override
    public void processElement1(AnomalyResult anomaly, Context ctx, Collector<RootCauseResult> out) 
            throws Exception {
        if (!anomaly.isAnomaly()) {
            return;
        }

        LOG.info("Processing anomaly for root cause analysis: {}", anomaly.getId());

        Instant windowStart = anomaly.getWindowStart();
        Instant windowEnd = anomaly.getWindowEnd();
        long windowStartMs = windowStart != null ? windowStart.toEpochMilli() : ctx.timestamp();
        long windowEndMs = windowEnd != null ? windowEnd.toEpochMilli() : ctx.timestamp() + 60000;

        List<LogEntry> relatedLogs = collectRelatedLogs(windowStartMs, windowEndMs);

        LOG.debug("Collected {} related logs for anomaly {}", relatedLogs.size(), anomaly.getId());

        RootCauseResult result = analyzer.analyze(anomaly, relatedLogs);

        out.collect(result);

        LOG.info("Root cause analysis completed for anomaly: {}, root causes found: {}",
                anomaly.getId(), result.getPotentialRootCauses().size());

        cleanupOldLogs(ctx.timestamp());
    }

    @Override
    public void processElement2(LogEntry log, Context ctx, Collector<RootCauseResult> out) 
            throws Exception {
        if (log == null || log.getTimestamp() == null) {
            return;
        }

        long logTime = log.getTimestamp().toEpochMilli();
        long windowKey = logTime / 60000;

        List<LogEntry> logs = logsByWindow.get(windowKey);
        if (logs == null) {
            logs = new ArrayList<>();
        }
        logs.add(log);

        if (logs.size() > 1000) {
            logs = logs.subList(logs.size() - 500, logs.size());
        }

        logsByWindow.put(windowKey, logs);

        cleanupOldLogs(logTime);
    }

    private List<LogEntry> collectRelatedLogs(long windowStartMs, long windowEndMs) 
            throws Exception {
        List<LogEntry> relatedLogs = new ArrayList<>();

        long extendedStart = windowStartMs - WINDOW_EXTEND_MS;
        long extendedEnd = windowEndMs + WINDOW_EXTEND_MS;

        long startWindowKey = extendedStart / 60000;
        long endWindowKey = extendedEnd / 60000;

        for (long key = startWindowKey; key <= endWindowKey; key++) {
            List<LogEntry> logs = logsByWindow.get(key);
            if (logs != null) {
                for (LogEntry log : logs) {
                    if (log.getTimestamp() != null) {
                        long logTime = log.getTimestamp().toEpochMilli();
                        if (logTime >= extendedStart && logTime <= extendedEnd) {
                            relatedLogs.add(log);
                        }
                    }
                }
            }
        }

        return relatedLogs;
    }

    private void cleanupOldLogs(long currentTime) throws Exception {
        Long lastCleanup = lastCleanupTime.value();
        if (lastCleanup == null) {
            lastCleanup = 0L;
        }

        if (currentTime - lastCleanup < Duration.ofMinutes(10).toMillis()) {
            return;
        }

        long cutoffTime = currentTime - MAX_LOG_AGE_MS;
        long cutoffWindowKey = cutoffTime / 60000;

        List<Long> keysToRemove = new ArrayList<>();
        for (long key : logsByWindow.keys()) {
            if (key < cutoffWindowKey) {
                keysToRemove.add(key);
            }
        }

        for (long key : keysToRemove) {
            logsByWindow.remove(key);
        }

        if (!keysToRemove.isEmpty()) {
            LOG.debug("Cleaned up {} old log windows", keysToRemove.size());
        }

        lastCleanupTime.update(currentTime);
    }
}
