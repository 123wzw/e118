package com.loganalysis.rootcause;

import com.loganalysis.model.AnomalyResult;
import com.loganalysis.model.LogEntry;
import com.loganalysis.model.graph.GraphNode;
import com.loganalysis.model.graph.GraphRelationship;
import com.loganalysis.model.graph.RootCauseResult;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Instant;
import java.util.*;
import java.util.stream.Collectors;

public class RootCauseAnalyzer implements Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(RootCauseAnalyzer.class);
    private static final long serialVersionUID = 1L;

    private static final Map<String, String> ANOMALY_TYPE_TO_CAUSE_PATTERN = new HashMap<>();

    static {
        ANOMALY_TYPE_TO_CAUSE_PATTERN.put("HIGH_404_ERROR_RATE", "containsError,apiRelated");
        ANOMALY_TYPE_TO_CAUSE_PATTERN.put("HIGH_5XX_ERROR_RATE", "containsException,containsError,databaseRelated,cacheRelated");
        ANOMALY_TYPE_TO_CAUSE_PATTERN.put("HIGH_RESPONSE_TIME", "databaseRelated,cacheRelated,connectionRelated");
        ANOMALY_TYPE_TO_CAUSE_PATTERN.put("TRAFFIC_SPIKE", "apiRelated");
        ANOMALY_TYPE_TO_CAUSE_PATTERN.put("COMBINED_ANOMALY", "containsException,memoryRelated,databaseRelated");
    }

    public RootCauseResult analyze(AnomalyResult anomaly, List<LogEntry> relatedLogs) {
        LOG.info("Starting root cause analysis for anomaly: {}, related logs: {}", 
                anomaly.getId(), relatedLogs.size());

        RootCauseResult result = RootCauseResult.fromAnomaly(anomaly);

        if (relatedLogs == null || relatedLogs.isEmpty()) {
            result.setAnalysisSummary("未找到相关日志进行根因分析");
            return result;
        }

        Set<GraphNode> nodes = new HashSet<>();
        Set<GraphRelationship> relationships = new HashSet<>();

        GraphNode anomalyNode = createAnomalyNode(anomaly);
        nodes.add(anomalyNode);

        Map<String, List<LogEntry>> logsBySource = relatedLogs.stream()
                .collect(Collectors.groupingBy(LogEntry::getLogSource));

        for (Map.Entry<String, List<LogEntry>> entry : logsBySource.entrySet()) {
            String source = entry.getKey();
            List<LogEntry> sourceLogs = entry.getValue();

            GraphNode sourceNode = createSourceNode(source, sourceLogs);
            nodes.add(sourceNode);
            relationships.add(createRelationship(
                    anomalyNode.getId(),
                    sourceNode.getId(),
                    "RELATED_TO_SOURCE",
                    (double) sourceLogs.size() / relatedLogs.size(),
                    anomaly.getDetectionTime()
            ));

            analyzeSourceLogs(source, sourceLogs, anomaly, nodes, relationships, result);
        }

        analyzeErrorPatterns(relatedLogs, anomaly, nodes, relationships, result);
        analyzeUserPatterns(relatedLogs, anomaly, nodes, relationships, result);
        identifyPotentialRootCauses(result, anomaly, relatedLogs);
        generateRecommendations(result, anomaly);

        result.getNodes().addAll(nodes);
        result.getRelationships().addAll(relationships);

        LOG.info("Root cause analysis completed. Nodes: {}, Relationships: {}, Root Causes: {}",
                nodes.size(), relationships.size(), result.getPotentialRootCauses().size());

        return result;
    }

    private void analyzeSourceLogs(String source, List<LogEntry> logs, AnomalyResult anomaly,
                                   Set<GraphNode> nodes, Set<GraphRelationship> relationships,
                                   RootCauseResult result) {
        long errorCount = logs.stream()
                .filter(l -> l.getTags() != null && "true".equals(l.getTags().get("containsError")))
                .count();

        long exceptionCount = logs.stream()
                .filter(l -> l.getTags() != null && "true".equals(l.getTags().get("containsException")))
                .count();

        if (errorCount > 0 || exceptionCount > 0) {
            GraphNode errorNode = GraphNode.builder()
                    .id("errors:" + source)
                    .label("ErrorCluster")
                    .name(source + " 错误集群")
                    .type("ERROR_CLUSTER")
                    .build();
            errorNode.addProperty("errorCount", errorCount);
            errorNode.addProperty("exceptionCount", exceptionCount);
            errorNode.addProperty("source", source);
            nodes.add(errorNode);
        }
    }

    private void analyzeErrorPatterns(List<LogEntry> logs, AnomalyResult anomaly,
                                      Set<GraphNode> nodes, Set<GraphRelationship> relationships,
                                      RootCauseResult result) {
        Map<String, Long> tagCounts = new HashMap<>();

        for (LogEntry log : logs) {
            if (log.getTags() != null) {
                for (String tag : log.getTags().keySet()) {
                    tagCounts.merge(tag, 1L, Long::sum);
                }
            }
        }

        String anomalyType = anomaly.getAnomalyType();
        String causePattern = ANOMALY_TYPE_TO_CAUSE_PATTERN.getOrDefault(anomalyType, "");
        Set<String> relevantTags = new HashSet<>(Arrays.asList(causePattern.split(",")));

        for (Map.Entry<String, Long> entry : tagCounts.entrySet()) {
            String tag = entry.getKey();
            long count = entry.getValue();

            if (count > 2) {
                GraphNode patternNode = GraphNode.builder()
                        .id("pattern:" + tag)
                        .label("Pattern")
                        .name("模式: " + tag)
                        .type("ERROR_PATTERN")
                        .build();
                patternNode.addProperty("count", count);
                patternNode.addProperty("tag", tag);
                patternNode.addProperty("relevance", relevantTags.contains(tag) ? "high" : "normal");
                nodes.add(patternNode);
            }
        }
    }

    private void analyzeUserPatterns(List<LogEntry> logs, AnomalyResult anomaly,
                                     Set<GraphNode> nodes, Set<GraphRelationship> relationships,
                                     RootCauseResult result) {
        Map<String, List<LogEntry>> logsByUser = logs.stream()
                .filter(l -> l.getUserId() != null && !l.getUserId().isEmpty())
                .collect(Collectors.groupingBy(LogEntry::getUserId));

        int totalUsers = logsByUser.size();
        int threshold = totalUsers > 10 ? 5 : 2;

        for (Map.Entry<String, List<LogEntry>> entry : logsByUser.entrySet()) {
            String userId = entry.getKey();
            List<LogEntry> userLogs = entry.getValue();

            long errorLogs = userLogs.stream()
                    .filter(l -> l.getTags() != null && 
                            ("true".equals(l.getTags().get("containsError")) || 
                             "true".equals(l.getTags().get("containsException"))))
                    .count();

            if (errorLogs >= threshold || userLogs.size() > 20) {
                GraphNode userNode = GraphNode.builder()
                        .id("user:" + userId)
                        .label("User")
                        .name("用户 " + userId)
                        .type("USER")
                        .build();
                userNode.addProperty("userId", userId);
                userNode.addProperty("totalLogs", userLogs.size());
                userNode.addProperty("errorLogs", errorLogs);
                userNode.addProperty("errorRate", (double) errorLogs / userLogs.size());
                nodes.add(userNode);
            }
        }
    }

    private void identifyPotentialRootCauses(RootCauseResult result, AnomalyResult anomaly,
                                             List<LogEntry> relatedLogs) {
        String anomalyType = anomaly.getAnomalyType();
        Set<String> relevantTags = getRelevantTags(anomalyType);

        Map<String, Double> causeScores = new HashMap<>();
        Map<String, List<String>> causeEvidence = new HashMap<>();
        Map<String, List<String>> causeLogs = new HashMap<>();

        for (LogEntry log : relatedLogs) {
            if (log.getTags() == null) continue;

            for (String tag : log.getTags().keySet()) {
                if (relevantTags.contains(tag)) {
                    double scoreIncrement = calculateTagScore(tag, anomalyType);
                    causeScores.merge(tag, scoreIncrement, Double::sum);

                    causeEvidence.computeIfAbsent(tag, k -> new ArrayList<>())
                            .add(String.format("发现 %s 模式", tag));

                    if (log.getMessage() != null) {
                        causeLogs.computeIfAbsent(tag, k -> new ArrayList<>())
                                .add(truncate(log.getMessage(), 100));
                    }
                }
            }
        }

        for (Map.Entry<String, Double> entry : causeScores.entrySet()) {
            String cause = entry.getKey();
            double rawScore = entry.getValue();
            double confidence = Math.min(1.0, rawScore / 10.0);

            if (confidence > 0.1) {
                RootCauseResult.CandidateRootCause rootCause = RootCauseResult.CandidateRootCause.builder()
                        .nodeId("pattern:" + cause)
                        .nodeName(getCauseDisplayName(cause))
                        .nodeType("ROOT_CAUSE_PATTERN")
                        .confidence(confidence)
                        .evidence(String.join("; ", causeEvidence.getOrDefault(cause, Collections.emptyList())))
                        .supportingLogs(causeLogs.getOrDefault(cause, Collections.emptyList()))
                        .severity(determineSeverity(confidence))
                        .build();

                result.addPotentialRootCause(rootCause);
            }
        }

        if (result.getPotentialRootCauses().isEmpty()) {
            result.addPotentialRootCause(RootCauseResult.CandidateRootCause.builder()
                    .nodeId("unknown")
                    .nodeName("未知原因")
                    .nodeType("UNKNOWN")
                    .confidence(0.1)
                    .evidence("未检测到明确的根因模式")
                    .severity("LOW")
                    .build());
        }

        StringBuilder summary = new StringBuilder();
        summary.append(String.format("针对 %s 异常，分析了 %d 条相关日志。", 
                anomalyType, relatedLogs.size()));
        if (!result.getSortedRootCauses().isEmpty()) {
            RootCauseResult.CandidateRootCause topCause = result.getSortedRootCauses().get(0);
            summary.append(String.format("最可能的根因是 %s (置信度: %.1f%%)。",
                    topCause.getNodeName(), topCause.getConfidence() * 100));
        }
        result.setAnalysisSummary(summary.toString());
    }

    private Set<String> getRelevantTags(String anomalyType) {
        Set<String> tags = new HashSet<>();
        tags.add("containsError");
        tags.add("containsException");
        tags.add("containsTimeout");
        tags.add("containsFailure");

        switch (anomalyType) {
            case "HIGH_404_ERROR_RATE":
                tags.add("apiRelated");
                break;
            case "HIGH_5XX_ERROR_RATE":
                tags.add("databaseRelated");
                tags.add("cacheRelated");
                tags.add("connectionRelated");
                break;
            case "HIGH_RESPONSE_TIME":
                tags.add("databaseRelated");
                tags.add("cacheRelated");
                tags.add("memoryRelated");
                tags.add("connectionRelated");
                break;
            case "TRAFFIC_SPIKE":
                tags.add("apiRelated");
                break;
            case "COMBINED_ANOMALY":
                tags.add("databaseRelated");
                tags.add("cacheRelated");
                tags.add("memoryRelated");
                tags.add("connectionRelated");
                tags.add("apiRelated");
                break;
        }
        return tags;
    }

    private double calculateTagScore(String tag, String anomalyType) {
        double baseScore = 1.0;

        Set<String> highRelevanceTags = getRelevantTags(anomalyType);
        if (highRelevanceTags.contains(tag)) {
            baseScore *= 2.0;
        }

        if ("containsException".equals(tag)) {
            baseScore *= 1.5;
        }
        if ("containsTimeout".equals(tag)) {
            baseScore *= 1.3;
        }

        return baseScore;
    }

    private String getCauseDisplayName(String cause) {
        Map<String, String> displayNames = new HashMap<>();
        displayNames.put("containsError", "错误日志激增");
        displayNames.put("containsException", "异常频繁发生");
        displayNames.put("containsTimeout", "超时问题");
        displayNames.put("containsFailure", "操作失败增多");
        displayNames.put("databaseRelated", "数据库相关问题");
        displayNames.put("cacheRelated", "缓存相关问题");
        displayNames.put("connectionRelated", "连接相关问题");
        displayNames.put("memoryRelated", "内存相关问题");
        displayNames.put("apiRelated", "API相关问题");
        return displayNames.getOrDefault(cause, cause);
    }

    private String determineSeverity(double confidence) {
        if (confidence >= 0.7) return "HIGH";
        if (confidence >= 0.4) return "MEDIUM";
        return "LOW";
    }

    private void generateRecommendations(RootCauseResult result, AnomalyResult anomaly) {
        List<RootCauseResult.CandidateRootCause> topCauses = result.getSortedRootCauses();
        if (topCauses.isEmpty()) {
            result.setRecommendedAction("建议：1) 检查系统资源使用情况；2) 查看完整日志进行人工分析；3) 监控相关服务状态。");
            return;
        }

        StringBuilder recommendations = new StringBuilder("建议操作：\n");

        for (int i = 0; i < Math.min(3, topCauses.size()); i++) {
            RootCauseResult.CandidateRootCause cause = topCauses.get(i);
            String action = getRecommendationForCause(cause.getNodeId());
            if (action != null) {
                recommendations.append(String.format("%d) %s (置信度: %.1f%%)\n",
                        i + 1, action, cause.getConfidence() * 100));
            }
        }

        recommendations.append("4) 深入查看相关日志获取更多细节\n");
        recommendations.append("5) 监控后续异常趋势");

        result.setRecommendedAction(recommendations.toString());
    }

    private String getRecommendationForCause(String causeId) {
        Map<String, String> recommendations = new HashMap<>();
        recommendations.put("pattern:containsException", "检查应用程序异常堆栈，定位代码问题");
        recommendations.put("pattern:containsTimeout", "检查网络连接和下游服务响应时间");
        recommendations.put("pattern:databaseRelated", "检查数据库连接池、慢查询和锁等待情况");
        recommendations.put("pattern:cacheRelated", "检查缓存命中率和缓存失效策略");
        recommendations.put("pattern:connectionRelated", "检查网络连接和连接池配置");
        recommendations.put("pattern:memoryRelated", "检查JVM内存使用和GC情况");
        recommendations.put("pattern:apiRelated", "检查API限流策略和上游调用情况");
        recommendations.put("pattern:containsError", "检查错误日志详情，定位具体问题");
        return recommendations.get(causeId);
    }

    private GraphNode createAnomalyNode(AnomalyResult anomaly) {
        GraphNode node = GraphNode.builder()
                .id("anomaly:" + anomaly.getId())
                .label("Anomaly")
                .name("异常事件")
                .type(anomaly.getAnomalyType())
                .build();
        node.addProperty("anomalyScore", anomaly.getAnomalyScore());
        node.addProperty("severity", anomaly.getSeverity());
        node.addProperty("description", anomaly.getDescription());
        node.addProperty("error404Count", anomaly.getError404Count());
        node.addProperty("error5xxCount", anomaly.getError5xxCount());
        node.addProperty("totalRequests", anomaly.getTotalRequests());
        return node;
    }

    private GraphNode createSourceNode(String source, List<LogEntry> logs) {
        GraphNode node = GraphNode.builder()
                .id("source:" + source)
                .label("LogSource")
                .name(source + " 日志源")
                .type("LOG_SOURCE")
                .build();
        node.addProperty("logCount", logs.size());
        node.addProperty("source", source);

        long errorCount = logs.stream()
                .filter(l -> "ERROR".equals(l.getLevel()) || "WARN".equals(l.getLevel()))
                .count();
        node.addProperty("errorCount", errorCount);

        return node;
    }

    private GraphRelationship createRelationship(String sourceId, String targetId, String type,
                                                 double weight, Instant timestamp) {
        return GraphRelationship.builder()
                .id(sourceId + "->" + targetId + ":" + type)
                .sourceNodeId(sourceId)
                .targetNodeId(targetId)
                .relationshipType(type)
                .weight(weight)
                .timestamp(timestamp)
                .build();
    }

    private String truncate(String s, int maxLength) {
        if (s == null) return null;
        return s.length() <= maxLength ? s : s.substring(0, maxLength) + "...";
    }
}
