package com.loganalysis.model.graph;

import com.loganalysis.model.AnomalyResult;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.stream.Collectors;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class RootCauseResult implements Serializable {
    private String anomalyId;
    private Instant detectionTime;
    private Instant windowStart;
    private Instant windowEnd;
    private String anomalyType;
    private String anomalyDescription;
    private double anomalyScore;

    @Builder.Default
    private List<GraphNode> nodes = new ArrayList<>();

    @Builder.Default
    private List<GraphRelationship> relationships = new ArrayList<>();

    @Builder.Default
    private List<CandidateRootCause> potentialRootCauses = new ArrayList<>();

    private String analysisSummary;
    private String recommendedAction;

    public void addNode(GraphNode node) {
        if (nodes == null) {
            nodes = new ArrayList<>();
        }
        boolean exists = nodes.stream().anyMatch(n -> n.getId().equals(node.getId()));
        if (!exists) {
            nodes.add(node);
        }
    }

    public void addRelationship(GraphRelationship rel) {
        if (relationships == null) {
            relationships = new ArrayList<>();
        }
        boolean exists = relationships.stream()
                .anyMatch(r -> r.getId().equals(rel.getId()));
        if (!exists) {
            relationships.add(rel);
        }
    }

    public void addPotentialRootCause(CandidateRootCause cause) {
        if (potentialRootCauses == null) {
            potentialRootCauses = new ArrayList<>();
        }
        potentialRootCauses.add(cause);
    }

    public List<CandidateRootCause> getSortedRootCauses() {
        if (potentialRootCauses == null) {
            return new ArrayList<>();
        }
        return potentialRootCauses.stream()
                .sorted(Comparator.comparingDouble(CandidateRootCause::getConfidence).reversed())
                .collect(Collectors.toList());
    }

    public static RootCauseResult fromAnomaly(AnomalyResult anomaly) {
        return RootCauseResult.builder()
                .anomalyId(anomaly.getId())
                .detectionTime(anomaly.getDetectionTime())
                .windowStart(anomaly.getWindowStart())
                .windowEnd(anomaly.getWindowEnd())
                .anomalyType(anomaly.getAnomalyType())
                .anomalyDescription(anomaly.getDescription())
                .anomalyScore(anomaly.getAnomalyScore())
                .nodes(new ArrayList<>())
                .relationships(new ArrayList<>())
                .potentialRootCauses(new ArrayList<>())
                .build();
    }

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class CandidateRootCause implements Serializable {
        private String nodeId;
        private String nodeName;
        private String nodeType;
        private double confidence;
        private String evidence;
        private List<String> supportingLogs;
        private String severity;
    }
}
