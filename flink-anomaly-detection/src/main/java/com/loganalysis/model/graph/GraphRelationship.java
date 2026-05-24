package com.loganalysis.model.graph;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class GraphRelationship implements Serializable {
    private String id;
    private String sourceNodeId;
    private String targetNodeId;
    private String relationshipType;
    private double weight;
    private Instant timestamp;
    private Map<String, Object> properties;

    public void addProperty(String key, Object value) {
        if (properties == null) {
            properties = new HashMap<>();
        }
        properties.put(key, value);
    }
}
