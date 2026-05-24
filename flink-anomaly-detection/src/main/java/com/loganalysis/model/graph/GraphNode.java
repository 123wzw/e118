package com.loganalysis.model.graph;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.HashMap;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class GraphNode implements Serializable {
    private String id;
    private String label;
    private String name;
    private String type;
    private Map<String, Object> properties;

    public void addProperty(String key, Object value) {
        if (properties == null) {
            properties = new HashMap<>();
        }
        properties.put(key, value);
    }

    public String generateId() {
        return label + ":" + type + ":" + name;
    }
}
