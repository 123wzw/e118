package com.loganalysis.model;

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
public class LogEntry implements Serializable {
    private String id;
    private String logSource;
    private String logType;
    private String level;
    private String message;
    private String logger;
    private String thread;
    private String sourceIp;
    private String userId;
    private String requestId;
    private String sessionId;
    private String serviceName;
    private String host;
    private Instant timestamp;
    private Map<String, String> tags;
    private Map<String, Object> metadata;

    public void addTag(String key, String value) {
        if (tags == null) {
            tags = new HashMap<>();
        }
        tags.put(key, value);
    }

    public void addMetadata(String key, Object value) {
        if (metadata == null) {
            metadata = new HashMap<>();
        }
        metadata.put(key, value);
    }
}
