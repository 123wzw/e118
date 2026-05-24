package com.loganalysis.parser;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.loganalysis.model.LogEntry;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneId;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class GenericLogParser implements Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(GenericLogParser.class);
    private static final long serialVersionUID = 1L;

    private final ObjectMapper objectMapper;

    private static final Pattern APP_LOG_PATTERN = Pattern.compile(
            "^(\\d{4}-\\d{2}-\\d{2}\\s+\\d{2}:\\d{2}:\\d{2},\\d{3})\\s+-\\s+(\\w+)\\s+-\\s+(\\w+)\\s+-\\s+(.*)$"
    );

    private static final Pattern SYS_LOG_PATTERN = Pattern.compile(
            "^(\\w{3}\\s+\\d{1,2}\\s+\\d{2}:\\d{2}:\\d{2})\\s+(\\w+)\\s+(\\w+)(?:\\[\\d+\\])?:\\s+(.*)$"
    );

    private static final Pattern USER_ID_PATTERN = Pattern.compile("user[_-]?(\\d+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern REQUEST_ID_PATTERN = Pattern.compile("request[_-]?id[_-]?[=:]?\\s*([a-zA-Z0-9-]+)", Pattern.CASE_INSENSITIVE);
    private static final Pattern SESSION_ID_PATTERN = Pattern.compile("session[_-]?id[_-]?[=:]?\\s*([a-zA-Z0-9-]+)", Pattern.CASE_INSENSITIVE);

    private static final DateTimeFormatter APP_DATE_FORMAT = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss,SSS");
    private static final DateTimeFormatter SYS_DATE_FORMAT = DateTimeFormatter.ofPattern("MMM d HH:mm:ss");

    public GenericLogParser() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    public LogEntry parse(String logLine, String logSource) {
        try {
            JsonNode jsonNode = objectMapper.readTree(logLine);
            return parseJsonLog(jsonNode, logSource);
        } catch (Exception e) {
            return parseTextLog(logLine, logSource);
        }
    }

    private LogEntry parseJsonLog(JsonNode jsonNode, String logSource) {
        LogEntry.LogEntryBuilder builder = LogEntry.builder()
                .id(UUID.randomUUID().toString())
                .logSource(logSource);

        if (jsonNode.has("@timestamp")) {
            builder.timestamp(Instant.parse(jsonNode.get("@timestamp").asText()));
        }
        if (jsonNode.has("log_source")) {
            builder.logSource(jsonNode.get("log_source").asText());
        }
        if (jsonNode.has("log_type")) {
            builder.logType(jsonNode.get("log_type").asText());
        }
        if (jsonNode.has("message")) {
            String message = jsonNode.get("message").asText();
            builder.message(message);
            extractEntities(builder, message);
        }
        if (jsonNode.has("level")) {
            builder.level(jsonNode.get("level").asText().toUpperCase());
        }
        if (jsonNode.has("logger")) {
            builder.logger(jsonNode.get("logger").asText());
        }
        if (jsonNode.has("thread")) {
            builder.thread(jsonNode.get("thread").asText());
        }
        if (jsonNode.has("source_ip")) {
            builder.sourceIp(jsonNode.get("source_ip").asText());
        }
        if (jsonNode.has("host")) {
            builder.host(jsonNode.get("host").asText());
        }

        return builder.build();
    }

    private LogEntry parseTextLog(String logLine, String logSource) {
        LogEntry.LogEntryBuilder builder = LogEntry.builder()
                .id(UUID.randomUUID().toString())
                .logSource(logSource)
                .timestamp(Instant.now());

        if ("app".equals(logSource)) {
            Matcher matcher = APP_LOG_PATTERN.matcher(logLine.trim());
            if (matcher.matches()) {
                try {
                    LocalDateTime dateTime = LocalDateTime.parse(matcher.group(1), APP_DATE_FORMAT);
                    builder.timestamp(dateTime.atZone(ZoneId.systemDefault()).toInstant());
                } catch (Exception e) {
                    LOG.debug("Failed to parse app log timestamp: {}", matcher.group(1));
                }
                builder.logger(matcher.group(2));
                builder.level(matcher.group(3).toUpperCase());
                String message = matcher.group(4);
                builder.message(message);
                extractEntities(builder, message);
            }
        } else if ("system".equals(logSource)) {
            Matcher matcher = SYS_LOG_PATTERN.matcher(logLine.trim());
            if (matcher.matches()) {
                try {
                    LocalDateTime dateTime = LocalDateTime.parse(matcher.group(1), SYS_DATE_FORMAT);
                    dateTime = dateTime.withYear(LocalDateTime.now().getYear());
                    builder.timestamp(dateTime.atZone(ZoneId.systemDefault()).toInstant());
                } catch (Exception e) {
                    LOG.debug("Failed to parse sys log timestamp: {}", matcher.group(1));
                }
                builder.host(matcher.group(2));
                builder.logger(matcher.group(3));
                String message = matcher.group(4);
                builder.message(message);
                extractEntities(builder, message);
            }
        }

        if (builder.message() == null) {
            builder.message(logLine);
            extractEntities(builder, logLine);
        }

        return builder.build();
    }

    private void extractEntities(LogEntry.LogEntryBuilder builder, String message) {
        if (message == null) {
            return;
        }

        Map<String, String> tags = new HashMap<>();
        Map<String, Object> metadata = new HashMap<>();

        Matcher userIdMatcher = USER_ID_PATTERN.matcher(message);
        if (userIdMatcher.find()) {
            builder.userId(userIdMatcher.group(1));
            tags.put("hasUserId", "true");
        }

        Matcher requestIdMatcher = REQUEST_ID_PATTERN.matcher(message);
        if (requestIdMatcher.find()) {
            builder.requestId(requestIdMatcher.group(1));
            tags.put("hasRequestId", "true");
        }

        Matcher sessionIdMatcher = SESSION_ID_PATTERN.matcher(message);
        if (sessionIdMatcher.find()) {
            builder.sessionId(sessionIdMatcher.group(1));
            tags.put("hasSessionId", "true");
        }

        if (message.contains("error") || message.contains("Error") || message.contains("ERROR")) {
            tags.put("containsError", "true");
        }
        if (message.contains("timeout") || message.contains("Timeout")) {
            tags.put("containsTimeout", "true");
        }
        if (message.contains("exception") || message.contains("Exception")) {
            tags.put("containsException", "true");
        }
        if (message.contains("fail") || message.contains("Fail") || message.contains("FAIL")) {
            tags.put("containsFailure", "true");
        }
        if (message.contains("database") || message.contains("db") || message.contains("sql")) {
            tags.put("databaseRelated", "true");
        }
        if (message.contains("cache") || message.contains("redis")) {
            tags.put("cacheRelated", "true");
        }
        if (message.contains("api") || message.contains("rate") || message.contains("limit")) {
            tags.put("apiRelated", "true");
        }
        if (message.contains("memory") || message.contains("heap") || message.contains("outofmemory")) {
            tags.put("memoryRelated", "true");
        }
        if (message.contains("connection") || message.contains("connect")) {
            tags.put("connectionRelated", "true");
        }

        builder.tags(tags);
        builder.metadata(metadata);
    }
}
