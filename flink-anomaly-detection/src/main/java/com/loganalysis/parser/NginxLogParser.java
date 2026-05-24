package com.loganalysis.parser;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import com.loganalysis.model.NginxLog;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Locale;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class NginxLogParser implements Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(NginxLogParser.class);
    private static final long serialVersionUID = 1L;

    private static final DateTimeFormatter NGINX_DATE_FORMAT = DateTimeFormatter
            .ofPattern("dd/MMM/yyyy:HH:mm:ss Z", Locale.ENGLISH);

    private static final Pattern ACCESS_LOG_PATTERN = Pattern.compile(
            "^(\\S+) - (\\S+) \\[([^\\]]+)\\] \"(\\S+) (\\S+) (\\S+)\" (\\d{3}) (\\d+) \"([^\"]*)\" \"([^\"]*)\" \"([^\"]*)\" ([\\d.]+) ([\\d.-]+)$"
    );

    private final ObjectMapper objectMapper;

    public NginxLogParser() {
        this.objectMapper = new ObjectMapper();
        this.objectMapper.registerModule(new JavaTimeModule());
    }

    public NginxLog parse(String logLine) {
        try {
            JsonNode jsonNode = objectMapper.readTree(logLine);
            
            if (jsonNode.has("message")) {
                String message = jsonNode.get("message").asText();
                return parseAccessLog(message, jsonNode);
            }
            
            return parseJsonLog(jsonNode);
        } catch (Exception e) {
            LOG.warn("Failed to parse log line, trying regex: {}", e.getMessage());
            return parseAccessLog(logLine, null);
        }
    }

    private NginxLog parseJsonLog(JsonNode jsonNode) {
        NginxLog.NginxLogBuilder builder = NginxLog.builder();
        
        if (jsonNode.has("@timestamp")) {
            builder.timestamp(Instant.parse(jsonNode.get("@timestamp").asText()));
        }
        if (jsonNode.has("log_type")) {
            builder.logType(jsonNode.get("log_type").asText());
        }
        
        return builder.build();
    }

    private NginxLog parseAccessLog(String message, JsonNode additionalFields) {
        Matcher matcher = ACCESS_LOG_PATTERN.matcher(message.trim());
        
        if (!matcher.matches()) {
            LOG.debug("Log line does not match pattern: {}", message);
            return null;
        }

        try {
            return NginxLog.builder()
                    .remoteAddr(matcher.group(1))
                    .remoteUser("".equals(matcher.group(2)) ? null : matcher.group(2))
                    .timestamp(parseNginxTimestamp(matcher.group(3)))
                    .method(matcher.group(4))
                    .uri(matcher.group(5))
                    .protocol(matcher.group(6))
                    .status(Integer.parseInt(matcher.group(7)))
                    .bodyBytesSent(Long.parseLong(matcher.group(8)))
                    .httpReferer("".equals(matcher.group(9)) ? null : matcher.group(9))
                    .httpUserAgent("".equals(matcher.group(10)) ? null : matcher.group(10))
                    .httpXForwardedFor("".equals(matcher.group(11)) ? null : matcher.group(11))
                    .requestTime(Double.parseDouble(matcher.group(12)))
                    .upstreamResponseTime("-".equals(matcher.group(13)) ? 0.0 : Double.parseDouble(matcher.group(13)))
                    .logType(additionalFields != null && additionalFields.has("log_type") 
                            ? additionalFields.get("log_type").asText() : "nginx-access")
                    .build();
        } catch (Exception e) {
            LOG.error("Error parsing access log: {}", e.getMessage());
            return null;
        }
    }

    private Instant parseNginxTimestamp(String timestampStr) {
        try {
            return ZonedDateTime.parse(timestampStr, NGINX_DATE_FORMAT).toInstant();
        } catch (Exception e) {
            LOG.warn("Failed to parse timestamp: {}", timestampStr);
            return Instant.now();
        }
    }
}
