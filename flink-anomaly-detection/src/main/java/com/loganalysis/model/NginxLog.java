package com.loganalysis.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.time.Instant;
import java.util.Map;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class NginxLog implements Serializable {
    private String remoteAddr;
    private String remoteUser;
    private Instant timestamp;
    private String request;
    private String method;
    private String uri;
    private String protocol;
    private int status;
    private long bodyBytesSent;
    private String httpReferer;
    private String httpUserAgent;
    private String httpXForwardedFor;
    private double requestTime;
    private double upstreamResponseTime;
    private String logType;
    private Map<String, Object> additionalFields;
}
