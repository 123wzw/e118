package com.loganalysis.sink;

import com.loganalysis.model.graph.GraphNode;
import com.loganalysis.model.graph.GraphRelationship;
import com.loganalysis.model.graph.RootCauseResult;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.streaming.api.functions.sink.RichSinkFunction;
import org.neo4j.driver.*;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Serializable;
import java.util.Map;
import java.util.concurrent.TimeUnit;

public class Neo4jSink extends RichSinkFunction<RootCauseResult> implements Serializable {
    private static final Logger LOG = LoggerFactory.getLogger(Neo4jSink.class);
    private static final long serialVersionUID = 1L;

    private final String uri;
    private final String username;
    private final String password;
    private final int batchSize;
    private final long batchTimeoutMs;

    private transient Driver driver;
    private transient Session session;
    private transient int pendingCount;
    private transient Transaction currentTx;
    private transient long lastFlushTime;

    public Neo4jSink(String uri, String username, String password) {
        this(uri, username, password, 50, 10000);
    }

    public Neo4jSink(String uri, String username, String password, int batchSize, long batchTimeoutMs) {
        this.uri = uri;
        this.username = username;
        this.password = password;
        this.batchSize = batchSize;
        this.batchTimeoutMs = batchTimeoutMs;
    }

    @Override
    public void open(Configuration parameters) {
        Config config = Config.builder()
                .withConnectionTimeout(30, TimeUnit.SECONDS)
                .withMaxConnectionPoolSize(10)
                .build();

        driver = GraphDatabase.driver(uri, AuthTokens.basic(username, password), config);
        session = driver.session(SessionConfig.forDatabase("neo4j"));
        pendingCount = 0;
        lastFlushTime = System.currentTimeMillis();

        initializeSchema();

        LOG.info("Neo4jSink opened, connected to: {}", uri);
    }

    private void initializeSchema() {
        try {
            session.run("CREATE CONSTRAINT IF NOT EXISTS FOR (n:Anomaly) REQUIRE n.id IS UNIQUE");
            session.run("CREATE CONSTRAINT IF NOT EXISTS FOR (n:LogSource) REQUIRE n.id IS UNIQUE");
            session.run("CREATE CONSTRAINT IF NOT EXISTS FOR (n:Pattern) REQUIRE n.id IS UNIQUE");
            session.run("CREATE CONSTRAINT IF NOT EXISTS FOR (n:ErrorCluster) REQUIRE n.id IS UNIQUE");
            session.run("CREATE CONSTRAINT IF NOT EXISTS FOR (n:User) REQUIRE n.id IS UNIQUE");
            LOG.debug("Neo4j schema constraints initialized");
        } catch (Exception e) {
            LOG.warn("Failed to initialize schema constraints: {}", e.getMessage());
        }
    }

    @Override
    public void invoke(RootCauseResult result, Context context) {
        if (currentTx == null) {
            currentTx = session.beginTransaction();
        }

        try {
            for (GraphNode node : result.getNodes()) {
                upsertNode(currentTx, node);
                pendingCount++;
            }

            for (GraphRelationship rel : result.getRelationships()) {
                createRelationship(currentTx, rel);
                pendingCount++;
            }

            if (pendingCount >= batchSize || 
                System.currentTimeMillis() - lastFlushTime >= batchTimeoutMs) {
                flush();
            }
        } catch (Exception e) {
            LOG.error("Failed to process root cause result: {}", e.getMessage());
            if (currentTx != null) {
                try {
                    currentTx.rollback();
                } catch (Exception ex) {
                    LOG.warn("Failed to rollback transaction: {}", ex.getMessage());
                }
                currentTx = null;
            }
        }
    }

    private void upsertNode(Transaction tx, GraphNode node) {
        String label = node.getLabel() != null ? node.getLabel() : "Node";
        String id = node.getId();
        String name = node.getName() != null ? node.getName() : id;
        String type = node.getType();

        Map<String, Object> properties = node.getProperties();
        properties.put("id", id);
        properties.put("name", name);
        if (type != null) {
            properties.put("type", type);
        }

        StringBuilder cypher = new StringBuilder();
        cypher.append("MERGE (n:").append(escapeLabel(label)).append(" {id: $id}) ");
        cypher.append("SET n.name = $name ");
        if (type != null) {
            cypher.append(", n.type = $type ");
        }

        for (String key : properties.keySet()) {
            if (!key.equals("id") && !key.equals("name") && !key.equals("type")) {
                cypher.append(", n.").append(escapeProperty(key)).append(" = $").append(key);
            }
        }

        tx.run(cypher.toString(), properties);
    }

    private void createRelationship(Transaction tx, GraphRelationship rel) {
        Map<String, Object> properties = new java.util.HashMap<>();
        properties.put("sourceId", rel.getSourceNodeId());
        properties.put("targetId", rel.getTargetNodeId());
        properties.put("weight", rel.getWeight());
        if (rel.getProperties() != null) {
            properties.putAll(rel.getProperties());
        }

        String cypher = 
            "MATCH (source {id: $sourceId}), (target {id: $targetId}) " +
            "MERGE (source)-[r:" + escapeLabel(rel.getRelationshipType()) + "]->(target) " +
            "SET r.weight = $weight";

        tx.run(cypher, properties);
    }

    private void flush() {
        if (currentTx != null && pendingCount > 0) {
            try {
                currentTx.commit();
                LOG.debug("Flushed {} pending operations to Neo4j", pendingCount);
            } catch (Exception e) {
                LOG.error("Failed to commit Neo4j transaction: {}", e.getMessage());
                try {
                    currentTx.rollback();
                } catch (Exception ex) {
                    LOG.warn("Failed to rollback: {}", ex.getMessage());
                }
            }
            currentTx = null;
            pendingCount = 0;
            lastFlushTime = System.currentTimeMillis();
        }
    }

    private String escapeLabel(String label) {
        return label.replaceAll("[^a-zA-Z0-9_]", "_");
    }

    private String escapeProperty(String key) {
        return key.replaceAll("[^a-zA-Z0-9_]", "_");
    }

    @Override
    public void close() {
        flush();

        if (session != null) {
            session.close();
            session = null;
        }
        if (driver != null) {
            driver.close();
            driver = null;
        }

        LOG.info("Neo4jSink closed");
    }
}
