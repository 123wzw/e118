package com.loganalysis.utils;

import org.apache.flink.api.common.JobExecutionResult;
import org.apache.flink.api.common.restartstrategy.RestartStrategies;
import org.apache.flink.api.common.time.Time;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.CheckpointingMode;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.util.MiniClusterWithClientResource;
import org.junit.ClassRule;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.concurrent.TimeUnit;

public class ExactlyOnceValidator {
    private static final Logger LOG = LoggerFactory.getLogger(ExactlyOnceValidator.class);

    @ClassRule
    public static MiniClusterWithClientResource flinkCluster =
            new MiniClusterWithClientResource(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberSlotsPerTaskManager(2)
                            .setNumberTaskManagers(1)
                            .build());

    public static void validateCheckpointConfiguration(StreamExecutionEnvironment env) {
        LOG.info("Validating Exactly-Once configuration...");
        
        CheckpointingMode checkpointingMode = env.getCheckpointConfig().getCheckpointingMode();
        if (checkpointingMode != CheckpointingMode.EXACTLY_ONCE) {
            throw new IllegalStateException(
                    "Checkpointing mode must be EXACTLY_ONCE, but was: " + checkpointingMode);
        }
        LOG.info("✓ Checkpointing mode is EXACTLY_ONCE");

        if (env.getCheckpointConfig().getCheckpointInterval() <= 0) {
            throw new IllegalStateException("Checkpointing is not enabled");
        }
        LOG.info("✓ Checkpointing is enabled");

        if (env.getCheckpointConfig().isExternalizedCheckpointsEnabled()) {
            LOG.info("✓ Externalized checkpoints are enabled");
        } else {
            LOG.warn("Externalized checkpoints are not enabled (recovery after cancel will fail)");
        }

        RestartStrategies.RestartStrategyConfiguration restartStrategy = 
                env.getRestartStrategy();
        if (restartStrategy instanceof RestartStrategies.FailureRateRestartStrategyConfiguration ||
            restartStrategy instanceof RestartStrategies.FixedDelayRestartStrategyConfiguration) {
            LOG.info("✓ Restart strategy is configured properly");
        } else {
            LOG.warn("Restart strategy may not be properly configured for failure recovery");
        }

        LOG.info("Exactly-Once configuration validation completed!");
    }

    public static StreamExecutionEnvironment createTestEnv() {
        Configuration conf = new Configuration();
        StreamExecutionEnvironment env = StreamExecutionEnvironment.createLocalEnvironmentWithWebUI(conf);

        env.enableCheckpointing(5000, CheckpointingMode.EXACTLY_ONCE);
        env.getCheckpointConfig().setCheckpointTimeout(30000);
        env.getCheckpointConfig().setMinPauseBetweenCheckpoints(2000);
        env.getCheckpointConfig().enableExternalizedCheckpoints(
                org.apache.flink.streaming.api.environment.CheckpointConfig.ExternalizedCheckpointCleanup.RETAIN_ON_CANCELLATION);
        env.getCheckpointConfig().enableUnalignedCheckpoints(true);

        env.setRestartStrategy(RestartStrategies.failureRateRestart(
                3,
                Time.of(5, TimeUnit.MINUTES),
                Time.of(5, TimeUnit.SECONDS)
        ));

        return env;
    }

    public static void printJobMetrics(JobExecutionResult result) {
        LOG.info("Job completed successfully!");
        LOG.info("Job runtime: {} ms", result.getNetRuntime());
        
        result.getAllAccumulatorResults().forEach((name, value) -> {
            LOG.info("Accumulator [{}]: {}", name, value);
        });
    }

    private ExactlyOnceValidator() {
    }
}
