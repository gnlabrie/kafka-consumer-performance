package com.example.kafkaconsumertest.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import org.springframework.util.unit.DataSize;

import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Root typed configuration for the Kafka consumer test tool.
 */
@ConfigurationProperties(prefix = "kafka-consumer-test")
public class KafkaConsumerTestProperties {

    private ExecutionMode executionMode = ExecutionMode.RUN;
    private RunProperties run = new RunProperties();
    private ConnectionProperties connection = new ConnectionProperties();
    private TopicsProperties topics = new TopicsProperties();
    private GroupProperties group = new GroupProperties();
    private WorkersProperties workers = new WorkersProperties();
    private SecurityProperties security = new SecurityProperties();
    private SubscriptionProperties subscription = new SubscriptionProperties();
    private ConsumerProperties consumer = new ConsumerProperties();
    private OffsetsProperties offsets = new OffsetsProperties();
    private ProcessingProperties processing = new ProcessingProperties();
    private CommitProperties commit = new CommitProperties();
    private StopProperties stop = new StopProperties();
    private StatisticsProperties statistics = new StatisticsProperties();
    private SummaryProperties summary = new SummaryProperties();
    private ValidationProperties validation = new ValidationProperties();

    public ExecutionMode getExecutionMode() {
        return executionMode;
    }

    public void setExecutionMode(final ExecutionMode executionMode) {
        this.executionMode = executionMode;
    }

    public RunProperties getRun() {
        return run;
    }

    public void setRun(final RunProperties run) {
        this.run = run;
    }

    public ConnectionProperties getConnection() {
        return connection;
    }

    public void setConnection(final ConnectionProperties connection) {
        this.connection = connection;
    }

    public TopicsProperties getTopics() {
        return topics;
    }

    public void setTopics(final TopicsProperties topics) {
        this.topics = topics;
    }

    public GroupProperties getGroup() {
        return group;
    }

    public void setGroup(final GroupProperties group) {
        this.group = group;
    }

    public WorkersProperties getWorkers() {
        return workers;
    }

    public void setWorkers(final WorkersProperties workers) {
        this.workers = workers;
    }

    public SecurityProperties getSecurity() {
        return security;
    }

    public void setSecurity(final SecurityProperties security) {
        this.security = security;
    }

    public SubscriptionProperties getSubscription() {
        return subscription;
    }

    public void setSubscription(final SubscriptionProperties subscription) {
        this.subscription = subscription;
    }

    public ConsumerProperties getConsumer() {
        return consumer;
    }

    public void setConsumer(final ConsumerProperties consumer) {
        this.consumer = consumer;
    }

    public OffsetsProperties getOffsets() {
        return offsets;
    }

    public void setOffsets(final OffsetsProperties offsets) {
        this.offsets = offsets != null ? offsets : new OffsetsProperties();
    }

    public ProcessingProperties getProcessing() {
        return processing;
    }

    public void setProcessing(final ProcessingProperties processing) {
        this.processing = processing;
    }

    public CommitProperties getCommit() {
        return commit;
    }

    public void setCommit(final CommitProperties commit) {
        this.commit = commit;
    }

    public StopProperties getStop() {
        return stop;
    }

    public void setStop(final StopProperties stop) {
        this.stop = stop;
    }

    public StatisticsProperties getStatistics() {
        return statistics;
    }

    public void setStatistics(final StatisticsProperties statistics) {
        this.statistics = statistics;
    }

    public SummaryProperties getSummary() {
        return summary;
    }

    public void setSummary(final SummaryProperties summary) {
        this.summary = summary;
    }

    public ValidationProperties getValidation() {
        return validation;
    }

    public void setValidation(final ValidationProperties validation) {
        this.validation = validation;
    }

    /**
     * Run metadata and tagging.
     */
    public static final class RunProperties {

        private String name;
        private String description;
        private List<String> tags = new ArrayList<>();

        public String getName() {
            return name;
        }

        public void setName(final String name) {
            this.name = name;
        }

        public String getDescription() {
            return description;
        }

        public void setDescription(final String description) {
            this.description = description;
        }

        public List<String> getTags() {
            return tags;
        }

        public void setTags(final List<String> tags) {
            this.tags = tags != null ? new ArrayList<>(tags) : new ArrayList<>();
        }
    }

    /**
     * Broker connection settings.
     */
    public static final class ConnectionProperties {

        private List<String> bootstrapServers = new ArrayList<>();
        private String clientIdPrefix;

        public List<String> getBootstrapServers() {
            return bootstrapServers;
        }

        public void setBootstrapServers(final List<String> bootstrapServers) {
            this.bootstrapServers = bootstrapServers != null ? new ArrayList<>(bootstrapServers) : new ArrayList<>();
        }

        /**
         * Accepts a comma-separated bootstrap server list for YAML convenience.
         *
         * @param bootstrapServers comma-separated broker addresses
         */
        public void setBootstrapServers(final String bootstrapServers) {
            this.bootstrapServers = new ArrayList<>();
            if (bootstrapServers == null || bootstrapServers.isBlank()) {
                return;
            }
            for (final String server : bootstrapServers.split(",")) {
                final String trimmed = server.trim();
                if (!trimmed.isEmpty()) {
                    this.bootstrapServers.add(trimmed);
                }
            }
        }

        public String getClientIdPrefix() {
            return clientIdPrefix;
        }

        public void setClientIdPrefix(final String clientIdPrefix) {
            this.clientIdPrefix = clientIdPrefix;
        }
    }

    /**
     * Topic names, pattern, or explicit partition assignments.
     */
    public static final class TopicsProperties {

        private List<String> topics = new ArrayList<>();
        private String topicPattern;
        private List<TopicPartitionAssignment> assignments = new ArrayList<>();

        public List<String> getTopics() {
            return topics;
        }

        public void setTopics(final List<String> topics) {
            this.topics = topics != null ? new ArrayList<>(topics) : new ArrayList<>();
        }

        public String getTopicPattern() {
            return topicPattern;
        }

        public void setTopicPattern(final String topicPattern) {
            this.topicPattern = topicPattern;
        }

        public List<TopicPartitionAssignment> getAssignments() {
            return assignments;
        }

        public void setAssignments(final List<TopicPartitionAssignment> assignments) {
            this.assignments = assignments != null ? new ArrayList<>(assignments) : new ArrayList<>();
        }
    }

    /**
     * Consumer group identifier.
     */
    public static final class GroupProperties {

        private String groupId;

        public String getGroupId() {
            return groupId;
        }

        public void setGroupId(final String groupId) {
            this.groupId = groupId;
        }
    }

    /**
     * Worker thread pool sizing.
     */
    public static final class WorkersProperties {

        private int count = 1;

        public int getCount() {
            return count;
        }

        public void setCount(final int count) {
            this.count = count;
        }
    }

    /**
     * Kafka client security configuration.
     */
    public static final class SecurityProperties {

        private SecurityMode mode = SecurityMode.PLAINTEXT;
        private Path truststorePath;
        private String truststorePassword;
        private Path keystorePath;
        private String keystorePassword;
        private String keyPassword;
        private String endpointIdentificationAlgorithm = "https";
        private Path keytabPath;
        private String principal;
        private boolean useTicketCache;
        private String serviceName = "kafka";
        private String jaasConfig;

        public SecurityMode getMode() {
            return mode;
        }

        public void setMode(final SecurityMode mode) {
            this.mode = mode;
        }

        public Path getTruststorePath() {
            return truststorePath;
        }

        public void setTruststorePath(final Path truststorePath) {
            this.truststorePath = truststorePath;
        }

        public void setTruststorePath(final String truststorePath) {
            this.truststorePath = truststorePath != null && !truststorePath.isBlank()
                    ? Paths.get(truststorePath)
                    : null;
        }

        public String getTruststorePassword() {
            return truststorePassword;
        }

        public void setTruststorePassword(final String truststorePassword) {
            this.truststorePassword = truststorePassword;
        }

        public Path getKeystorePath() {
            return keystorePath;
        }

        public void setKeystorePath(final Path keystorePath) {
            this.keystorePath = keystorePath;
        }

        public void setKeystorePath(final String keystorePath) {
            this.keystorePath = keystorePath != null && !keystorePath.isBlank()
                    ? Paths.get(keystorePath)
                    : null;
        }

        public String getKeystorePassword() {
            return keystorePassword;
        }

        public void setKeystorePassword(final String keystorePassword) {
            this.keystorePassword = keystorePassword;
        }

        public String getKeyPassword() {
            return keyPassword;
        }

        public void setKeyPassword(final String keyPassword) {
            this.keyPassword = keyPassword;
        }

        public String getEndpointIdentificationAlgorithm() {
            return endpointIdentificationAlgorithm;
        }

        public void setEndpointIdentificationAlgorithm(final String endpointIdentificationAlgorithm) {
            this.endpointIdentificationAlgorithm = endpointIdentificationAlgorithm;
        }

        public Path getKeytabPath() {
            return keytabPath;
        }

        public void setKeytabPath(final Path keytabPath) {
            this.keytabPath = keytabPath;
        }

        public void setKeytabPath(final String keytabPath) {
            this.keytabPath = keytabPath != null && !keytabPath.isBlank()
                    ? Paths.get(keytabPath)
                    : null;
        }

        public String getPrincipal() {
            return principal;
        }

        public void setPrincipal(final String principal) {
            this.principal = principal;
        }

        public boolean isUseTicketCache() {
            return useTicketCache;
        }

        public void setUseTicketCache(final boolean useTicketCache) {
            this.useTicketCache = useTicketCache;
        }

        public String getServiceName() {
            return serviceName;
        }

        public void setServiceName(final String serviceName) {
            this.serviceName = serviceName;
        }

        public String getJaasConfig() {
            return jaasConfig;
        }

        public void setJaasConfig(final String jaasConfig) {
            this.jaasConfig = jaasConfig;
        }
    }

    /**
     * Subscription mode and partition assignment strategy.
     */
    public static final class SubscriptionProperties {

        private SubscriptionMode mode = SubscriptionMode.TOPICS;
        private AssignmentStrategy assignmentStrategy = AssignmentStrategy.RANGE;

        public SubscriptionMode getMode() {
            return mode;
        }

        public void setMode(final SubscriptionMode mode) {
            this.mode = mode;
        }

        public AssignmentStrategy getAssignmentStrategy() {
            return assignmentStrategy;
        }

        public void setAssignmentStrategy(final AssignmentStrategy assignmentStrategy) {
            this.assignmentStrategy = assignmentStrategy;
        }
    }

    /**
     * Native Kafka consumer client properties.
     */
    public static final class ConsumerProperties {

        private int maxPollRecords = 500;
        private Duration maxPollInterval = Duration.ofMinutes(5);
        private Duration sessionTimeout = Duration.ofSeconds(45);
        private Duration heartbeatInterval = Duration.ofSeconds(3);
        private DataSize fetchMinBytes = DataSize.ofBytes(1);
        private Duration fetchMaxWait = Duration.ofMillis(500);
        private AutoOffsetReset autoOffsetReset = AutoOffsetReset.LATEST;
        private boolean enableAutoCommit;
        private Map<String, String> additionalProperties = new HashMap<>();

        public int getMaxPollRecords() {
            return maxPollRecords;
        }

        public void setMaxPollRecords(final int maxPollRecords) {
            this.maxPollRecords = maxPollRecords;
        }

        public Duration getMaxPollInterval() {
            return maxPollInterval;
        }

        public void setMaxPollInterval(final Duration maxPollInterval) {
            this.maxPollInterval = maxPollInterval;
        }

        public Duration getSessionTimeout() {
            return sessionTimeout;
        }

        public void setSessionTimeout(final Duration sessionTimeout) {
            this.sessionTimeout = sessionTimeout;
        }

        public Duration getHeartbeatInterval() {
            return heartbeatInterval;
        }

        public void setHeartbeatInterval(final Duration heartbeatInterval) {
            this.heartbeatInterval = heartbeatInterval;
        }

        public DataSize getFetchMinBytes() {
            return fetchMinBytes;
        }

        public void setFetchMinBytes(final DataSize fetchMinBytes) {
            this.fetchMinBytes = fetchMinBytes;
        }

        public AutoOffsetReset getAutoOffsetReset() {
            return autoOffsetReset;
        }

        public void setAutoOffsetReset(final AutoOffsetReset autoOffsetReset) {
            this.autoOffsetReset = autoOffsetReset;
        }

        public Duration getFetchMaxWait() {
            return fetchMaxWait;
        }

        public void setFetchMaxWait(final Duration fetchMaxWait) {
            this.fetchMaxWait = fetchMaxWait;
        }

        public boolean isEnableAutoCommit() {
            return enableAutoCommit;
        }

        public void setEnableAutoCommit(final boolean enableAutoCommit) {
            this.enableAutoCommit = enableAutoCommit;
        }

        public Map<String, String> getAdditionalProperties() {
            return additionalProperties;
        }

        public void setAdditionalProperties(final Map<String, String> additionalProperties) {
            this.additionalProperties = additionalProperties != null
                    ? new HashMap<>(additionalProperties)
                    : new HashMap<>();
        }
    }

    /**
     * Processing delay simulation settings.
     */
    public static final class ProcessingProperties {

        private ProcessingMode mode = ProcessingMode.NONE;
        private ProcessingScope scope = ProcessingScope.PER_RECORD;
        private Duration fixedDelay;
        private VariableDelayProperties variable = new VariableDelayProperties();

        public ProcessingMode getMode() {
            return mode;
        }

        public void setMode(final ProcessingMode mode) {
            this.mode = mode;
        }

        public ProcessingScope getScope() {
            return scope;
        }

        public void setScope(final ProcessingScope scope) {
            this.scope = scope;
        }

        public Duration getFixedDelay() {
            return fixedDelay;
        }

        public void setFixedDelay(final Duration fixedDelay) {
            this.fixedDelay = fixedDelay;
        }

        public VariableDelayProperties getVariable() {
            return variable;
        }

        public void setVariable(final VariableDelayProperties variable) {
            this.variable = variable != null ? variable : new VariableDelayProperties();
        }
    }

    /**
     * Variable delay distribution parameters.
     */
    public static final class VariableDelayProperties {

        private Duration min;
        private Duration max;
        private Duration mean;
        private Duration stdDev;
        private DelayDistribution distribution;
        private Long seed;

        public Duration getMin() {
            return min;
        }

        public void setMin(final Duration min) {
            this.min = min;
        }

        public Duration getMax() {
            return max;
        }

        public void setMax(final Duration max) {
            this.max = max;
        }

        public Duration getMean() {
            return mean;
        }

        public void setMean(final Duration mean) {
            this.mean = mean;
        }

        public Duration getStdDev() {
            return stdDev;
        }

        public void setStdDev(final Duration stdDev) {
            this.stdDev = stdDev;
        }

        public DelayDistribution getDistribution() {
            return distribution;
        }

        public void setDistribution(final DelayDistribution distribution) {
            this.distribution = distribution;
        }

        public Long getSeed() {
            return seed;
        }

        public void setSeed(final Long seed) {
            this.seed = seed;
        }
    }

    /**
     * Per-run starting offset policy (independent of commit strategy).
     */
    public static final class OffsetsProperties {

        private InitialOffsetPosition initialPosition = InitialOffsetPosition.COMMITTED;

        public InitialOffsetPosition getInitialPosition() {
            return initialPosition;
        }

        public void setInitialPosition(final InitialOffsetPosition initialPosition) {
            this.initialPosition = initialPosition;
        }
    }

    /**
     * Offset commit strategy and timing.
     */
    public static final class CommitProperties {

        private CommitMode mode = CommitMode.NONE;
        private Duration interval;
        private boolean commitOnRevoke = true;
        private boolean finalSyncCommit = true;

        public CommitMode getMode() {
            return mode;
        }

        public void setMode(final CommitMode mode) {
            this.mode = mode;
        }

        public Duration getInterval() {
            return interval;
        }

        public void setInterval(final Duration interval) {
            this.interval = interval;
        }

        public boolean isCommitOnRevoke() {
            return commitOnRevoke;
        }

        public void setCommitOnRevoke(final boolean commitOnRevoke) {
            this.commitOnRevoke = commitOnRevoke;
        }

        public boolean isFinalSyncCommit() {
            return finalSyncCommit;
        }

        public void setFinalSyncCommit(final boolean finalSyncCommit) {
            this.finalSyncCommit = finalSyncCommit;
        }
    }

    /**
     * Run termination condition.
     */
    public static final class StopProperties {

        private StopMode mode = StopMode.DURATION;
        private Duration duration;
        private Long recordCount;
        private Duration idleTimeout;
        private boolean drainCurrentBatch = true;

        public StopMode getMode() {
            return mode;
        }

        public void setMode(final StopMode mode) {
            this.mode = mode;
        }

        public Duration getDuration() {
            return duration;
        }

        public void setDuration(final Duration duration) {
            this.duration = duration;
        }

        public Long getRecordCount() {
            return recordCount;
        }

        public void setRecordCount(final Long recordCount) {
            this.recordCount = recordCount;
        }

        public Duration getIdleTimeout() {
            return idleTimeout;
        }

        public void setIdleTimeout(final Duration idleTimeout) {
            this.idleTimeout = idleTimeout;
        }

        public boolean isDrainCurrentBatch() {
            return drainCurrentBatch;
        }

        public void setDrainCurrentBatch(final boolean drainCurrentBatch) {
            this.drainCurrentBatch = drainCurrentBatch;
        }
    }

    /**
     * Statistics collection and CSV output settings.
     */
    public static final class StatisticsProperties {

        private boolean enabled = true;
        private Path outputDirectory = Paths.get("output");
        private int queueCapacity = 100_000;
        private boolean shutdownOnOverflow = true;
        private boolean captureProducerHeaders = true;

        public boolean isEnabled() {
            return enabled;
        }

        public void setEnabled(final boolean enabled) {
            this.enabled = enabled;
        }

        public Path getOutputDirectory() {
            return outputDirectory;
        }

        public void setOutputDirectory(final Path outputDirectory) {
            this.outputDirectory = outputDirectory;
        }

        public void setOutputDirectory(final String outputDirectory) {
            this.outputDirectory = outputDirectory != null && !outputDirectory.isBlank()
                    ? Paths.get(outputDirectory)
                    : Paths.get("output");
        }

        public int getQueueCapacity() {
            return queueCapacity;
        }

        public void setQueueCapacity(final int queueCapacity) {
            this.queueCapacity = queueCapacity;
        }

        public boolean isShutdownOnOverflow() {
            return shutdownOnOverflow;
        }

        public void setShutdownOnOverflow(final boolean shutdownOnOverflow) {
            this.shutdownOnOverflow = shutdownOnOverflow;
        }

        public boolean isCaptureProducerHeaders() {
            return captureProducerHeaders;
        }

        public void setCaptureProducerHeaders(final boolean captureProducerHeaders) {
            this.captureProducerHeaders = captureProducerHeaders;
        }
    }

    /**
     * Run summary output settings.
     */
    public static final class SummaryProperties {

        private boolean consoleEnabled = true;
        private boolean jsonEnabled = true;
        private String jsonFilename = "summary.json";

        public boolean isConsoleEnabled() {
            return consoleEnabled;
        }

        public void setConsoleEnabled(final boolean consoleEnabled) {
            this.consoleEnabled = consoleEnabled;
        }

        public boolean isJsonEnabled() {
            return jsonEnabled;
        }

        public void setJsonEnabled(final boolean jsonEnabled) {
            this.jsonEnabled = jsonEnabled;
        }

        public String getJsonFilename() {
            return jsonFilename;
        }

        public void setJsonFilename(final String jsonFilename) {
            this.jsonFilename = jsonFilename;
        }
    }

    /**
     * Cross-field validation behavior.
     */
    public static final class ValidationProperties {

        private PollIntervalRiskAction pollIntervalRiskAction = PollIntervalRiskAction.WARN;

        public PollIntervalRiskAction getPollIntervalRiskAction() {
            return pollIntervalRiskAction;
        }

        public void setPollIntervalRiskAction(final PollIntervalRiskAction pollIntervalRiskAction) {
            this.pollIntervalRiskAction = pollIntervalRiskAction;
        }
    }
}
