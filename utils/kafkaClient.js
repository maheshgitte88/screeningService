/**
 * Kafka Client Singleton for Screening Service
 * High-throughput optimized Kafka producer and consumer management
 *
 * @module KafkaClient
 * @version 2.0.0 - Optimized for throughput
 */

const { Kafka, Partitioners, logLevel, CompressionTypes } = require("kafkajs");
const { info, error, system } = require("./logger");

// Topic constants
const TOPICS = {
  ANALYSIS_REQUESTS: "screening.analysis.requests",
  SUMMARY_REQUESTS: "screening.summary.requests",
  ANALYSIS_RESULTS: "screening.analysis.results",
  ANALYSIS_FAILURES: "screening.analysis.failures",
  SUMMARY_RESULTS: "screening.summary.results",
};

// High-throughput configuration
const PRODUCER_CONFIG = {
  createPartitioner: Partitioners.DefaultPartitioner,
  allowAutoTopicCreation: false,
  transactionTimeout: 30000,
  idempotent: true, // Ensure exactly-once semantics
  maxInFlightRequests: 5, // Parallel requests per connection
  // Wait for all in-sync replicas to acknowledge. Combined with broker-side
  // min.insync.replicas>=2 and replication.factor>=2, prevents acknowledged
  // analysis/summary requests from being lost when a broker dies.
  acks: -1,
  retry: {
    initialRetryTime: 100,
    retries: 8,
    maxRetryTime: 30000,
  },
};

const CONSUMER_CONFIG = {
  sessionTimeout: 60000,
  rebalanceTimeout: 60000,
  heartbeatInterval: 3000,
  maxBytesPerPartition: 10485760, // 10MB
  maxWaitTimeInMs: 100, // Low latency
  minBytes: 1,
  maxBytes: 52428800, // 50MB batch
};

// Per-worker max in-flight handler invocations from a single batch. Result
// handlers do MongoDB writes plus a possible summary trigger; keep this in
// the same order of magnitude as the partition count so a single batch can
// keep the worker busy without overwhelming the DB connection pool.
const MAX_CONCURRENT_RESULT_HANDLERS = parseInt(
  process.env.MAX_CONCURRENT_RESULT_HANDLERS || "10",
  10,
);

/**
 * Bounded concurrency primitive. Returns a function that, when called with an
 * async fn, queues it and runs at most `max` concurrently.
 */
const createConcurrencyLimit = (max) => {
  let running = 0;
  const queue = [];
  const next = () => {
    if (running >= max || queue.length === 0) return;
    running++;
    const { fn, resolve, reject } = queue.shift();
    Promise.resolve()
      .then(fn)
      .then(
        (val) => {
          running--;
          resolve(val);
          next();
        },
        (err) => {
          running--;
          reject(err);
          next();
        },
      );
  };
  return (fn) =>
    new Promise((resolve, reject) => {
      queue.push({ fn, resolve, reject });
      next();
    });
};

// Singleton state
let kafka = null;
let producer = null;
let resultConsumer = null;
let failureConsumer = null;
let initialized = false;
let isShuttingDown = false;

/**
 * Initialize Kafka client with high-throughput settings
 */
const initializeKafka = async () => {
  if (initialized) {
    system("Kafka already initialized");
    return { kafka, producer };
  }

  const clientId = `${process.env.KAFKA_CLIENT_ID || "screening-service"}-${
    process.pid
  }`;
  const brokers = (process.env.KAFKA_BROKERS || "localhost:9092")
    .split(",")
    .map((b) => b.trim());

  system("Initializing Kafka client", {
    clientId,
    brokers,
    pid: process.pid,
  });

  kafka = new Kafka({
    clientId,
    brokers,
    logLevel: logLevel.WARN,
    connectionTimeout: 10000,
    requestTimeout: 30000,
    retry: {
      initialRetryTime: 100,
      retries: 8,
      maxRetryTime: 30000,
      factor: 2,
    },
  });

  // Create high-throughput producer with compression
  producer = kafka.producer(PRODUCER_CONFIG);

  await producer.connect();
  system("Kafka producer connected with high-throughput config");

  initialized = true;
  return { kafka, producer };
};

/**
 * Start result and failure consumers with optimized settings
 */
const startConsumers = async (handlers) => {
  if (!initialized) {
    await initializeKafka();
  }

  // Batch handlers are preferred when supplied: they bulk-write the DB once
  // per Kafka batch instead of once per message. Per-message handlers stay as
  // a fallback for callers that haven't migrated.
  const { onResult, onFailure, onResultBatch, onFailureBatch } = handlers;
  const instanceId = `${process.pid}-${Date.now()}`;

  // Result consumer with unique group per instance for scaling
  resultConsumer = kafka.consumer({
    groupId:
      process.env.KAFKA_RESULT_CONSUMER_GROUP || "screening-results-consumer",
    ...CONSUMER_CONFIG,
  });

  await resultConsumer.connect();

  // FIXED: Changed 'topic' to 'topics' (array)
  await resultConsumer.subscribe({
    topics: [TOPICS.ANALYSIS_RESULTS, TOPICS.SUMMARY_RESULTS],
    fromBeginning: false,
  });

  const resultLimit = createConcurrencyLimit(MAX_CONCURRENT_RESULT_HANDLERS);

  await resultConsumer.run({
    partitionsConsumedConcurrently: 6,
    autoCommit: false,
    eachBatchAutoResolve: false,
    eachBatch: async ({
      batch,
      resolveOffset,
      heartbeat,
      commitOffsetsIfNecessary,
      isRunning,
      isStale,
    }) => {
      if (isShuttingDown) return;

      // Parse the whole batch up front. Unparseable messages are logged and
      // skipped — their offsets still advance so the partition keeps moving.
      const parsed = [];
      for (const message of batch.messages) {
        if (!isRunning() || isStale()) break;
        try {
          parsed.push({
            message,
            value: JSON.parse(message.value.toString()),
          });
        } catch (parseErr) {
          error("Failed to parse Kafka result message", {
            topic: batch.topic,
            partition: batch.partition,
            offset: message.offset,
            error: parseErr.message,
          });
          resolveOffset(message.offset);
        }
      }

      // Prefer the batch handler (single bulk DB write per batch). Fall back
      // to fan-out per-message if a batch handler wasn't wired.
      try {
        if (typeof onResultBatch === "function") {
          info("Processing result batch", {
            topic: batch.topic,
            partition: batch.partition,
            size: parsed.length,
          });
          await onResultBatch(parsed.map((p) => p.value));
        } else if (typeof onResult === "function") {
          await Promise.allSettled(
            parsed.map(({ value }) =>
              resultLimit(async () => {
                try {
                  await onResult(value);
                } catch (err) {
                  error("Error in onResult", { error: err.message });
                }
              }),
            ),
          );
        }
      } catch (err) {
        // Batch-level error is logged; we still advance offsets so we don't
        // re-deliver the whole batch indefinitely. Handlers should be
        // idempotent and swallow their own per-item errors.
        error("Error in result batch handler", {
          topic: batch.topic,
          partition: batch.partition,
          error: err.message,
          stack: err.stack,
        });
      }

      for (const { message } of parsed) {
        resolveOffset(message.offset);
      }
      try {
        await heartbeat();
      } catch (_) {
        // non-fatal
      }
      await commitOffsetsIfNecessary();
    },
  });

  system("Kafka result consumer started", {
    topics: [TOPICS.ANALYSIS_RESULTS, TOPICS.SUMMARY_RESULTS],
    maxConcurrentHandlers: MAX_CONCURRENT_RESULT_HANDLERS,
  });

  // Failure consumer
  failureConsumer = kafka.consumer({
    groupId:
      process.env.KAFKA_FAILURE_CONSUMER_GROUP || "screening-failures-consumer",
    ...CONSUMER_CONFIG,
  });

  await failureConsumer.connect();

  await failureConsumer.subscribe({
    topics: [TOPICS.ANALYSIS_FAILURES],
    fromBeginning: false,
  });

  const failureLimit = createConcurrencyLimit(
    Math.max(2, Math.floor(MAX_CONCURRENT_RESULT_HANDLERS / 2)),
  );

  await failureConsumer.run({
    partitionsConsumedConcurrently: 3,
    autoCommit: false,
    eachBatchAutoResolve: false,
    eachBatch: async ({
      batch,
      resolveOffset,
      heartbeat,
      commitOffsetsIfNecessary,
      isRunning,
      isStale,
    }) => {
      if (isShuttingDown) return;

      const parsed = [];
      for (const message of batch.messages) {
        if (!isRunning() || isStale()) break;
        try {
          parsed.push({
            message,
            value: JSON.parse(message.value.toString()),
          });
        } catch (parseErr) {
          error("Failed to parse Kafka failure message", {
            topic: batch.topic,
            partition: batch.partition,
            offset: message.offset,
            error: parseErr.message,
          });
          resolveOffset(message.offset);
        }
      }

      try {
        if (typeof onFailureBatch === "function") {
          info("Processing failure batch", {
            topic: batch.topic,
            partition: batch.partition,
            size: parsed.length,
          });
          await onFailureBatch(parsed.map((p) => p.value));
        } else if (typeof onFailure === "function") {
          await Promise.allSettled(
            parsed.map(({ value }) =>
              failureLimit(async () => {
                try {
                  await onFailure(value);
                } catch (err) {
                  error("Error in onFailure", { error: err.message });
                }
              }),
            ),
          );
        }
      } catch (err) {
        error("Error in failure batch handler", {
          topic: batch.topic,
          partition: batch.partition,
          error: err.message,
          stack: err.stack,
        });
      }

      for (const { message } of parsed) {
        resolveOffset(message.offset);
      }
      try {
        await heartbeat();
      } catch (_) {
        // non-fatal
      }
      await commitOffsetsIfNecessary();
    },
  });

  system("Kafka failure consumer started", {
    topics: [TOPICS.ANALYSIS_FAILURES],
  });
};

/**
 * Get producer instance
 */
const getProducer = async () => {
  if (!initialized) {
    await initializeKafka();
  }
  return producer;
};

/**
 * Send message with retry and compression
 */
const sendWithRetry = async (topic, key, value, retries = 3) => {
  for (let attempt = 1; attempt <= retries; attempt++) {
    try {
      await producer.send({
        topic,
        compression: CompressionTypes.GZIP,
        messages: [{ key, value: JSON.stringify(value) }],
      });
      return true;
    } catch (err) {
      error(`Kafka send attempt ${attempt} failed`, {
        topic,
        error: err.message,
      });
      if (attempt === retries) throw err;
      await new Promise((r) => setTimeout(r, Math.pow(2, attempt) * 100));
    }
  }
};

/**
 * Batch send messages for high throughput
 */
const sendBatch = async (topic, messages) => {
  await producer.send({
    topic,
    compression: CompressionTypes.GZIP,
    messages: messages.map((m) => ({
      key: m.key,
      value: JSON.stringify(m.value),
    })),
  });
};

/**
 * Graceful shutdown
 */
const shutdown = async () => {
  if (isShuttingDown) return;
  isShuttingDown = true;

  system("Shutting down Kafka client");

  try {
    if (producer) await producer.disconnect();
    if (resultConsumer) await resultConsumer.disconnect();
    if (failureConsumer) await failureConsumer.disconnect();
    system("Kafka client shutdown complete");
  } catch (err) {
    error("Error during Kafka shutdown", { error: err.message });
  }
};

/**
 * Health check
 */
const isHealthy = () => {
  return initialized && !isShuttingDown;
};

// Handle process termination
process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

module.exports = {
  initializeKafka,
  startConsumers,
  getProducer,
  sendWithRetry,
  sendBatch,
  shutdown,
  isHealthy,
  TOPICS,
};
