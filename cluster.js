// Load environment variables FIRST
require("dotenv").config();

const cluster = require("cluster");
const os = require("os");

/**
 * Cluster Configuration - HTTP Workers Only
 * All job processing is done via Kafka (response-analysis-service)
 *
 * Environment Variables:
 *   HTTP_WORKERS - Override number of HTTP workers (optional)
 *   NODE_ENV - production/development/staging
 *
 * @version 2.1.0 - Environment-based worker configuration
 */

const numCPUs = os.cpus().length;
const isProduction = process.env.NODE_ENV === "production";

// Allow environment override for worker count
// Default: production = half of CPUs (min 2), development = 1
const defaultWorkers = isProduction ? Math.max(2, Math.floor(numCPUs / 2)) : 1;
const HTTP_WORKERS = process.env.HTTP_WORKERS
  ? parseInt(process.env.HTTP_WORKERS, 10)
  : defaultWorkers;

if (cluster.isMaster || cluster.isPrimary) {
  console.log("==============================================");
  console.log("🚀 HireCorrecto Screening Service - Cluster Mode");
  console.log("==============================================");
  console.log(`💻 Available CPUs: ${numCPUs}`);
  console.log(`🌐 Environment: ${process.env.NODE_ENV || "development"}`);
  console.log(
    `📡 HTTP Workers: ${HTTP_WORKERS}${
      process.env.HTTP_WORKERS ? " (from env)" : " (auto)"
    }`
  );
  console.log(`🔗 Queue System: Kafka`);
  console.log("==============================================");

  // Fork HTTP workers
  for (let i = 0; i < HTTP_WORKERS; i++) {
    const worker = cluster.fork();
    console.log(`📡 Started HTTP Worker ${worker.process.pid}`);
  }

  // Handle worker exit - respawn
  cluster.on("exit", (worker, code, signal) => {
    console.log(`❌ Worker ${worker.process.pid} died (${signal || code})`);

    if (code !== 0 && !worker.exitedAfterDisconnect) {
      console.log("🔄 Respawning worker...");
      const newWorker = cluster.fork();
      console.log(`✅ New Worker started: ${newWorker.process.pid}`);
    }
  });

  // Graceful shutdown
  process.on("SIGTERM", () => {
    console.log("🛑 Master received SIGTERM, shutting down workers...");
    for (const id in cluster.workers) {
      cluster.workers[id].kill("SIGTERM");
    }
  });

  // Log cluster health periodically
  setInterval(() => {
    const workers = Object.values(cluster.workers).filter((w) => w);
    console.log(`📊 Cluster Health: ${workers.length} HTTP workers active`);
  }, 60000); // Every minute
} else {
  // Worker process - HTTP server
  console.log(`📡 Worker ${process.pid} starting as HTTP server...`);
  require("./app.js");

  // Start the Kafka result/failure consumer in EVERY worker. Workers share a
  // single consumer group, so KafkaJS distributes partitions across them and
  // a single worker death no longer halts result processing for the cluster.
  // Note: keep total worker count <= partition count of the result topics
  // (currently 6) to avoid idle consumers.
  setImmediate(async () => {
    await initializeKafkaResultConsumer();
  });
}

/**
 * Initialize Kafka consumer for receiving analysis results
 */
async function initializeKafkaResultConsumer() {
  try {
    const { startConsumers } = require("./utils/kafkaClient");
    const {
      onResult,
      onFailure,
      onResultBatch,
      onFailureBatch,
      initializeConsumerHandlers,
    } = require("./utils/kafkaConsumerHandlers");

    // Initialize handlers (no longer requires processor injection)
    initializeConsumerHandlers();

    // Pass batch handlers (preferred) plus per-message fallbacks. The consumer
    // calls onResultBatch / onFailureBatch when present so each Kafka batch
    // collapses to a single bulk DB write instead of N round-trips.
    await startConsumers({ onResult, onFailure, onResultBatch, onFailureBatch });
    console.log("🔗 Kafka result consumer started in HTTP worker");
  } catch (error) {
    console.error("❌ Failed to start Kafka consumer:", error.message);
    console.log("⚠️ Will continue with HTTP endpoints only");
  }
}
