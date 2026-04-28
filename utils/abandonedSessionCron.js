const sessionHeartbeatService = require("../modules/candidateScreening/services/sessionHeartbeat.service");
const { system, error, info } = require("./logger");

/**
 * Abandoned Session Cron Job
 * Periodically checks for and auto-submits abandoned exam sessions
 */

let cronInterval = null;
let isRunning = false;

// Configuration - can be overridden via environment variables
const CRON_INTERVAL_MS = parseInt(
  process.env.ABANDONED_SESSION_CRON_INTERVAL || 2 * 60 * 1000
); // 2 minutes default
const INITIAL_DELAY_MS = 30000; // 30 seconds - let server fully start

/**
 * Start the abandoned session cron job
 * Should be called once during server startup
 */
function startAbandonedSessionCron() {
  if (cronInterval) {
    system("⚠️ Abandoned session cron already running", {
      interval: `${Math.round(CRON_INTERVAL_MS / 1000)}s`,
    });
    return;
  }

  system("🚀 Starting abandoned session cron job", {
    intervalMs: CRON_INTERVAL_MS,
    intervalMinutes: Math.round(CRON_INTERVAL_MS / 60000),
    initialDelayMs: INITIAL_DELAY_MS,
  });

  // Initial run after delay (let server fully start and DB connect)
  setTimeout(async () => {
    system("🔄 Running initial abandoned session check...");
    await runCronJob();
  }, INITIAL_DELAY_MS);

  // Then run at the configured interval
  cronInterval = setInterval(async () => {
    await runCronJob();
  }, CRON_INTERVAL_MS);

  // Handle graceful shutdown
  process.on("SIGTERM", () => {
    stopAbandonedSessionCron();
  });

  process.on("SIGINT", () => {
    stopAbandonedSessionCron();
  });
}

/**
 * Execute the cron job
 * Processes all abandoned sessions in the current batch
 */
async function runCronJob() {
  // Prevent overlapping runs
  if (isRunning) {
    info(
      "⏳ Abandoned session cron still running from previous iteration, skipping"
    );
    return;
  }

  isRunning = true;
  const startTime = Date.now();

  try {
    const result = await sessionHeartbeatService.processAbandonedSessions();

    const duration = Date.now() - startTime;

    if (result.processed > 0) {
      const submitted = result.sessions.filter(
        (s) => s.status === "submitted"
      ).length;
      const failed = result.sessions.filter(
        (s) => s.status === "failed"
      ).length;

      system("✅ Abandoned session cron completed", {
        processed: result.processed,
        submitted,
        failed,
        durationMs: duration,
      });

      // Log individual failures for debugging
      result.sessions
        .filter((s) => s.status === "failed")
        .forEach((s) => {
          error("❌ Failed to auto-submit session", {
            candidateScreeningId: s.id,
            error: s.error,
          });
        });
    } else {
      // Only log periodically when there's nothing to process (avoid log spam)
      // Log every 10th run (approximately every 20 minutes)
      if (Math.random() < 0.1) {
        info("🔄 Abandoned session cron: no stale sessions found", {
          durationMs: duration,
        });
      }
    }
  } catch (err) {
    error("❌ Abandoned session cron job failed", {
      error: err.message,
      stack: err.stack,
    });
  } finally {
    isRunning = false;
  }
}

/**
 * Stop the cron job (for graceful shutdown)
 */
function stopAbandonedSessionCron() {
  if (cronInterval) {
    clearInterval(cronInterval);
    cronInterval = null;
    system("🛑 Stopped abandoned session cron job");
  }
}

/**
 * Get cron job status (for monitoring/health checks)
 * @returns {Object} Cron job status
 */
function getCronStatus() {
  return {
    running: cronInterval !== null,
    isProcessing: isRunning,
    intervalMs: CRON_INTERVAL_MS,
    intervalMinutes: Math.round(CRON_INTERVAL_MS / 60000),
    heartbeatTimeoutMs: parseInt(
      process.env.HEARTBEAT_TIMEOUT_MS || 3 * 60 * 1000
    ),
    heartbeatTimeoutMinutes: Math.round(
      parseInt(process.env.HEARTBEAT_TIMEOUT_MS || 3 * 60 * 1000) / 60000
    ),
  };
}

/**
 * Manually trigger the cron job (for testing/debugging)
 * @returns {Object} Processing results
 */
async function triggerManually() {
  system("🔧 Manually triggering abandoned session check");
  return await sessionHeartbeatService.processAbandonedSessions();
}

module.exports = {
  startAbandonedSessionCron,
  stopAbandonedSessionCron,
  getCronStatus,
  triggerManually,
};
