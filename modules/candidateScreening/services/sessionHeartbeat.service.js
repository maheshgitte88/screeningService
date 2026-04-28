const { getNativeDB } = require("../../../loaders/nativeMongoDB");
const { ObjectId } = require("mongodb");
const { system, error, info } = require("../../../utils/logger");

/**
 * Session Heartbeat Service
 * Handles heartbeat updates and abandoned session detection with auto-submit
 */
class SessionHeartbeatService {
  constructor() {
    // Configuration - can be overridden via environment variables
    this.HEARTBEAT_TIMEOUT_MS = parseInt(
      process.env.HEARTBEAT_TIMEOUT_MS || 3 * 60 * 1000
    ); // 3 minutes default
    this.BATCH_SIZE = parseInt(process.env.ABANDONED_SESSION_BATCH_SIZE || 50);
  }

  /**
   * Update heartbeat timestamp for a candidate session
   * Called by frontend every 30 seconds during exam
   * @param {string} candidateScreeningId - The candidate screening ID
   * @param {boolean} browserClosing - True if this is a beforeunload beacon
   * @returns {Object} Success status and timestamp
   */
  async updateHeartbeat(candidateScreeningId, browserClosing = false) {
    try {
      const { helper } = await getNativeDB();

      const candidateScreeningObjectId =
        typeof candidateScreeningId === "string"
          ? new ObjectId(candidateScreeningId)
          : candidateScreeningId;

      const updateData = {
        lastHeartbeat: new Date(),
        lastHeartbeatBrowserClosing: browserClosing,
      };

      await helper.updateWithRetry(
        "candidatescreenings",
        { _id: candidateScreeningObjectId },
        { $set: updateData }
      );

      return {
        success: true,
        timestamp: new Date().toISOString(),
      };
    } catch (err) {
      error("Failed to update heartbeat", {
        candidateScreeningId:
          typeof candidateScreeningId === "string"
            ? candidateScreeningId
            : candidateScreeningId?.toString(),
        error: err.message,
      });
      throw err;
    }
  }

  /**
   * Find and auto-submit all abandoned sessions
   * Called by cron job every 2 minutes
   * @returns {Object} Processing results
   */
  async processAbandonedSessions() {
    try {
      const { helper } = await getNativeDB();
      const cutoffTime = new Date(Date.now() - this.HEARTBEAT_TIMEOUT_MS);

      // Find candidates who:
      // 1. Are in "Appearing" status
      // 2. Have a lastHeartbeat older than the timeout
      // 3. Have actually received at least one heartbeat (excludes old sessions without heartbeat)
      const abandonedSessions = await helper.findManyWithRetry(
        "candidatescreenings",
        {
          status: "Appearing",
          lastHeartbeat: {
            $exists: true,
            $ne: null,
            $lt: cutoffTime,
          },
        },
        {
          projection: {
            _id: 1,
            screeningAssessmentId: 1,
            jobApplicationId: 1,
            lastHeartbeat: 1,
          },
          limit: this.BATCH_SIZE,
        }
      );

      if (!abandonedSessions || abandonedSessions.length === 0) {
        return { processed: 0, sessions: [] };
      }

      system("🔍 Found abandoned sessions to auto-submit", {
        count: abandonedSessions.length,
        cutoffTime: cutoffTime.toISOString(),
        timeoutMinutes: Math.round(this.HEARTBEAT_TIMEOUT_MS / 60000),
      });

      const results = [];

      for (const session of abandonedSessions) {
        try {
          await this.autoSubmitSession(session);
          results.push({
            id: session._id.toString(),
            status: "submitted",
            lastHeartbeat: session.lastHeartbeat,
          });
          info("✅ Auto-submitted abandoned session", {
            candidateScreeningId: session._id.toString(),
          });
        } catch (err) {
          error("Failed to auto-submit abandoned session", {
            candidateScreeningId: session._id.toString(),
            error: err.message,
            stack: err.stack,
          });
          results.push({
            id: session._id.toString(),
            status: "failed",
            error: err.message,
          });
        }
      }

      return { processed: results.length, sessions: results };
    } catch (err) {
      error("Error processing abandoned sessions", {
        error: err.message,
        stack: err.stack,
      });
      throw err;
    }
  }

  /**
   * Auto-submit a single abandoned session with full processing
   * Calls the existing submitCandidateResult which triggers AI analysis, scoring, summary
   * @param {Object} session - The abandoned session document
   * @returns {Object} Success status
   */
  async autoSubmitSession(session) {
    const { helper } = await getNativeDB();
    const candidateScreeningId = session._id;

    system("🚀 Auto-submitting abandoned session", {
      candidateScreeningId: candidateScreeningId.toString(),
      lastHeartbeat: session.lastHeartbeat?.toISOString(),
    });

    // Get the full candidate screening document
    const candidateScreening = await helper.findWithRetry(
      "candidatescreenings",
      { _id: candidateScreeningId }
    );

    if (!candidateScreening) {
      throw new Error(`Candidate screening not found: ${candidateScreeningId}`);
    }

    // Double-check status hasn't changed (race condition protection)
    if (candidateScreening.status !== "Appearing") {
      info("Session status already changed, skipping auto-submit", {
        candidateScreeningId: candidateScreeningId.toString(),
        currentStatus: candidateScreening.status,
      });
      return { success: true, skipped: true };
    }

    // Get screening assessment for releaseScoreImmediately setting
    const screeningAssessment = await helper.findWithRetry(
      "screeningassessments",
      { _id: candidateScreening.screeningAssessmentId }
    );

    if (!screeningAssessment) {
      throw new Error(
        `Screening assessment not found for candidate: ${candidateScreeningId}`
      );
    }

    // Mark as auto-submitted before processing (for tracking/reporting)
    await helper.updateWithRetry(
      "candidatescreenings",
      { _id: candidateScreeningId },
      {
        $set: {
          submissionType: "auto",
          autoSubmittedAt: new Date(),
          autoSubmitReason: "heartbeat_timeout",
        },
      }
    );

    // Import and instantiate CandidateScreeningService here to avoid circular dependency
    const CandidateScreeningService = require("./candidateScreening.service");
    const candidateScreeningService = new CandidateScreeningService();

    // Call the existing submitCandidateResult service
    // This handles ALL processing: status update, AI analysis, scoring, summary
    await candidateScreeningService.submitCandidateResult(
      screeningAssessment._id,
      candidateScreeningId,
      screeningAssessment.releaseScoreImmediately || false
    );

    system("✅ Successfully auto-submitted abandoned session", {
      candidateScreeningId: candidateScreeningId.toString(),
      screeningAssessmentId: screeningAssessment._id.toString(),
    });

    return { success: true };
  }

  /**
   * Get heartbeat status for a candidate (for debugging/monitoring)
   * @param {string} candidateScreeningId - The candidate screening ID
   * @returns {Object} Heartbeat status
   */
  async getHeartbeatStatus(candidateScreeningId) {
    try {
      const { helper } = await getNativeDB();

      const candidateScreeningObjectId =
        typeof candidateScreeningId === "string"
          ? new ObjectId(candidateScreeningId)
          : candidateScreeningId;

      const session = await helper.findWithRetry(
        "candidatescreenings",
        { _id: candidateScreeningObjectId },
        {
          projection: {
            status: 1,
            lastHeartbeat: 1,
            lastHeartbeatBrowserClosing: 1,
            submissionType: 1,
            autoSubmittedAt: 1,
          },
        }
      );

      if (!session) {
        return { found: false };
      }

      const now = new Date();
      const lastHeartbeat = session.lastHeartbeat;
      const timeSinceHeartbeat = lastHeartbeat ? now - lastHeartbeat : null;

      return {
        found: true,
        status: session.status,
        lastHeartbeat: lastHeartbeat?.toISOString(),
        timeSinceHeartbeatMs: timeSinceHeartbeat,
        timeSinceHeartbeatSec: timeSinceHeartbeat
          ? Math.round(timeSinceHeartbeat / 1000)
          : null,
        isStale: timeSinceHeartbeat
          ? timeSinceHeartbeat > this.HEARTBEAT_TIMEOUT_MS
          : null,
        submissionType: session.submissionType,
        autoSubmittedAt: session.autoSubmittedAt?.toISOString(),
      };
    } catch (err) {
      error("Failed to get heartbeat status", {
        candidateScreeningId,
        error: err.message,
      });
      throw err;
    }
  }
}

module.exports = new SessionHeartbeatService();
