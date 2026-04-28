const { getNativeDB } = require("../../../loaders/nativeMongoDB");
const { ObjectId } = require("mongodb");
const { error: logError, warn, info } = require("../../../utils/logger");
const { v4: uuidv4 } = require("uuid");

/**
 * Comprehensive Error Logging Service
 * Captures all processing failures with full context for debugging and reprocessing
 */
class ErrorLoggingService {
  constructor() {
    this.errorCollection = "screening_failed_jobs";
    this.maxErrorDetailsSize = 50000; // 50KB max for error details
  }

  /**
   * Log a processing error with full context
   */
  async logProcessingError({
    error,
    candidateScreeningId,
    questionId,
    questionType,
    skillName,
    jobType,
    jobId,
    correlationId,
    requestId,
    serviceName = "candidate-screening-service",
    processingStage,
    jobData,
    retryAttempt,
    maxRetries,
    httpResponse,
    stackTrace,
    additionalContext = {},
  }) {
    try {
      const { helper } = await getNativeDB();
      const errorId = uuidv4();
      const timestamp = new Date();

      const errorRecord = {
        _id: errorId,
        timestamp,
        candidateScreeningId: candidateScreeningId
          ? candidateScreeningId instanceof ObjectId
            ? candidateScreeningId
            : new ObjectId(candidateScreeningId)
          : null,
        questionId: questionId
          ? questionId instanceof ObjectId
            ? questionId
            : new ObjectId(questionId)
          : null,
        questionType,
        skillName,
        jobType,
        jobId: jobId?.toString() || null,
        correlationId: correlationId || uuidv4(),
        requestId: requestId || null,
        serviceName,
        processingStage,
        errorMessage: this.truncateString(
          error?.message || String(error),
          1000
        ),
        errorName: error?.name || "UnknownError",
        errorCode: error?.code || null,
        stackTrace: this.truncateString(
          stackTrace || error?.stack || new Error().stack,
          this.maxErrorDetailsSize
        ),
        retryAttempt: retryAttempt || 0,
        maxRetries: maxRetries || null,
        jobData: this.sanitizeJobData(jobData),
        httpResponse: httpResponse
          ? {
              status: httpResponse.status,
              statusText: httpResponse.statusText,
              data: this.truncateString(
                JSON.stringify(httpResponse.data || {}),
                5000
              ),
            }
          : null,
        additionalContext: this.sanitizeContext(additionalContext),
        status: "failed",
        reprocessable: this.isReprocessable(error, processingStage),
        requiresManualReview: this.requiresManualReview(error, processingStage),
        environment: process.env.NODE_ENV || "development",
        workerId: process.pid,
        hostname: require("os").hostname(),
        reprocessed: false,
        reprocessedAt: null,
        reprocessedBy: null,
        reprocessAttempts: 0,
      };

      await helper.insertWithRetry(this.errorCollection, errorRecord);

      logError(`[${jobType}] Processing error logged`, {
        errorId,
        candidateScreeningId: candidateScreeningId?.toString(),
        questionId: questionId?.toString(),
        questionType,
        processingStage,
        errorMessage: errorRecord.errorMessage,
        reprocessable: errorRecord.reprocessable,
      });

      return errorId;
    } catch (loggingError) {
      logError("CRITICAL: Failed to log processing error", {
        originalError: error?.message,
        loggingError: loggingError.message,
        candidateScreeningId: candidateScreeningId?.toString(),
        questionId: questionId?.toString(),
      });
      return null;
    }
  }

  /**
   * Get errors for a specific candidate
   */
  async getCandidateErrors(candidateScreeningId, options = {}) {
    try {
      const { helper } = await getNativeDB();
      const queryId =
        candidateScreeningId instanceof ObjectId
          ? candidateScreeningId
          : new ObjectId(candidateScreeningId);

      const query = { candidateScreeningId: queryId };

      if (options.status) {
        query.status = options.status;
      }

      if (options.questionType) {
        query.questionType = options.questionType;
      }

      if (options.reprocessable !== undefined) {
        query.reprocessable = options.reprocessable;
      }

      const errors = await helper.findWithRetry(this.errorCollection, query, {
        sort: { timestamp: -1 },
        limit: options.limit || 100,
      });

      return errors || [];
    } catch (err) {
      logError("Failed to get candidate errors", {
        error: err.message,
        candidateScreeningId: candidateScreeningId?.toString(),
      });
      return [];
    }
  }

  /**
   * Get reprocessable errors
   */
  async getReprocessableErrors(filters = {}) {
    try {
      const { helper } = await getNativeDB();

      const query = {
        reprocessable: true,
        reprocessed: false,
        status: "failed",
      };

      if (filters.questionType) {
        query.questionType = filters.questionType;
      }

      if (filters.candidateScreeningId) {
        query.candidateScreeningId = new ObjectId(filters.candidateScreeningId);
      }

      if (filters.since) {
        query.timestamp = { $gte: new Date(filters.since) };
      }

      const errors = await helper.findWithRetry(this.errorCollection, query, {
        sort: { timestamp: -1 },
        limit: filters.limit || 100,
      });

      return errors || [];
    } catch (err) {
      logError("Failed to get reprocessable errors", {
        error: err.message,
      });
      return [];
    }
  }

  /**
   * Mark error as reprocessed
   */
  async markAsReprocessed(errorId, reprocessedBy = "external-service") {
    try {
      const { helper } = await getNativeDB();

      await helper.updateWithRetry(
        this.errorCollection,
        { _id: errorId },
        {
          $set: {
            reprocessed: true,
            reprocessedAt: new Date(),
            reprocessedBy,
          },
          $inc: { reprocessAttempts: 1 },
        }
      );

      info("Error marked as reprocessed", { errorId, reprocessedBy });
      return true;
    } catch (err) {
      logError("Failed to mark error as reprocessed", {
        error: err.message,
        errorId,
      });
      return false;
    }
  }

  // Helper methods
  truncateString(str, maxLength) {
    if (!str) return null;
    const string = String(str);
    return string.length > maxLength
      ? string.substring(0, maxLength) + "...[truncated]"
      : string;
  }

  sanitizeJobData(jobData) {
    if (!jobData) return null;

    try {
      const sanitized = { ...jobData };
      delete sanitized.password;
      delete sanitized.token;
      delete sanitized.apiKey;

      if (sanitized.code && sanitized.code.length > 10000) {
        sanitized.code = sanitized.code.substring(0, 10000) + "...[truncated]";
      }

      if (
        sanitized.candidateAnswer &&
        sanitized.candidateAnswer.length > 10000
      ) {
        sanitized.candidateAnswer =
          sanitized.candidateAnswer.substring(0, 10000) + "...[truncated]";
      }

      const jsonString = JSON.stringify(sanitized);
      if (jsonString.length > this.maxErrorDetailsSize) {
        return JSON.parse(jsonString.substring(0, this.maxErrorDetailsSize));
      }

      return sanitized;
    } catch (err) {
      return { error: "Failed to sanitize job data", message: err.message };
    }
  }

  sanitizeContext(context) {
    if (!context || typeof context !== "object") return null;

    try {
      const jsonString = JSON.stringify(context);
      if (jsonString.length > 10000) {
        return { error: "Context too large", size: jsonString.length };
      }
      return context;
    } catch (err) {
      return { error: "Failed to sanitize context", message: err.message };
    }
  }

  isReprocessable(error, processingStage) {
    const nonReprocessableErrors = [
      "Invalid questionId",
      "Invalid candidateScreeningId",
      "Question not found",
      "Candidate not found",
      "Invalid jobRoleId format",
    ];

    const errorMessage = error?.message || String(error);

    if (nonReprocessableErrors.some((msg) => errorMessage.includes(msg))) {
      return false;
    }

    if (processingStage === "status-update") {
      return false;
    }

    return true;
  }

  requiresManualReview(error, processingStage) {
    const errorMessage = error?.message || String(error);

    const manualReviewErrors = [
      "Invalid questionId",
      "Invalid candidateScreeningId",
      "Data corruption",
      "Database connection",
    ];

    return (
      manualReviewErrors.some((msg) => errorMessage.includes(msg)) ||
      processingStage === "status-update"
    );
  }
}

const errorLoggingService = new ErrorLoggingService();

module.exports = {
  ErrorLoggingService,
  errorLoggingService,
};
