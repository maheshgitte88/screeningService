/**
 * Kafka Consumer Handlers for Screening Service
 * Handles analysis results and failures from response-analysis-service
 *
 * Preserves existing functionality:
 * - updateQuestionProcessingStatus
 * - checkAndTriggerSummaryIfComplete
 * - errorLoggingService.logProcessingError
 *
 * @module KafkaConsumerHandlers
 * @version 2.0.0 - Refactored for Kafka-only operation
 */

const { info, error, system } = require("./logger");
const {
  errorLoggingService,
} = require("../modules/reprocessing/services/errorLogging.service");
const {
  updateQuestionProcessingStatus,
  checkAndTriggerSummaryIfComplete,
  bulkUpdateQuestionProcessingStatuses,
  bulkCheckAndTriggerSummaryIfComplete,
} = require("./processingStatusHelpers");

/**
 * Initialize consumer handlers (no longer requires processor injection)
 */
const initializeConsumerHandlers = () => {
  system("Kafka consumer handlers initialized");
};

/**
 * Handle successful analysis result
 * @param {Object} result - Analysis result from Kafka
 */
const handleAnalysisResult = async (result) => {
  const {
    correlationId,
    success,
    jobType,
    candidateScreeningId,
    questionId,
    skillName,
    type,
    isReprocessed,
  } = result;

  info("Processing analysis result", {
    correlationId,
    success,
    jobType,
    candidateScreeningId,
    questionId,
  });

  try {
    if (success) {
      // Update question processing status - COMPLETED
      await updateQuestionProcessingStatus(
        candidateScreeningId,
        questionId,
        "completed",
        null,
        type || jobType.replace("-analysis", ""),
        skillName
      );

      info("Question status updated to completed", {
        candidateScreeningId,
        questionId,
      });

      // Check if all questions are done and trigger summary
      await checkAndTriggerSummaryIfComplete(
        candidateScreeningId,
        isReprocessed
      );
    }
  } catch (err) {
    error("Error handling analysis result", {
      correlationId,
      error: err.message,
      stack: err.stack,
    });
    throw err;
  }
};

/**
 * Handle analysis failure
 * @param {Object} failure - Failure data from Kafka
 */
const handleAnalysisFailure = async (failure) => {
  const {
    correlationId,
    jobType,
    candidateScreeningId,
    questionId,
    skillName,
    type,
    errorMessage,
    errorCode,
    stackTrace,
    reprocessable,
    originalRequest,
    isReprocessed,
  } = failure;

  info("Processing analysis failure", {
    correlationId,
    jobType,
    candidateScreeningId,
    questionId,
    errorMessage,
  });

  try {
    // Log to screening_failed_jobs collection for reprocessing
    await errorLoggingService.logProcessingError({
      error: { message: errorMessage, code: errorCode },
      candidateScreeningId,
      questionId,
      questionType: type || jobType.replace("-analysis", ""),
      skillName,
      jobType,
      processingStage: "kafka_analysis",
      stackTrace,
      additionalContext: {
        correlationId,
        reprocessable,
        originalRequest: {
          ...originalRequest,
          // Remove large data fields
          code: originalRequest?.code ? "[REDACTED]" : undefined,
          candidateAnswer: originalRequest?.candidateAnswer
            ? "[REDACTED]"
            : undefined,
        },
      },
    });

    info("Logged failure to screening_failed_jobs", {
      candidateScreeningId,
      questionId,
      jobType,
    });

    // Update question processing status - FAILED
    await updateQuestionProcessingStatus(
      candidateScreeningId,
      questionId,
      "failed",
      errorMessage,
      type || jobType.replace("-analysis", ""),
      skillName
    );

    info("Question status updated to failed", {
      candidateScreeningId,
      questionId,
    });

    // Still check for summary trigger (summary can proceed with failed questions)
    // This allows partial results to be included in summary
    await checkAndTriggerSummaryIfComplete(candidateScreeningId, isReprocessed);
  } catch (err) {
    error("Error handling analysis failure", {
      correlationId,
      error: err.message,
      stack: err.stack,
    });
    throw err;
  }
};

/**
 * Handle summary result (success or failure)
 * @param {Object} result - Summary result from Kafka
 */
const handleSummaryResult = async (result) => {
  const {
    correlationId,
    success,
    candidateScreeningId,
    screeningAssessmentId,
    errorMessage,
  } = result;

  info("Processing summary result", {
    correlationId,
    success,
    candidateScreeningId,
  });

  if (success) {
    info("Summary generated successfully", {
      candidateScreeningId,
      screeningAssessmentId,
    });
  } else {
    error("Summary generation failed", {
      candidateScreeningId,
      errorMessage,
    });

    // Log summary failure
    await errorLoggingService.logProcessingError({
      error: { message: errorMessage },
      candidateScreeningId,
      questionId: "summary",
      questionType: "summary",
      skillName: null,
      jobType: "summary-generation",
      processingStage: "kafka_summary",
      additionalContext: { correlationId, screeningAssessmentId },
    });
  }
};

/**
 * Combined result handler (routes to appropriate handler)
 */
const onResult = async (result) => {
  if (result.jobType === "summary" || result.summaryGenerated !== undefined) {
    await handleSummaryResult(result);
  } else {
    await handleAnalysisResult(result);
  }
};

/**
 * Combined failure handler
 */
const onFailure = async (failure) => {
  await handleAnalysisFailure(failure);
};

/**
 * Batch handler for the result topics. Processes all messages in one Kafka
 * batch with a single bulk DB write and a single completion check per
 * candidate, instead of N findOne+updateOne+find calls per message.
 *
 * Summary results are routed through the per-message handler (cheap, no DB
 * fan-out) and analysis results are bulked.
 */
const onResultBatch = async (results) => {
  if (!Array.isArray(results) || results.length === 0) return;

  const summaryResults = [];
  const analysisUpdates = [];
  const completionChecks = [];

  for (const r of results) {
    if (r.jobType === "summary" || r.summaryGenerated !== undefined) {
      summaryResults.push(r);
      continue;
    }
    if (!r.success) continue; // legacy parity: only act on success here
    if (!r.candidateScreeningId || !r.questionId) continue;

    analysisUpdates.push({
      candidateScreeningId: r.candidateScreeningId,
      questionId: r.questionId,
      status: "completed",
      errorMsg: null,
      type: r.type || (r.jobType ? r.jobType.replace("-analysis", "") : null),
      skillName: r.skillName,
    });
    completionChecks.push({
      candidateScreeningId: r.candidateScreeningId,
      isReprocessed: r.isReprocessed,
    });
  }

  try {
    await bulkUpdateQuestionProcessingStatuses(analysisUpdates);
    await bulkCheckAndTriggerSummaryIfComplete(completionChecks);

    // Summary results just log; do them in parallel after the bulk path.
    await Promise.all(summaryResults.map(handleSummaryResult));

    info("Processed result batch", {
      total: results.length,
      analysis: analysisUpdates.length,
      summary: summaryResults.length,
    });
  } catch (err) {
    error("Error in onResultBatch", { error: err.message, stack: err.stack });
  }
};

/**
 * Batch handler for the failure topic. Logs all failures, bulk-updates
 * statuses, and runs deduplicated completion checks.
 */
const onFailureBatch = async (failures) => {
  if (!Array.isArray(failures) || failures.length === 0) return;

  const updates = [];
  const completionChecks = [];

  // Log each failure to the failed-jobs collection. These calls are
  // independent and safe to fan out in parallel.
  await Promise.all(
    failures.map(async (failure) => {
      try {
        await errorLoggingService.logProcessingError({
          error: {
            message: failure.errorMessage,
            code: failure.errorCode,
          },
          candidateScreeningId: failure.candidateScreeningId,
          questionId: failure.questionId,
          questionType:
            failure.type ||
            (failure.jobType ? failure.jobType.replace("-analysis", "") : null),
          skillName: failure.skillName,
          jobType: failure.jobType,
          processingStage: "kafka_analysis",
          stackTrace: failure.stackTrace,
          additionalContext: {
            correlationId: failure.correlationId,
            reprocessable: failure.reprocessable,
            originalRequest: {
              ...failure.originalRequest,
              code: failure.originalRequest?.code ? "[REDACTED]" : undefined,
              candidateAnswer: failure.originalRequest?.candidateAnswer
                ? "[REDACTED]"
                : undefined,
            },
          },
        });
      } catch (err) {
        error("Error logging failure to screening_failed_jobs", {
          correlationId: failure.correlationId,
          error: err.message,
        });
      }
    }),
  );

  for (const failure of failures) {
    if (!failure.candidateScreeningId || !failure.questionId) continue;
    updates.push({
      candidateScreeningId: failure.candidateScreeningId,
      questionId: failure.questionId,
      status: "failed",
      errorMsg: failure.errorMessage,
      type:
        failure.type ||
        (failure.jobType ? failure.jobType.replace("-analysis", "") : null),
      skillName: failure.skillName,
    });
    completionChecks.push({
      candidateScreeningId: failure.candidateScreeningId,
      isReprocessed: failure.isReprocessed,
    });
  }

  try {
    await bulkUpdateQuestionProcessingStatuses(updates);
    await bulkCheckAndTriggerSummaryIfComplete(completionChecks);
    info("Processed failure batch", { count: failures.length });
  } catch (err) {
    error("Error in onFailureBatch", { error: err.message, stack: err.stack });
  }
};

module.exports = {
  initializeConsumerHandlers,
  handleAnalysisResult,
  handleAnalysisFailure,
  handleSummaryResult,
  onResult,
  onFailure,
  onResultBatch,
  onFailureBatch,
};
