/**
 * Processing Status Helpers
 * Standalone utility functions for question processing status management
 * Extracted from jobQueueBullMQ.js for Kafka-only operation
 *
 * @module ProcessingStatusHelpers
 * @version 1.0.0
 */

const { getNativeDB } = require("../loaders/nativeMongoDB");
const { ObjectId } = require("mongodb");
const { job, error } = require("./logger");

/**
 * Update question processing status in database
 * @param {string|ObjectId} candidateScreeningId - Candidate screening ID
 * @param {string} questionId - Question ID
 * @param {string} status - Status: 'completed' | 'failed'
 * @param {string|null} errorMsg - Error message if failed
 * @param {string|null} type - Question type
 * @param {string|null} skillName - Skill name
 */
async function updateQuestionProcessingStatus(
  candidateScreeningId,
  questionId,
  status,
  errorMsg,
  type,
  skillName
) {
  try {
    const { helper } = await getNativeDB();
    const questionIdStr = questionId?.toString();

    const updateFields = {
      [`questionProcessingDetails.${questionIdStr}.status`]: status,
      [`questionProcessingDetails.${questionIdStr}.completedAt`]: new Date(),
    };

    if (type) {
      updateFields[`questionProcessingDetails.${questionIdStr}.type`] = type;
    }
    if (skillName) {
      updateFields[`questionProcessingDetails.${questionIdStr}.skill`] =
        skillName;
    }
    if (errorMsg) {
      updateFields[`questionProcessingDetails.${questionIdStr}.error`] =
        errorMsg;
    }

    const queryId =
      candidateScreeningId instanceof ObjectId
        ? candidateScreeningId
        : new ObjectId(candidateScreeningId);

    // Check existing status to avoid duplicate counting
    const existingRecord = await helper.findWithRetry(
      "candidatescreeningresults",
      { candidateScreeningId: queryId },
      {
        projection: {
          [`questionProcessingDetails.${questionIdStr}.status`]: 1,
        },
      }
    );

    const existingStatus =
      existingRecord?.questionProcessingDetails?.[questionIdStr]?.status;
    const shouldIncrement =
      existingStatus !== "completed" && existingStatus !== "failed";

    const updateOperation = { $set: updateFields };

    if (shouldIncrement) {
      if (status === "completed") {
        updateOperation.$inc = { questionsProcessed: 1 };
      } else if (status === "failed") {
        updateOperation.$inc = { questionsFailedPermanently: 1 };
      }
    }

    await helper.updateWithRetry(
      "candidatescreeningresults",
      { candidateScreeningId: queryId },
      updateOperation
    );
  } catch (err) {
    error("Failed to update question processing status", {
      error: err.message,
      candidateScreeningId,
      questionId,
    });
  }
}

/**
 * Check if all questions are processed and trigger summary if complete
 * @param {string|ObjectId} candidateScreeningId - Candidate screening ID
 * @param {boolean} isReprocessed - Whether this is from reprocessing
 */
async function checkAndTriggerSummaryIfComplete(
  candidateScreeningId,
  isReprocessed = false
) {
  // Import here to avoid circular dependency
  const { addScreeningSummaryJob } = require("./kafkaPublisher");

  try {
    const { helper } = await getNativeDB();

    const queryId =
      candidateScreeningId instanceof ObjectId
        ? candidateScreeningId
        : new ObjectId(candidateScreeningId);

    const candidate = await helper.findWithRetry(
      "candidatescreeningresults",
      { candidateScreeningId: queryId },
      {
        projection: {
          questionsProcessed: 1,
          questionsFailedPermanently: 1,
          totalQuestionsToProcess: 1,
          summaryTriggered: 1,
          screeningAssessmentId: 1,
          releaseScoreImmediately: 1,
          // 💰 CREDIT BILLING: Fetch billing fields for summary
          clientId: 1,
          channelId: 1,
          jobId: 1,
        },
      }
    );

    if (!candidate || candidate.totalQuestionsToProcess == null) {
      return;
    }

    const processed =
      (candidate.questionsProcessed || 0) +
      (candidate.questionsFailedPermanently || 0);
    const isComplete = processed >= candidate.totalQuestionsToProcess;

    // Handle reprocessed questions - regenerate summary after all reprocessing is done
    if (isComplete && candidate.summaryTriggered && isReprocessed) {
      // Check if there are remaining reprocessable errors
      const remainingReprocessableErrors = await helper.findManyWithRetry(
        "screening_failed_jobs",
        {
          candidateScreeningId: candidateScreeningId.toString(),
          status: { $in: ["failed", "pending_retry"] },
          reprocessable: true,
          reprocessed: false,
        },
        { limit: 1 }
      );

      if (
        remainingReprocessableErrors &&
        remainingReprocessableErrors.length > 0
      ) {
        job("Summary regeneration skipped - reprocessable errors still exist", {
          candidateScreeningId: candidateScreeningId.toString(),
          remainingErrors: remainingReprocessableErrors.length,
          processed,
          totalQuestions: candidate.totalQuestionsToProcess,
        });
        return; // Wait for all reprocessable questions to be handled
      }

      // No remaining reprocessable errors - regenerate summary
      job("Regenerating summary after reprocessing - no remaining errors", {
        candidateScreeningId: candidateScreeningId.toString(),
        processed,
        totalQuestions: candidate.totalQuestionsToProcess,
      });

      // Reset summary flag to allow regeneration
      await helper.updateWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId: queryId },
        {
          $set: {
            summaryTriggered: false,
            summaryTriggeredAt: null,
            summaryTriggeredBy: null,
          },
        }
      );

      // Trigger summary regeneration
      await addScreeningSummaryJob({
        candidateScreeningId,
        screeningAssessmentId: candidate.screeningAssessmentId,
        releaseScoreImmediately: candidate.releaseScoreImmediately || false,
        triggeredBy: "reprocessing-completion",
        clientId: candidate.clientId,
        channelId: candidate.channelId,
        jobId: candidate.jobId,
      });

      await helper.updateWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId: queryId },
        {
          $set: {
            summaryTriggered: true,
            summaryTriggeredAt: new Date(),
            summaryTriggeredBy: "reprocessing-completion",
          },
        }
      );
      return;
    }

    // Original logic - trigger if not already triggered (first time)
    if (isComplete && !candidate.summaryTriggered) {
      job("All questions complete - triggering summary", {
        candidateScreeningId: candidateScreeningId.toString(),
        processed,
        totalQuestions: candidate.totalQuestionsToProcess,
      });

      await addScreeningSummaryJob({
        candidateScreeningId,
        screeningAssessmentId: candidate.screeningAssessmentId,
        releaseScoreImmediately: candidate.releaseScoreImmediately || false,
        triggeredBy: "auto-completion",
        clientId: candidate.clientId,
        channelId: candidate.channelId,
        jobId: candidate.jobId,
      });

      await helper.updateWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId: queryId },
        {
          $set: {
            summaryTriggered: true,
            summaryTriggeredAt: new Date(),
            summaryTriggeredBy: "auto-completion",
          },
        }
      );
    }
  } catch (err) {
    error("Error checking completion status", {
      error: err.message,
      candidateScreeningId,
    });
  }
}

/**
 * Bulk-update many question processing statuses across multiple candidates in
 * a single round trip. Replaces N findOne + N updateOne pairs (used by the
 * single-update helper above) with one find + one bulkWrite.
 *
 * Preserves the dedup rule from updateQuestionProcessingStatus: if a question
 * already has status "completed" or "failed", we re-set the fields but do NOT
 * re-increment questionsProcessed / questionsFailedPermanently — protects
 * against double-counting on Kafka redelivery.
 *
 * @param {Array<{
 *   candidateScreeningId: string|ObjectId,
 *   questionId: string,
 *   status: 'completed' | 'failed',
 *   errorMsg?: string,
 *   type?: string,
 *   skillName?: string,
 * }>} updates
 */
async function bulkUpdateQuestionProcessingStatuses(updates) {
  if (!Array.isArray(updates) || updates.length === 0) return;

  try {
    const { helper } = await getNativeDB();

    // Group by candidateScreeningId so each candidate produces one bulk op.
    const grouped = new Map();
    for (const u of updates) {
      const key = u.candidateScreeningId.toString();
      if (!grouped.has(key)) grouped.set(key, []);
      grouped.get(key).push(u);
    }

    const ids = [...grouped.keys()].map((id) => new ObjectId(id));

    // Project only the existing statuses we need for the dedup check.
    const projection = { candidateScreeningId: 1 };
    for (const [, items] of grouped) {
      for (const u of items) {
        projection[`questionProcessingDetails.${u.questionId}.status`] = 1;
      }
    }

    const existingDocs = await helper.findManyWithRetry(
      "candidatescreeningresults",
      { candidateScreeningId: { $in: ids } },
      { projection },
    );
    const existingMap = new Map(
      (existingDocs || []).map((d) => [d.candidateScreeningId.toString(), d]),
    );

    const bulkOps = [];
    const now = new Date();

    for (const [screeningIdStr, items] of grouped) {
      const existing = existingMap.get(screeningIdStr);
      const $set = {};
      let countCompleted = 0;
      let countFailed = 0;

      for (const u of items) {
        const qid = u.questionId.toString();
        const existingStatus =
          existing?.questionProcessingDetails?.[qid]?.status;
        const shouldIncrement =
          existingStatus !== "completed" && existingStatus !== "failed";

        $set[`questionProcessingDetails.${qid}.status`] = u.status;
        $set[`questionProcessingDetails.${qid}.completedAt`] = now;
        if (u.type) $set[`questionProcessingDetails.${qid}.type`] = u.type;
        if (u.skillName)
          $set[`questionProcessingDetails.${qid}.skill`] = u.skillName;
        if (u.errorMsg)
          $set[`questionProcessingDetails.${qid}.error`] = u.errorMsg;

        if (shouldIncrement) {
          if (u.status === "completed") countCompleted++;
          else if (u.status === "failed") countFailed++;
        }
      }

      const update = { $set };
      if (countCompleted > 0 || countFailed > 0) {
        update.$inc = {};
        if (countCompleted > 0) update.$inc.questionsProcessed = countCompleted;
        if (countFailed > 0)
          update.$inc.questionsFailedPermanently = countFailed;
      }

      bulkOps.push({
        updateOne: {
          filter: { candidateScreeningId: new ObjectId(screeningIdStr) },
          update,
        },
      });
    }

    if (bulkOps.length > 0) {
      await helper.bulkWrite("candidatescreeningresults", bulkOps);
    }
  } catch (err) {
    error("Failed to bulk-update question processing statuses", {
      error: err.message,
      count: updates.length,
    });
  }
}

/**
 * Run completion checks for a set of distinct candidateScreeningIds. Each ID
 * is checked at most once per call, even if the caller passes duplicates —
 * eliminates the redundant work that occurs when a single Kafka batch
 * contains multiple result messages for the same candidate.
 *
 * @param {Array<{ candidateScreeningId: string|ObjectId, isReprocessed?: boolean }>} items
 */
async function bulkCheckAndTriggerSummaryIfComplete(items) {
  if (!Array.isArray(items) || items.length === 0) return;

  // Deduplicate by candidateScreeningId. If any item for a candidate has
  // isReprocessed=true, treat the whole check as reprocessed (more permissive).
  const dedup = new Map();
  for (const item of items) {
    const key = item.candidateScreeningId.toString();
    const prev = dedup.get(key);
    dedup.set(key, {
      candidateScreeningId: item.candidateScreeningId,
      isReprocessed: Boolean(prev?.isReprocessed || item.isReprocessed),
    });
  }

  // The completion check publishes downstream and updates summaryTriggered;
  // keep the per-candidate helper intact and just call it once per unique ID.
  await Promise.all(
    [...dedup.values()].map((item) =>
      checkAndTriggerSummaryIfComplete(
        item.candidateScreeningId,
        item.isReprocessed,
      ),
    ),
  );
}

module.exports = {
  updateQuestionProcessingStatus,
  checkAndTriggerSummaryIfComplete,
  bulkUpdateQuestionProcessingStatuses,
  bulkCheckAndTriggerSummaryIfComplete,
};
