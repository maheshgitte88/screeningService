const { errorLoggingService } = require("../services/errorLogging.service");
const { getNativeDB } = require("../../../loaders/nativeMongoDB");
const { ObjectId } = require("mongodb");
const {
  addSubjectiveAnalysisJob,
  addProgrammingAnalysisJob,
  addScreeningSummaryJob,
  addMediaAnalysisJob,
} = require("../../../utils/kafkaPublisher");
const { error: logError, info } = require("../../../utils/logger");

class ReprocessingController {
  /**
   * Get failed questions for a candidate
   * GET /api/reprocessing/failed-questions/:candidateScreeningId
   */
  async getFailedQuestions(req, res) {
    try {
      const { candidateScreeningId } = req.params;
      const { questionType, reprocessable } = req.query;

      info("Reprocessing request - get failed questions", {
        candidateScreeningId,
        userId: req.authenticatedUser.userId.toString(),
        userEmail: req.authenticatedUser.email,
        ip: req.ip,
        requestId: req.id,
      });

      const errors = await errorLoggingService.getCandidateErrors(
        candidateScreeningId,
        {
          questionType,
          reprocessable:
            reprocessable === "true"
              ? true
              : reprocessable === "false"
              ? false
              : undefined,
          limit: parseInt(req.query.limit) || 100,
        }
      );

      res.json({
        success: true,
        candidateScreeningId,
        totalErrors: errors.length,
        errors: errors.map((err) => ({
          errorId: err._id,
          timestamp: err.timestamp,
          questionId: err.questionId,
          questionType: err.questionType,
          skillName: err.skillName,
          jobType: err.jobType,
          errorMessage: err.errorMessage,
          processingStage: err.processingStage,
          reprocessable: err.reprocessable,
          requiresManualReview: err.requiresManualReview,
          reprocessed: err.reprocessed,
          reprocessAttempts: err.reprocessAttempts,
        })),
      });
    } catch (err) {
      logError("Failed to get failed questions", {
        error: err.message,
        candidateScreeningId: req.params.candidateScreeningId,
      });
      res.status(500).json({
        success: false,
        error: err.message,
      });
    }
  }

  /**
   * Get reprocessable errors
   * GET /api/reprocessing/reprocessable
   */
  async getReprocessableErrors(req, res) {
    try {
      const filters = {
        questionType: req.query.questionType,
        candidateScreeningId: req.query.candidateScreeningId,
        since: req.query.since ? new Date(req.query.since) : null,
        limit: parseInt(req.query.limit) || 100,
      };

      const errors = await errorLoggingService.getReprocessableErrors(filters);

      res.json({
        success: true,
        totalErrors: errors.length,
        errors: errors.map((err) => ({
          errorId: err._id,
          timestamp: err.timestamp,
          candidateScreeningId: err.candidateScreeningId,
          questionId: err.questionId,
          questionType: err.questionType,
          skillName: err.skillName,
          jobType: err.jobType,
          errorMessage: err.errorMessage,
          processingStage: err.processingStage,
          jobData: err.jobData,
          correlationId: err.correlationId,
        })),
      });
    } catch (err) {
      logError("Failed to get reprocessable errors", {
        error: err.message,
      });
      res.status(500).json({
        success: false,
        error: err.message,
      });
    }
  }

  /**
   * Get failed summaries for a candidate
   * GET /api/reprocessing/failed-summaries/:candidateScreeningId
   */
  async getFailedSummaries(req, res) {
    try {
      const { candidateScreeningId } = req.params;

      info("Reprocessing request - get failed summaries", {
        candidateScreeningId,
        userId: req.authenticatedUser.userId.toString(),
        userEmail: req.authenticatedUser.email,
        ip: req.ip,
        requestId: req.id,
      });

      const errors = await errorLoggingService.getCandidateErrors(
        candidateScreeningId,
        {
          questionType: "summary",
          reprocessable: true,
          limit: parseInt(req.query.limit) || 100,
        }
      );

      res.json({
        success: true,
        candidateScreeningId,
        totalErrors: errors.length,
        errors: errors.map((err) => ({
          errorId: err._id,
          timestamp: err.timestamp,
          candidateScreeningId: err.candidateScreeningId,
          jobType: err.jobType,
          errorMessage: err.errorMessage,
          processingStage: err.processingStage,
          reprocessable: err.reprocessable,
          requiresManualReview: err.requiresManualReview,
          reprocessed: err.reprocessed,
          reprocessAttempts: err.reprocessAttempts,
          jobData: err.jobData,
        })),
      });
    } catch (err) {
      logError("Failed to get failed summaries", {
        error: err.message,
        candidateScreeningId: req.params.candidateScreeningId,
      });
      res.status(500).json({
        success: false,
        error: err.message,
      });
    }
  }

  /**
   * Reprocess a specific question
   * POST /api/reprocessing/reprocess/:errorId
   */
  async reprocessQuestion(req, res) {
    try {
      const { errorId } = req.params;
      const { serviceName } = req.body;

      const reprocessedBy =
        serviceName ||
        req.authenticatedUser.email ||
        req.authenticatedUser.userId.toString();

      info("Reprocessing request initiated", {
        errorId,
        userId: req.authenticatedUser.userId.toString(),
        userEmail: req.authenticatedUser.email,
        reprocessedBy,
        ip: req.ip,
        requestId: req.id,
      });

      // Get error details
      const { helper } = await getNativeDB();
      const errorRecord = await helper.findWithRetry(
        "question_processing_errors",
        { _id: errorId }
      );

      if (!errorRecord) {
        return res.status(404).json({
          success: false,
          error: "Error record not found",
        });
      }

      if (!errorRecord.reprocessable) {
        return res.status(400).json({
          success: false,
          error: "This error is not reprocessable",
          requiresManualReview: errorRecord.requiresManualReview,
        });
      }

      // Get candidate data
      const candidate = await helper.findWithRetry(
        "candidatescreeningresults",
        {
          candidateScreeningId: errorRecord.candidateScreeningId,
        }
      );

      if (!candidate) {
        return res.status(404).json({
          success: false,
          error: "Candidate not found",
        });
      }

      // Reconstruct and queue job based on jobType
      let jobQueued = false;
      const correlationId = `reprocess-${Date.now()}-${Math.random()
        .toString(36)
        .substr(2, 9)}`;

      if (errorRecord.jobType === "subjective-analysis") {
        let questionData = null;
        for (const skill of candidate.skills || []) {
          if (skill.skill === errorRecord.skillName) {
            questionData = skill.subjective?.find(
              (q) => q._id.toString() === errorRecord.questionId.toString()
            );
            if (questionData) break;
          }
        }

        if (questionData) {
          await addSubjectiveAnalysisJob({
            question: questionData.question,
            candidateScreeningId: errorRecord.candidateScreeningId,
            skillName: errorRecord.skillName,
            type: "subjective",
            questionId: errorRecord.questionId,
            jobApplicationId: candidate.jobApplicationId,
            candidateAnswer: questionData.candidateAnswer,
            experience: questionData.experience,
            jobRoleId: candidate.jobRoleId,
            maxTime: questionData.maxTime,
            baseAnswer: questionData.baseAnswer,
            typingAnalysis: questionData.typingAnalysis,
            hasTypingAnalysis: questionData.hasTypingAnalysis,
            fullScreenExitCount: questionData.fullScreenExitCount,
            tabSwitchCount: questionData.tabSwitchCount,
            correlationId,
            requestId: req.id,
            // 💰 CREDIT BILLING: Required for AI credit deduction
            clientId: candidate.clientId,
            channelId: candidate.channelId,
            jobId: candidate.jobId,
            screeningAssessmentId: candidate.screeningAssessmentId,
          });
          jobQueued = true;
        }
      } else if (errorRecord.jobType === "programming-analysis") {
        let questionData = null;
        for (const skill of candidate.skills || []) {
          if (skill.skill === errorRecord.skillName) {
            questionData = skill.programming?.find(
              (q) => q._id.toString() === errorRecord.questionId.toString()
            );
            if (questionData) break;
          }
        }

        if (questionData) {
          await addProgrammingAnalysisJob({
            candidateScreeningId: errorRecord.candidateScreeningId,
            screeningTestId: candidate.screeningTestId,
            questionId: errorRecord.questionId,
            code: questionData.candidateAnswer,
            languageId: questionData.programmingLanguageId,
            skill: errorRecord.skillName,
            typingAnalysis: questionData.typingAnalysis,
            hasTypingAnalysis: questionData.hasTypingAnalysis,
            fullScreenExitCount: questionData.fullScreenExitCount,
            tabSwitchCount: questionData.tabSwitchCount,
            timeSpent: questionData.timeSpent,
            retakes: questionData.retakes,
            correlationId,
            requestId: req.id,
            // 💰 CREDIT BILLING: Required for AI credit deduction
            clientId: candidate.clientId,
            channelId: candidate.channelId,
            jobId: candidate.jobId,
            screeningAssessmentId: candidate.screeningAssessmentId,
          });
          jobQueued = true;
        }
      } else if (errorRecord.jobType === "screening-summary") {
        // Reprocess screening summary
        await addScreeningSummaryJob({
          candidateScreeningId: errorRecord.candidateScreeningId,
          screeningAssessmentId:
            errorRecord.jobData?.screeningAssessmentId ||
            candidate.screeningAssessmentId,
          releaseScoreImmediately:
            errorRecord.jobData?.releaseScoreImmediately || false,
          triggeredBy: "reprocessing",
          correlationId,
          requestId: req.id,
          clientId: candidate.clientId,
          channelId: candidate.channelId,
          jobId: candidate.jobId,
        });
        jobQueued = true;
      } else if (
        errorRecord.jobType === "media-analysis" ||
        errorRecord.jobType === "media-analysis-url"
      ) {
        let questionData = null;
        let fileId = null;

        for (const skill of candidate.skills || []) {
          const mediaType =
            errorRecord.questionType === "video" ? "video" : "audio";
          if (skill[mediaType]) {
            questionData = skill[mediaType].find(
              (q) => q._id.toString() === errorRecord.questionId.toString()
            );
            if (questionData) {
              fileId =
                mediaType === "video"
                  ? questionData.videoAnswerFileId
                  : questionData.audioAnswerFileId;
              break;
            }
          }
        }

        if (fileId) {
          await addMediaAnalysisJob({
            fileId,
            fileUri: errorRecord.jobData?.fileUri,
            azureUrl: errorRecord.jobData?.azureUrl,
            mimetype: errorRecord.jobData?.mimetype,
            question: errorRecord.jobData?.question,
            questionId: errorRecord.questionId,
            candidateScreeningId: errorRecord.candidateScreeningId,
            candidateApplicationId: candidate.jobApplicationId,
            skillName: errorRecord.skillName,
            type: errorRecord.questionType,
            experience: errorRecord.jobData?.experience,
            jobRoleId: candidate.jobRoleId,
            maxTime: errorRecord.jobData?.maxTime,
            fullScreenExitCount: errorRecord.jobData?.fullScreenExitCount,
            tabSwitchCount: errorRecord.jobData?.tabSwitchCount,
            correlationId,
            requestId: req.id,
            // 💰 CREDIT BILLING: Required for AI credit deduction
            clientId: candidate.clientId,
            channelId: candidate.channelId,
            jobId: candidate.jobId,
            screeningAssessmentId: candidate.screeningAssessmentId,
          });
          jobQueued = true;
        }
      }

      if (!jobQueued) {
        return res.status(400).json({
          success: false,
          error:
            "Could not reconstruct job from error record. Question data may be missing.",
        });
      }

      // Mark error as reprocessed
      await errorLoggingService.markAsReprocessed(errorId, reprocessedBy);

      res.json({
        success: true,
        message: "Question queued for reprocessing",
        errorId,
        correlationId,
        jobType: errorRecord.jobType,
        candidateScreeningId: errorRecord.candidateScreeningId,
        questionId: errorRecord.questionId,
        reprocessedBy: req.authenticatedUser.email,
      });
    } catch (err) {
      logError("Failed to reprocess question", {
        error: err.message,
        errorId: req.params.errorId,
        stack: err.stack,
      });
      res.status(500).json({
        success: false,
        error: err.message,
      });
    }
  }

  /**
   * Bulk reprocess multiple questions
   * POST /api/reprocessing/bulk-reprocess
   */
  async bulkReprocess(req, res) {
    try {
      const { errorIds, serviceName } = req.body;

      if (!Array.isArray(errorIds) || errorIds.length === 0) {
        return res.status(400).json({
          success: false,
          error: "errorIds array is required",
        });
      }

      if (errorIds.length > 50) {
        return res.status(400).json({
          success: false,
          error: "Maximum 50 error IDs allowed per request",
        });
      }

      const results = {
        total: errorIds.length,
        successful: 0,
        failed: 0,
        errors: [],
      };

      const reprocessedBy =
        serviceName ||
        req.authenticatedUser.email ||
        req.authenticatedUser.userId.toString();

      for (const errorId of errorIds) {
        try {
          const { helper } = await getNativeDB();
          const errorRecord = await helper.findWithRetry(
            "question_processing_errors",
            { _id: errorId }
          );

          if (!errorRecord || !errorRecord.reprocessable) {
            results.failed++;
            results.errors.push({
              errorId,
              error: "Error not found or not reprocessable",
            });
            continue;
          }

          // Get candidate and queue job (simplified - reuse reprocessQuestion logic)
          const candidate = await helper.findWithRetry(
            "candidatescreeningresults",
            {
              candidateScreeningId: errorRecord.candidateScreeningId,
            }
          );

          if (!candidate) {
            results.failed++;
            results.errors.push({
              errorId,
              error: "Candidate not found",
            });
            continue;
          }

          // Queue job based on type (similar to reprocessQuestion)
          const correlationId = `reprocess-${Date.now()}-${Math.random()
            .toString(36)
            .substr(2, 9)}`;
          let jobQueued = false;

          if (errorRecord.jobType === "screening-summary") {
            // Reprocess screening summary
            await addScreeningSummaryJob({
              candidateScreeningId: errorRecord.candidateScreeningId,
              screeningAssessmentId:
                errorRecord.jobData?.screeningAssessmentId ||
                candidate.screeningAssessmentId,
              releaseScoreImmediately:
                errorRecord.jobData?.releaseScoreImmediately || false,
              triggeredBy: "reprocessing",
              correlationId,
              requestId: req.id,
              clientId: candidate.clientId,
              channelId: candidate.channelId,
              jobId: candidate.jobId,
            });
            jobQueued = true;
          } else if (errorRecord.jobType === "subjective-analysis") {
            // Find and queue subjective job
            for (const skill of candidate.skills || []) {
              if (skill.skill === errorRecord.skillName && skill.subjective) {
                const questionData = skill.subjective.find(
                  (q) => q._id.toString() === errorRecord.questionId.toString()
                );
                if (questionData) {
                  await addSubjectiveAnalysisJob({
                    question: questionData.question,
                    candidateScreeningId: errorRecord.candidateScreeningId,
                    skillName: errorRecord.skillName,
                    type: "subjective",
                    questionId: errorRecord.questionId,
                    jobApplicationId: candidate.jobApplicationId,
                    candidateAnswer: questionData.candidateAnswer,
                    experience: questionData.experience,
                    jobRoleId: candidate.jobRoleId,
                    maxTime: questionData.maxTime,
                    baseAnswer: questionData.baseAnswer,
                    correlationId,
                    requestId: req.id,
                    // 💰 CREDIT BILLING: Required for AI credit deduction
                    clientId: candidate.clientId,
                    channelId: candidate.channelId,
                    jobId: candidate.jobId,
                    screeningAssessmentId: candidate.screeningAssessmentId,
                  });
                  jobQueued = true;
                  break;
                }
              }
            }
          }
          // Add similar logic for programming and media if needed

          if (jobQueued) {
            await errorLoggingService.markAsReprocessed(errorId, reprocessedBy);
            results.successful++;
          } else {
            results.failed++;
            results.errors.push({
              errorId,
              error: "Could not reconstruct job",
            });
          }
        } catch (err) {
          results.failed++;
          results.errors.push({
            errorId,
            error: err.message,
          });
        }
      }

      res.json({
        success: true,
        results,
      });
    } catch (err) {
      logError("Failed to bulk reprocess", {
        error: err.message,
      });
      res.status(500).json({
        success: false,
        error: err.message,
      });
    }
  }
}

module.exports = new ReprocessingController();
