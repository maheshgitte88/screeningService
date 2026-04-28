const FormData = require("form-data");
const httpClient = require("../../../utils/httpClient");
const { addMediaAnalysisJob } = require("../../../utils/kafkaPublisher");
const CandidateScreeningService = require("../services/candidateScreening.service");
const sessionHeartbeatService = require("../services/sessionHeartbeat.service");
const { uploadMiddleware } = require("../../../middlewares/uploadMiddleware");
const candidateScreeningService = new CandidateScreeningService();
const fs = require("fs");

const WHISPER_OPENAI_API_KEY = process.env.WHISPER_OPENAI_API_KEY;

class CandidateScreeningController {
  async getScreeningAssessmentById(req, res) {
    const timeout = setTimeout(() => {
      if (!res.headersSent) {
        console.error(`⏰ Request timeout for screening ID: ${req.params.id}`);
        res.status(408).json({
          error: "Request timeout",
          message: "The request took too long to process",
        });
      }
    }, 25000); // 25 second timeout

    try {
      const { id } = req.params;
      const { screeningPreview } = req.query;

      console.log(`🔍 Processing getScreeningAssessmentById for ID: ${id}`);

      const screeningAssessment =
        await candidateScreeningService.getScreeningAssessmentById(
          id,
          screeningPreview
        );

      clearTimeout(timeout);

      if (!res.headersSent) {
        res.status(200).json(screeningAssessment);
      }
    } catch (error) {
      clearTimeout(timeout);
      console.error(`❌ Error in getScreeningAssessmentById: ${error.message}`);
      console.error(`   Request ID: ${req.params.id}`);
      console.error(`   Stack: ${error.stack}`);

      if (!res.headersSent) {
        res.status(500).json({
          error: error.message,
          requestId: req.params.id,
          timestamp: new Date().toISOString(),
        });
      }
    }
  }

  async updateCandidateScreening(req, res) {
    try {
      const { candidateScreeningId } = req.params;
      const result = await candidateScreeningService.updateCandidateScreening(
        candidateScreeningId,
        req.body
      );
      res.status(200).json(result);
    } catch (error) {
      console.error(`Error in updateCandidateScreening: ${error.message}`);
      res.status(500).json({ error: error.message });
    }
  }

  async checkCandidateEligibility(req, res) {
    try {
      const candidate = req.body;
      const result = await candidateScreeningService.checkCandidateEligibility(
        candidate
      );

      res.status(200).json(result);
    } catch (error) {
      console.error(`Error in checkCandidateEligibility: ${error.message}`);
      res.status(500).json({ error: "Internal server error" });
    }
  }

  async authScreeningPreview(req, res) {
    try {
      const result = await candidateScreeningService.authScreeningPreview(
        req.body
      );
      res.status(200).json(result);
    } catch (error) {
      console.error(`Error in authScreeningPreview: ${error.message}`);
      res.status(500).json({ error: "Internal server error" });
    }
  }

  async checkCandidatePrefereces(req, res) {
    try {
      const { candidateScreeningId } = req.params;
      const candidateAssessment =
        await candidateScreeningService.checkCandidatePrefereces(
          candidateScreeningId
        );
      res.status(200).json(candidateAssessment);
    } catch (error) {
      console.error(`Error in checkCandidatePrefereces: ${error.message}`);
      res.status(500).json({ error: error.message });
    }
  }

  async createCandidateScreening(req, res) {
    try {
      const candidateScreeningData = req.body;
      const result = await candidateScreeningService.createCandidateScreening(
        candidateScreeningData
      );
      res.status(200).json(result);
    } catch (error) {
      console.error(`Error in createCandidateScreening: ${error.message}`);
      res.status(500).json({ error: error.message });
    }
  }

  async getScreeningQuestionsById(req, res) {
    try {
      const { id } = req.params;
      const candidateApplicationId = req.query.candidateApplicationId;
      const candidateScreeningId = req.query.candidateScreeningId;

      const screeningPreview = req.query.screeningPreview;
      const practiceMode = req.query.practiceMode;

      const screeningQuestion =
        await candidateScreeningService.getScreeningQuestionsById(
          id,
          candidateApplicationId,
          candidateScreeningId,
          screeningPreview,
          practiceMode
        );
      res.status(200).json(screeningQuestion);
    } catch (error) {
      console.error(`Error in getScreeningQuestionsById: ${error.message}`);
      res.status(500).json({ error: error.message });
    }
  }

  async updateCandidateResult(req, res) {
    try {
      const { candidateScreeningId } = req.params;
      const {
        screeningTestId,
        skill,
        type,
        questionId,
        answerVideoFileId,
        answerAudioFileId,
        candidateAnswer,
        isCheatingDetected,
        detectedCheatings,
        fullScreenExitCount,
        tabSwitchCount,
        timeSpent,
        jobApplicationId,
        jobRoleId,
        experience,
        typingAnalysis,
        hasTypingAnalysis,
        hasCopyPasteAnalysis,
        copyPasteAnalysis,
        retakes,
        // Programming-specific fields
        programmingLanguageId,
        channelId,
        clientId,
        jobId,
      } = req.body;

      const result = await candidateScreeningService.updateCandidateResult(
        candidateScreeningId,
        screeningTestId,
        skill,
        type,
        questionId,
        answerVideoFileId,
        answerAudioFileId,
        candidateAnswer,
        isCheatingDetected,
        detectedCheatings,
        fullScreenExitCount,
        tabSwitchCount,
        timeSpent,
        jobApplicationId,
        experience,
        jobRoleId,
        typingAnalysis,
        hasTypingAnalysis,
        hasCopyPasteAnalysis,
        copyPasteAnalysis,
        retakes,
        // Programming-specific parameters
        programmingLanguageId,
        req?.id,
        channelId,
        clientId,
        jobId
      );
      res.status(200).json(result);
    } catch (error) {
      console.error(`Error in updateCandidateResult: ${error.message}`);
      res.status(500).json({ error: error.message });
    }
  }

  async submitCandidateResult(req, res, next) {
    try {
      const { screeningAssessmentId } = req.params;
      const {
        candidateScreeningId,
        releaseScoreImmediately,
        clientId,
        channelId,
        jobId,
      } = req.body;

      const result = await candidateScreeningService.submitCandidateResult(
        screeningAssessmentId,
        candidateScreeningId,
        releaseScoreImmediately,
        clientId,
        channelId,
        jobId
      );

      res.status(200).json(result);
    } catch (error) {
      console.error(`Error in submitCandidateResult: ${error.message}`);
      res.status(500).json({ error: error.message });
    }
  }

  async getVideoPreview(req, res) {
    try {
      const { videoQuestionFileId } = req.params;
      const videoPreview = await candidateScreeningService.getVideoPreview(
        videoQuestionFileId
      );
      res.status(200).json(videoPreview);
    } catch (error) {
      console.error(`Error in getVideoPreview: ${error.message}`);
      res.status(500).json({ error: error.message });
    }
  }

  async transcribeAudio(req, res, next) {
    try {
      if (!req.file || !req.file.path) {
        return res.status(400).json({
          error: "No file uploaded",
          details:
            "File not found in request. Please ensure you're sending an audio file.",
        });
      }

      if (!req.file.size || req.file.size === 0) {
        uploadMiddleware.cleanup(req);
        return res.status(400).json({
          error: "Empty file uploaded",
          details:
            "The uploaded file is empty. Please check your file and try again.",
        });
      }

      const formData = new FormData();

      const fileStream = fs.createReadStream(req.file.path);

      formData.append("file", fileStream, {
        filename: req.file.originalname || "audio.wav",
        contentType: req.file.mimetype || "audio/wav",
      });
      formData.append("model", "whisper-1");
      formData.append("language", "en");

      console.log("🔊 Starting audio transcription:", {
        filename: req.file.originalname,
        size: req.file.size,
        mimetype: req.file.mimetype,
        timestamp: new Date().toISOString(),
      });

      const response = await httpClient.post(
        "https://api.openai.com/v1/audio/transcriptions",
        formData,
        {
          headers: {
            Authorization: `Bearer ${WHISPER_OPENAI_API_KEY}`,
            ...formData.getHeaders(),
          },
          timeout: 30000,
          retries: 2,
        }
      );

      console.log("✅ Audio transcription completed successfully:", {
        filename: req.file.originalname,
        transcriptionLength: response.data.text?.length || 0,
      });

      uploadMiddleware.cleanup(req);

      res.json({ text: response.data.text || null });
    } catch (error) {
      console.error("Transcription error:", {
        error: error.response?.data || error.message,
        filename: req.file?.originalname,
        stack: error.stack,
      });

      if (req.file && req.file.path) {
        uploadMiddleware.cleanup(req);
      }

      res.status(500).json({
        error: "Failed to transcribe audio",
        details: error.response?.data?.error?.message || error.message,
      });
    }
  }

  async generateFileUploadUrl(req, res, next) {
    try {
      const {
        originalFilename,
        fileType = "general",
        mimeType,
        clientId,
        jobId,
        screeningId,
        candidateId,
        candidateScreeningId,
        clientName,
        jobName,
        screeningName,
        candidateName,
      } = req.body;

      if (!originalFilename) {
        return res.status(400).json({
          error: "Original filename is required",
          code: "MISSING_FILENAME",
        });
      }

      // Build context object from request body
      let context = null;
      if (
        clientId ||
        jobId ||
        screeningId ||
        candidateId ||
        candidateScreeningId
      ) {
        context = {
          clientId: clientId || null,
          jobId: jobId || null,
          screeningId: screeningId || null,
          candidateId: candidateId || candidateScreeningId || null,
          clientName: clientName || null,
          jobName: jobName || null,
          screeningName: screeningName || null,
          candidateName: candidateName || null,
        };
      }

      const result = await candidateScreeningService.generateFileUploadUrl(
        originalFilename,
        fileType,
        mimeType,
        context
      );

      return res.status(200).json({
        fileId: result.fileId,
        uniqueFilename: result.uniqueFilename,
        fileType: result.fileType,
        azureUpload: result.azureUpload,
        status: "success",
        message: `${fileType} file upload URL generated successfully`,
        instructions: {
          uploadMethod: "direct_azure",
          uploadUrl: result.azureUpload.uploadUrl,
          expiresAt: result.azureUpload.expiresAt,
          note: "Upload directly to Azure using the provided uploadUrl. Call /verify-upload after upload completion.",
        },
      });
    } catch (error) {
      console.error("Error in generateFileUploadUrl:", {
        error: error.message,
        stack: error.stack,
      });

      return res.status(500).json({
        error: "Failed to generate file upload URL",
        code: "FILE_UPLOAD_URL_ERROR",
        details: error.message,
      });
    }
  }

  async verifyFileUpload(req, res, next) {
    try {
      const { fileId } = req.params;

      if (!fileId) {
        return res.status(400).json({
          error: "File ID is required",
          code: "MISSING_FILE_ID",
        });
      }

      const verificationResult =
        await candidateScreeningService.verifyFileUpload(fileId);

      if (!verificationResult.success) {
        return res.status(400).json({
          error: "File upload verification failed",
          code: "UPLOAD_VERIFICATION_FAILED",
          details: verificationResult.message,
          status: verificationResult.status,
        });
      }

      return res.status(200).json({
        success: true,
        message: verificationResult.message,
        fileId,
        status: verificationResult.status,
        size: verificationResult.size,
        fileInfo: verificationResult.fileInfo,
      });
    } catch (error) {
      console.error("Error in verifyFileUpload:", {
        error: error.message,
        stack: error.stack,
        fileId: req.params.fileId,
      });

      return res.status(500).json({
        error: "Failed to verify file upload",
        code: "VERIFICATION_ERROR",
        details: error.message,
      });
    }
  }

  async analyseCandidateResponseWithUri(req, res, next) {
    try {
      const {
        fileId,
        question,
        questionId,
        candidateScreeningId,
        candidateApplicationId,
        skillName,
        type,
        experience,
        jobRoleId,
        maxTime,
        fullScreenExitCount,
        tabSwitchCount,
        hasCopyPasteAnalysis,
        copyPasteAnalysis,
        clientId,
        channelId,
        jobId,
        screeningTestId,
      } = req.body;

      console.log("🚀 Starting candidate response analysis from URI:", {
        fileId,
        type,
        candidateScreeningId,
        questionId,
      });

      const verificationResult =
        await candidateScreeningService.verifyFileUpload(fileId);
      if (!verificationResult.success) {
        return res.status(400).json({
          error: "File upload verification failed",
          code: "UPLOAD_VERIFICATION_FAILED",
          details: verificationResult.message,
          status: verificationResult.status,
        });
      }

      const fileAuthInfo =
        await candidateScreeningService.generateFileAuthenticatedUrl(fileId);

      const calibration =
        await candidateScreeningService.getIdealAnswerCalibration({
          questionId,
          screeningAssessmentId: screeningTestId,
          questionType: type,
        });

      console.log("✅ Generated authenticated URL for file:", {
        fileId,
        filename: fileAuthInfo.filename,
        mimetype: fileAuthInfo.mimetype,
        expiresAt: fileAuthInfo.expiresAt,
      });

      const analysisJob = await addMediaAnalysisJob({
        fileId,
        fileUri: fileAuthInfo.authUrl,
        azureUrl: fileAuthInfo.authUrl,
        mimetype: fileAuthInfo.mimetype,
        question,
        questionId,
        candidateScreeningId,
        candidateApplicationId,
        skillName,
        type,
        experience,
        jobRoleId,
        maxTime,
        idealAnswer: calibration.idealAnswer,
        rubricPoints: calibration.rubricPoints,
        fullScreenExitCount,
        tabSwitchCount,
        hasCopyPasteAnalysis,
        copyPasteAnalysis,
        clientId,
        channelId,
        jobId,
        screeningAssessmentId: screeningTestId,
      });

      console.log("✅ Analysis job queued:", {
        jobId: analysisJob.id,
        fileId,
        type,
        candidateScreeningId,
      });

      return res.status(200).json({
        success: true,
        message: "Candidate response analysis started",
        jobId: analysisJob.id,
        fileId,
        status: "processing",
        fileInfo: {
          filename: fileAuthInfo.filename,
          mimetype: fileAuthInfo.mimetype,
          size: fileAuthInfo.size,
        },
        processingMethod: "uri_based",
        estimatedTime: "2-3 minutes",
        timestamp: new Date().toISOString(),
      });
    } catch (error) {
      console.error("Error in analyseCandidateResponseWithUri:", {
        error: error.message,
        stack: error.stack,
        fileId: req.body.fileId,
      });

      return res.status(500).json({
        error: "Failed to analyze candidate response",
        code: "ANALYSIS_ERROR",
        details: error.message,
      });
    }
  }

  async getFileAuthUrl(req, res, next) {
    try {
      const { fileId } = req.params;

      const fileAuthInfo =
        await candidateScreeningService.generateFileAuthenticatedUrl(fileId);
      if (!fileAuthInfo) {
        return res.status(404).json({
          error: "File not found",
          code: "FILE_NOT_FOUND",
        });
      }

      return res.status(200).json({
        success: true,
        message: "Authenticated URL generated successfully",
        fileAuthInfo,
      });
    } catch (error) {
      console.error("Error in generateFileAuthenticatedUrl:", {
        error: error.message,
        stack: error.stack,
        fileId: req.params.fileId,
      });
      return res.status(500).json({
        error: "Failed to generate authenticated URL",
        code: "AUTH_URL_ERROR",
        details: error.message,
      });
    }
  }

  async validateAudioPresencePrecheck(req, res, next) {
    try {
      const { fileId, mimetype, mimeType } = req.body;

      const result = await candidateScreeningService.validateAudioPresencePrecheck(
        {
          fileId,
          mimetype: mimetype || mimeType,
        },
      );

      if (!result.success) {
        return res.status(400).json(result);
      }

      return res.status(200).json(result);
    } catch (error) {
      console.error("Error in validateAudioPresencePrecheck:", {
        error: error.message,
        stack: error.stack,
        fileId: req.body?.fileId,
      });
      return res.status(500).json({
        success: false,
        error: "AUDIO_PRECHECK_FAILED",
        details: error.message,
      });
    }
  }

  async saveCandidateFeedback(req, res) {
    try {
      const feedback = req.body;
      const result = await candidateScreeningService.saveCandidateFeedback(
        feedback
      );
      res.status(200).json(result);
    } catch (error) {
      console.error("Error in saveCandidateFeedback:", error.message);
      res.status(500).json({ error: "Failed to save candidate feedback" });
    }
  }

  // ======================================================
  // PROGRAMMING QUESTION CONTROLLER METHODS
  // ======================================================

  async runProgrammingCode(req, res) {
    try {
      const result = await candidateScreeningService.runProgrammingCode(
        req.body
      );

      // Check for insufficient funds
      if (result.code === "INSUFFICIENT_FUNDS") {
        return res.status(402).json({
          success: false,
          message: "Insufficient Funds",
          code: "INSUFFICIENT_FUNDS",
          error: result.message,
        });
      }

      res.status(200).json(result);
    } catch (error) {
      console.error("Error in runProgrammingCode:", error.message);
      res.status(500).json({
        error: "Failed to run programming code",
        details: error.message,
      });
    }
  }

  async runProgrammingCodeCustomInput(req, res) {
    try {
      const result =
        await candidateScreeningService.runProgrammingCodeCustomInput(req.body);

      // Check for insufficient funds
      if (result.code === "INSUFFICIENT_FUNDS") {
        return res.status(402).json({
          success: false,
          message: "Insufficient Funds",
          code: "INSUFFICIENT_FUNDS",
          error: result.message,
        });
      }

      res.status(200).json(result);
    } catch (error) {
      console.error("Error in runProgrammingCodeCustomInput:", error.message);
      res.status(500).json({
        error: "Failed to run programming code",
        details: error.message,
      });
    }
  }

  async saveProgrammingDraft(req, res) {
    try {
      const result = await candidateScreeningService.saveProgrammingDraft(
        req.body
      );
      res.status(200).json(result);
    } catch (error) {
      console.error("Error in saveProgrammingDraft:", error.message);
      res.status(500).json({ error: "Failed to save programming draft" });
    }
  }

  async getProgrammingDraft(req, res) {
    try {
      const { candidateScreeningId, questionId, languageId } = req.query;

      const result = await candidateScreeningService.getProgrammingDraft({
        candidateScreeningId,
        questionId,
        languageId,
      });

      res.status(200).json(result);
    } catch (error) {
      console.error("Error in getProgrammingDraft:", error.message);
      res.status(500).json({
        error: "Failed to get programming draft",
        details: error.message,
      });
    }
  }

  async saveEditorEvents(req, res) {
    try {
      const result = await candidateScreeningService.saveEditorEvents(req.body);
      res.status(200).json(result);
    } catch (error) {
      console.error("Error in saveEditorEvents:", error.message);
      res.status(500).json({ error: "Failed to save editor events" });
    }
  }

  /**
   * Get question submissions for a specific programming question
   */
  async getQuestionSubmissions(req, res) {
    try {
      const { candidateScreeningId, questionId } = req.params;

      console.log("🔍 Getting question submissions:", {
        candidateScreeningId,
        questionId,
      });

      const submissions =
        await candidateScreeningService.getQuestionSubmissions(
          candidateScreeningId,
          questionId
        );

      res.status(200).json({
        success: true,
        data: {
          candidateScreeningId,
          questionId,
          submissions,
          submissionCount: submissions.length,
        },
      });
    } catch (error) {
      console.error(`Error in getQuestionSubmissions: ${error.message}`);
      res.status(500).json({
        success: false,
        error: error.message,
      });
    }
  }

  /**
   * Get candidate screening result with optional submission details for programming questions
   */
  async getCandidateResultWithSubmissions(req, res) {
    try {
      const { candidateScreeningId } = req.params;
      const { includeSubmissions = "false" } = req.query;

      console.log("🔍 Getting candidate result with submissions:", {
        candidateScreeningId,
        includeSubmissions: includeSubmissions === "true",
      });

      const result =
        await candidateScreeningService.getCandidateScreeningResultWithSubmissions(
          candidateScreeningId,
          includeSubmissions === "true"
        );

      res.status(200).json({
        success: true,
        data: result,
      });
    } catch (error) {
      console.error(
        `Error in getCandidateResultWithSubmissions: ${error.message}`
      );
      res.status(500).json({
        success: false,
        error: error.message,
      });
    }
  }

  /**
   * Session heartbeat endpoint
   * Called by frontend every 30 seconds to keep exam session alive
   * Used by cron job to detect abandoned sessions
   */
  async heartbeat(req, res, next) {
    try {
      const { candidateScreeningId, browserClosing = false } = req.body;

      const result = await sessionHeartbeatService.updateHeartbeat(
        candidateScreeningId,
        browserClosing
      );

      res.status(200).json(result);
    } catch (error) {
      console.error(`Error in heartbeat: ${error.message}`);
      // Return 200 even on error to not disrupt exam flow
      // Heartbeat failures are non-critical
      res.status(200).json({
        success: false,
        error: error.message,
        timestamp: new Date().toISOString(),
      });
    }
  }
}

module.exports = CandidateScreeningController;
