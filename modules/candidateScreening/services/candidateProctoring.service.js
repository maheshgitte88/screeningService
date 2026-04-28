const httpClient = require("../../../utils/httpClient");
const { getNativeDB } = require("../../../loaders/nativeMongoDB");
const { ObjectId } = require("mongodb");
const CreditServiceApi = require("../../../utils/CreditServiceApi");

/**
 * Service class for handling candidate proctoring operations
 */
class CandidateProctoringService {
  constructor() {
    this.faceDetectionServiceUrl = process.env.FACE_DETECTION_SERVICE_URL;
    this.faceDetectionApiKey = process.env.FACE_DETECTION_SERVICE_API_KEY;
  }

  /**
   * Uploads and processes candidate webcam snapshots
   * @param {Object} req - Express request object
   * @param {Object} res - Express response object
   * @param {Function} next - Express next middleware function
   */
  async uploadCandidateWebCamSnapShots(req, res, next) {
    try {
      const { helper } = await getNativeDB();

      const {
        webCamSnapShotId,
        webCamSnapshot,
        candidateProfilePicture,
        candidateScreeningId,
        skill,
        questionType,
        questionId,
      } = req.body;

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout
      const candidateAssessmentResult = await helper.findWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId: candidateScreeningId },
      );

      if (!candidateAssessmentResult) {
        throw new Error("Candidate Screening Result Not Found");
      }

      // Initialize webCamSnapShots array if it doesn't exist
      if (!candidateAssessmentResult.webCamSnapShots) {
        candidateAssessmentResult.webCamSnapShots = [];
      }

      candidateAssessmentResult.webCamSnapShots.push(webCamSnapShotId);

      // Storage credit deduction removed as per task requirements

      // 🚀 OPTIMIZED UPDATE - Store at result level first
      await helper.updateWithRetry(
        "candidatescreeningresults",
        { _id: candidateAssessmentResult._id },
        {
          $set: { webCamSnapShots: candidateAssessmentResult.webCamSnapShots },
        },
      );

      // 🚀 OPTIMIZED UPDATE - Store at question level with proper error handling
      try {
        // Convert questionId to ObjectId if it's a string
        const questionObjectId =
          typeof questionId === "string"
            ? new ObjectId(questionId)
            : questionId;

        // Use $push to create field if missing and add value
        // Note: $push will create the array field if it doesn't exist, unlike $addToSet
        const updateResult = await helper.updateWithRetry(
          "candidatescreeningresults",
          {
            _id: candidateAssessmentResult._id,
          },
          {
            $push: {
              [`skills.$[skillElem].${questionType}.$[questionElem].webCamSnapshots`]:
                webCamSnapShotId,
            },
          },
          {
            arrayFilters: [
              { "skillElem.skill": skill },
              { "questionElem._id": questionObjectId },
            ],
          },
        );
      } catch (questionLevelError) {
        console.error(`⚠️ Failed to store webcam snapshot at question level:`, {
          error: questionLevelError.message,
          skill,
          questionType,
          questionId,
          webCamSnapShotId,
          stack: questionLevelError.stack,
        });
        // Continue execution - result level storage was successful
      }

      this.processWebcamSnapshots({
        image: webCamSnapshot,
        candidateProfilePicture: candidateProfilePicture,
        resultId: candidateAssessmentResult._id.toString(),
        snapShotId: webCamSnapShotId,
        skill,
        questionType,
        questionId,
        module: "screening",
      });
      console.log("Webcam snapshot processed successfully");

      return {
        success: true,
        data: {
          message: "Webcam snapshot processed successfully",
          webCamSnapShotId,
        },
      };
    } catch (error) {
      console.log("Error in uploadCandidateWebCamSnapShots:", error);
      throw error;
    }
  }

  /**
   * Processes webcam snapshots using face detection service
   * @param {string} image - Base64 encoded webcam snapshot
   * @param {string} candidateProfilePicture - Base64 encoded profile picture
   * @param {string} resultId - Result ID
   * @param {string} snapShotId - Snapshot ID
   * @param {string} skill - Skill name
   * @param {string} questionType - Question type
   * @param {string} questionId - Question ID
   * @param {string} module - Module name
   * @returns {Promise<boolean>}
   */
  async processWebcamSnapshots({
    image,
    candidateProfilePicture,
    resultId,
    snapShotId,
    skill,
    questionType,
    questionId,
    module,
  }) {
    // All request validation is now handled by validator middleware

    // Validate environment variables
    if (!this.faceDetectionServiceUrl) {
      const error = new Error(
        "FACE_DETECTION_SERVICE_URL environment variable is not set",
      );
      error.code = "MISSING_ENV_VAR";
      throw error;
    }

    if (!this.faceDetectionApiKey) {
      const error = new Error(
        "FACE_DETECTION_SERVICE_API_KEY environment variable is not set",
      );
      error.code = "MISSING_ENV_VAR";
      throw error;
    }

    // Prepare request data
    const headers = {
      "Content-Type": "application/json",
      "x-api-key": this.faceDetectionApiKey,
    };

    const body = {
      image,
      candidateProfilePicture,
      resultId,
      snapShotId,
      skill,
      questionType,
      questionId,
      module,
    };

    const url = `${this.faceDetectionServiceUrl}/faces/process-webcam-snapshots`;

    console.log(
      `🔄 Sending webcam snapshot ${snapShotId} to face detection service: ${url}`,
    );

    // Fire-and-forget request to face detection service with enhanced error handling
    httpClient
      .post(url, body, {
        headers,
        validateStatus: (status) => {
          // Accept 2xx and 3xx status codes
          return status >= 200 && status < 400;
        },
        // Don't override timeout - let httpClient use service-specific configuration
        // httpClient will automatically apply:
        // - FACE_DETECTION_TIMEOUT_MS (30000ms from env)
        // - Retry logic with exponential backoff
        // - Circuit breaker protection
      })
      .then((response) => {
        console.log(
          `✅ Face detection service response for snapshot ${snapShotId}:`,
          {
            status: response.status,
            statusText: response.statusText,
            service: "face",
            timestamp: new Date().toISOString(),
          },
        );
      })
      .catch((error) => {
        // Enhanced error logging with specific error types
        const errorInfo = {
          message: error.message,
          snapshotId: snapShotId,
          resultId,
          service: "face",
          url,
          timestamp: new Date().toISOString(),
        };

        // Add response info if available
        if (error.response) {
          errorInfo.status = error.response.status;
          errorInfo.statusText = error.response.statusText;
        }

        // Add error code for network issues
        if (error.code) {
          errorInfo.errorCode = error.code;
        }

        // Categorize error types for better monitoring
        if (error.message.includes("timeout")) {
          console.error(
            `⏰ TIMEOUT: Face detection service timeout for snapshot ${snapShotId}:`,
            errorInfo,
          );
        } else if (
          error.message.includes("Connection reset") ||
          error.code === "ECONNRESET"
        ) {
          console.error(
            `🔌 CONNECTION RESET: Face detection service connection reset for snapshot ${snapShotId}:`,
            errorInfo,
          );
        } else if (
          error.message.includes("Service face is currently unavailable")
        ) {
          console.error(
            `🚫 CIRCUIT BREAKER: Face detection service circuit breaker open for snapshot ${snapShotId}:`,
            errorInfo,
          );
        } else if (error.response?.status >= 500) {
          console.error(
            `🔥 SERVER ERROR: Face detection service server error for snapshot ${snapShotId}:`,
            errorInfo,
          );
        } else {
          console.error(
            `❌ ERROR: Face detection service error for snapshot ${snapShotId}:`,
            errorInfo,
          );
        }

        // Optional: Track failed snapshots for retry later
        this.trackFailedSnapshot(snapShotId, resultId, error);
      });

    return true;
  }

  /**
   * Tracks failed snapshots for potential retry or manual review
   * @param {string} snapShotId - Snapshot ID that failed
   * @param {string} resultId - Result ID
   * @param {Error} error - The error that occurred
   */
  trackFailedSnapshot(snapShotId, resultId, error) {
    // Log to a separate tracking system or database
    console.warn(
      `📊 TRACKING: Failed snapshot ${snapShotId} for result ${resultId}`,
      {
        snapShotId,
        resultId,
        errorType: error.code || "UNKNOWN",
        errorMessage: error.message,
        timestamp: new Date().toISOString(),
        retryable: this.isRetryableError(error),
      },
    );

    // TODO: Implement retry queue or failed snapshot tracking
    // This could be stored in Redis or database for later processing
  }

  /**
   * Determines if an error is retryable
   * @param {Error} error - The error to check
   * @returns {boolean} - True if the error is retryable
   */
  isRetryableError(error) {
    const retryableCodes = [
      "ECONNRESET",
      "ETIMEDOUT",
      "ECONNABORTED",
      "ECONNREFUSED",
    ];
    const retryableStatuses = [429, 502, 503, 504];

    return (
      retryableCodes.includes(error.code) ||
      (error.response && retryableStatuses.includes(error.response.status)) ||
      error.message.includes("timeout") ||
      error.message.includes("circuit breaker")
    );
  }

  async uploadCandidateScreenSnapshots(req, res, next) {
    try {
      const { helper } = await getNativeDB();
      const {
        screenSnapShotId,
        candidateScreeningId,
        skill,
        questionType,
        questionId,
      } = req.body;

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout
      const candidateAssessmentResult = await helper.findWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId: candidateScreeningId },
      );

      if (!candidateAssessmentResult) {
        throw new Error("Candidate Screening Result Not Found");
      }

      if (!candidateAssessmentResult.screenSnapShots) {
        candidateAssessmentResult.screenSnapShots = [];
      }

      candidateAssessmentResult.screenSnapShots.push(screenSnapShotId);

      // Storage credit deduction removed as per task requirements

      // 🚀 OPTIMIZED UPDATE - Store at result level first
      await helper.updateWithRetry(
        "candidatescreeningresults",
        { _id: candidateAssessmentResult._id },
        {
          $set: { screenSnapShots: candidateAssessmentResult.screenSnapShots },
        },
      );

      // 🚀 OPTIMIZED UPDATE - Store at question level with proper error handling
      try {
        await helper.updateWithRetry(
          "candidatescreeningresults",
          {
            _id: candidateAssessmentResult._id,
          },
          {
            $addToSet: {
              [`skills.$[skillElem].${questionType}.$[questionElem].screenSnapshots`]:
                screenSnapShotId,
            },
          },
          {
            arrayFilters: [
              { "skillElem.skill": skill },
              { "questionElem._id": questionId },
            ],
          },
        );
        console.log(
          `✅ Screen snapshot ${screenSnapShotId} stored at question level for ${skill}/${questionType}/${questionId}`,
        );
      } catch (questionLevelError) {
        console.error(`⚠️ Failed to store screen snapshot at question level:`, {
          error: questionLevelError.message,
          skill,
          questionType,
          questionId,
          screenSnapShotId,
          stack: questionLevelError.stack,
        });
        // Continue execution - result level storage was successful
      }

      console.log("Screen snapshot processed successfully");

      return {
        success: true,
        data: {
          message: "Screen snapshot processed successfully",
          screenSnapShotId,
        },
      };
    } catch (error) {
      console.log("Error in uploadCandidateScreenSnapshots:", error);
      throw error;
    }
  }
  /**
   * Analyzes lighting quality in a candidate's webcam image using Gemini AI
   * Validates if eyes and lips are clearly visible for proctoring purposes
   * @param {Object} params - Parameters object
   * @param {string} params.imageBase64 - Base64 encoded webcam image (with or without data URI prefix)
   * @param {string} params.clientId - Client ID for billing
   * @param {string} params.channelId - Channel ID for billing
   * @param {string} params.jobId - Job ID for billing
   * @param {string} params.screeningAssessmentId - Screening Assessment ID
   * @param {string} params.candidateScreeningId - Candidate Screening ID
   * @returns {Promise<Object>} Lighting analysis result
   */
  async analyzeLightingQuality({
    imageBase64,
    clientId,
    channelId,
    jobId,
    screeningAssessmentId,
  }) {
    // 🚀 OPTIMIZED: Validate image size before processing to prevent event loop blocking
    const base64Size = imageBase64.length;
    const estimatedBytes = (base64Size * 3) / 4; // Base64 to bytes conversion
    const maxSizeMB = 5;
    const maxSizeBytes = maxSizeMB * 1024 * 1024;

    if (estimatedBytes > maxSizeBytes) {
      console.warn("⚠️ Image too large for lighting analysis:", {
        sizeBytes: estimatedBytes,
        sizeMB: (estimatedBytes / 1024 / 1024).toFixed(2),
        maxSizeMB,
      });
      return {
        success: false,
        error: "IMAGE_TOO_LARGE",
        data: {
          isLightingOk: false,
          eyesVisible: false,
          lipsVisible: false,
          feedback: `Image size (${(estimatedBytes / 1024 / 1024).toFixed(
            2,
          )}MB) exceeds maximum (${maxSizeMB}MB). Please use lower resolution.`,
          confidence: 0,
          issues: ["Image too large"],
        },
      };
    }

    const GEMINI_API_KEY = process.env.GEMINI_API_KEY;
    if (!GEMINI_API_KEY) {
      console.warn("⚠️ GEMINI_API_KEY not set, falling back to pass-through");
      return {
        success: true,
        data: {
          isLightingOk: true,
          eyesVisible: true,
          lipsVisible: true,
          feedback: "AI validation unavailable - proceeding with basic check",
          confidence: 0,
          fallback: true,
        },
      };
    }

    // Use Gemini 2.0 Flash for vision analysis
    const GEMINI_URL = `https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash-lite:generateContent?key=${GEMINI_API_KEY}`;

    // 🚀 OPTIMIZED: Single-pass base64 extraction and mime type detection
    // Avoids multiple string operations on large base64 strings
    let mimeType = "image/jpeg";
    let cleanBase64 = imageBase64;

    const dataUriMatch = imageBase64.match(
      /^data:image\/(png|jpeg|jpg|webp);base64,/,
    );
    if (dataUriMatch) {
      mimeType = `image/${dataUriMatch[1]}`;
      cleanBase64 = imageBase64.slice(dataUriMatch[0].length);
    }

    const analysisPrompt = `You are a STRICT AI proctor analyzing a candidate's webcam image for a high-stakes exam.

Evaluate TWO critical requirements. BOTH must be met. If ANY fail condition is triggered, you MUST set isLightingOk to false.

1. LIGHTING QUALITY:
   - PASS: Face is illuminated enough to see features clearly. Natural shadows (from top-down lights/glasses) and varying skin tones MUST pass.
   - FAIL (isLightingOk=false): Pitch black room, or severe dark silhouette.

2. PERFECT POSE & VISIBILITY (CRITICAL & STRICT):
   - PASS: Candidate is looking at the camera. BOTH eyes are clearly open and visible. Lips are fully visible. The face is fully uncovered.
   - FAIL (isLightingOk=false) if ANY of these occur:
     * HANDS ON FACE: The candidate's hand is touching or covering their face, mouth, or chin.
     * LOOKING AWAY: The candidate is looking completely away, down, or in profile.
     * EYES OBSCURED: Eyes are closed, completely hidden by glare, or not fully in frame.
     * MOUTH OBSCURED: Mouth is covered by hands, mask, or clothing.
     * BAD FRAMING: Face is partially out of frame.

Respond ONLY with valid JSON:
{
  "isLightingOk": boolean, // MUST be false if hands are on face, eyes/mouth hidden, looking away, or bad lighting.
  "eyesVisible": boolean,
  "lipsVisible": boolean,
  "feedback": "Brief feedback to the candidate (e.g., 'Please remove hand from face', 'Look at camera', 'Ensure good lighting') (max 100 chars)",
  "confidence": number (0-100),
  "issues": ["list", "of", "issues"] or []
}

IMPORTANT: You are a strict gatekeeper. If the candidate has their hand on their face, is looking away, or their mouth/eyes are obscured, it is an AUTOMATIC FAILURE (isLightingOk=false).`;

    try {
      console.log("🔍 Analyzing lighting quality with Gemini AI...");

      const response = await httpClient.post(
        GEMINI_URL,
        {
          contents: [
            {
              role: "user",
              parts: [
                {
                  inlineData: {
                    mimeType: mimeType,
                    data: cleanBase64,
                  },
                },
                { text: analysisPrompt },
              ],
            },
          ],
          generationConfig: {
            temperature: 0.1, // Low temperature for consistent results
            maxOutputTokens: 256,
            responseMimeType: "application/json", // Force raw JSON — no markdown wrapping
          },
        },
        {
          headers: { "Content-Type": "application/json" },
          timeout: 15000, // 15 second timeout
        },
      );

      // 💰 CREDIT BILLING: Extract token usage from Gemini response
      const usageMetadata = response.data?.usageMetadata;
      const inputTokens = usageMetadata?.promptTokenCount || 0;
      const outputTokens = usageMetadata?.candidatesTokenCount || 0;

      console.log("📊 Token usage for lighting analysis:", {
        inputTokens,
        outputTokens,
        totalTokens:
          usageMetadata?.totalTokenCount || inputTokens + outputTokens,
      });

      // 💰 CREDIT BILLING: Deduct AI usage credits (non-blocking)
      if (clientId && inputTokens > 0) {
        CreditServiceApi.deductAiUsage({
          clientId,
          modelId: "gemini-2.5-flash-lite",
          referenceId: `lighting_analysis_${screeningAssessmentId}_${Date.now()}`,
          inputTokens,
          outputTokens,
          serviceKey: "AI_IMAGE_ANALYSIS",
          meta: {
            type: "lighting_analysis",
          },
          channelId,
          jobId,
          screeningAssessmentId,
        }).catch((error) => {
          console.error(
            "❌ Failed to deduct AI credits for lighting analysis:",
            error.message,
          );
        });
      }

      // Extract response text from Gemini
      const responseText =
        response.data?.candidates?.[0]?.content?.parts?.[0]?.text;

      if (!responseText) {
        console.error("❌ Empty response from Gemini");
        throw new Error("Empty response from Gemini AI");
      }

      // Parse JSON from response — hardened extractor handles all Gemini response shapes:
      //   1. Raw JSON          (responseMimeType:json worked)
      //   2. ```json ... ```   (model ignored the hint, used a JSON code fence)
      //   3. ``` ... ```       (plain code fence, no language tag)
      //   4. Preamble + JSON   (e.g. "Here is the JSON:\n{...}")
      let analysisResult;
      try {
        // Strategy 1: try straight parse first (fastest path)
        try {
          analysisResult = JSON.parse(responseText);
        } catch {
          // Strategy 2: strip markdown code fence (```json ... ``` or ``` ... ```)
          const fenceMatch = responseText.match(
            /```(?:json)?\s*([\s\S]*?)\s*```/i,
          );
          const candidate = fenceMatch ? fenceMatch[1] : responseText;

          // Strategy 3: extract first {...} block (handles preamble/postamble text)
          const jsonMatch = candidate.match(/\{[\s\S]*\}/);
          if (!jsonMatch) {
            throw new Error("No JSON object found in Gemini response");
          }
          analysisResult = JSON.parse(jsonMatch[0]);
        }
      } catch (parseError) {
        console.error("❌ Failed to parse Gemini response:", {
          raw: responseText,
          cause: parseError.message,
        });
        throw new Error(`Failed to parse AI response: ${parseError.message}`);
      }

      // Validate required fields
      if (typeof analysisResult.isLightingOk !== "boolean") {
        throw new Error("Invalid AI response structure");
      }

      console.log("✅ Lighting analysis complete:", {
        isLightingOk: analysisResult.isLightingOk,
        eyesVisible: analysisResult.eyesVisible,
        lipsVisible: analysisResult.lipsVisible,
        confidence: analysisResult.confidence,
      });

      return {
        success: true,
        data: {
          isLightingOk: analysisResult.isLightingOk,
          eyesVisible: analysisResult.eyesVisible ?? true,
          lipsVisible: analysisResult.lipsVisible ?? true,
          feedback: analysisResult.feedback || "Lighting analysis complete",
          confidence: analysisResult.confidence || 0,
          issues: analysisResult.issues || [],
        },
      };
    } catch (error) {
      console.error("❌ Lighting analysis failed:", error.message);

      // On error, return a soft failure that allows retry
      return {
        success: false,
        error: error.message,
        data: {
          isLightingOk: false,
          eyesVisible: false,
          lipsVisible: false,
          feedback:
            "Unable to analyze lighting. Please ensure good lighting and try again.",
          confidence: 0,
          issues: ["Analysis failed - please retry"],
        },
      };
    }
  }
}

module.exports = CandidateProctoringService;
