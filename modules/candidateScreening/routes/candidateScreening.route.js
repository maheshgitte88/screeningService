const express = require("express");
const router = express.Router();
const compression = require("compression");
const { ValidatorMiddleware } = require("../../../middlewares");

const CandidateScreeningController = require("../controllers/candidateScreening.controller.");
const candidateScreeningController = new CandidateScreeningController();

const CandidateScreeningValidator = require("../validators/candidateScreening.validator");

const CandidateProctoringController = require("../controllers/candidateProctoring.controller");
const candidateProctoringController = new CandidateProctoringController();

// 🚀 RATE LIMITING: Upload protection
const {
  uploadLimiter,
  strictLimiter,
  screeningLimiter,
} = require("../../../middlewares/rateLimiter");
const { uploadMiddleware } = require("../../../middlewares/uploadMiddleware");

// 🚀 PERFORMANCE OPTIMIZATION: Enable compression for all routes
router.use(
  compression({
    filter: (req, res) => {
      if (req.headers["x-no-compression"]) {
        return false;
      }
      return compression.filter(req, res);
    },
    threshold: 1024, // Only compress responses larger than 1KB
    level: 6, // Balanced compression level
  })
);

// 🚀 PERFORMANCE OPTIMIZATION: Add cache headers for static responses
const addCacheHeaders = (req, res, next) => {
  // Add cache headers for GET requests (screening data, questions, etc.)
  if (req.method === "GET") {
    res.set({
      "Cache-Control": "public, max-age=300, stale-while-revalidate=60", // 5 minutes cache
      ETag: `"${Date.now()}"`, // Simple ETag for validation
    });
  }
  next();
};

// 🚀 UNIFIED AZURE UPLOAD URL GENERATION
router.post(
  "/generate-upload-url",
  screeningLimiter,
  addCacheHeaders,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.generateFileUploadUrl
  ),
  candidateScreeningController.generateFileUploadUrl.bind(
    candidateScreeningController
  )
);

// 🚀 NEW: Verify direct Azure upload completion
router.post(
  "/verify-upload/:fileId",
  screeningLimiter,
  ValidatorMiddleware.validate(CandidateScreeningValidator.verifyFileUpload),
  candidateScreeningController.verifyFileUpload.bind(
    candidateScreeningController
  )
);

// 🚀 NEW: Analyze candidate response using URI (direct Azure access)
router.post(
  "/analyze-response-uri",
  screeningLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.analyzeCandidateResponseUri
  ),
  candidateScreeningController.analyseCandidateResponseWithUri.bind(
    candidateScreeningController
  )
);

router.post(
  "/mic-precheck",
  screeningLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.validateAudioPresencePrecheck
  ),
  candidateScreeningController.validateAudioPresencePrecheck.bind(
    candidateScreeningController
  )
);

//get auth url for video/audio
router.get(
  "/get-auth-url/:fileId",
  screeningLimiter,
  ValidatorMiddleware.validate(CandidateScreeningValidator.getFileAuthUrl),
  candidateScreeningController.getFileAuthUrl.bind(candidateScreeningController)
);

router.post(
  "/upload-candidate-webcam-snap-shots",
  strictLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.uploadCandidateWebCamSnapShots
  ),
  candidateProctoringController.uploadCandidateWebCamSnapShots
);

router.post(
  "/upload-candidate-screen-snap-shots",
  strictLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.uploadCandidateScreenSnapshots
  ),
  candidateProctoringController.uploadCandidateScreenSnapshots
);

// AI-powered lighting quality analysis for pre-screening validation
router.post(
  "/analyze-lighting",
  screeningLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.analyzeLightingQuality
  ),
  candidateProctoringController.analyzeLightingQuality
);

router.post(
  "/transcribe-audio",
  uploadLimiter,
  uploadMiddleware.getUploadMiddleware(),
  candidateScreeningController.transcribeAudio.bind(
    candidateScreeningController
  )
);

// 🚀 STANDARD ROUTES (NO FILE UPLOAD) - OPTIMIZED WITH CACHING
router.get(
  "/get-screening-assessment/:id",
  strictLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.getScreeningAssessmentById
  ),
  candidateScreeningController.getScreeningAssessmentById.bind(
    candidateScreeningController
  )
);

router.patch(
  "/update-candidate-screening/:candidateScreeningId",
  strictLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.updateCandidateScreening
  ),
  candidateScreeningController.updateCandidateScreening.bind(
    candidateScreeningController
  )
);

router.post(
  "/check-candidate-eligibility",
  screeningLimiter, // Changed from strictLimiter to screeningLimiter for better concurrent handling
  addCacheHeaders,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.checkCandidateEligibility
  ),
  candidateScreeningController.checkCandidateEligibility.bind(
    candidateScreeningController
  )
);

router.post(
  "/create-candidate-screening",
  strictLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.createCandidateScreening
  ),
  candidateScreeningController.createCandidateScreening.bind(
    candidateScreeningController
  )
);

router.post(
  "/auth-screening-preview",
  strictLimiter,
  addCacheHeaders,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.authScreeningPreview
  ),
  candidateScreeningController.authScreeningPreview.bind(
    candidateScreeningController
  )
);

router.get(
  "/get-screening-questions/:id",
  strictLimiter,
  addCacheHeaders,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.getScreeningQuestionsById
  ),
  candidateScreeningController.getScreeningQuestionsById.bind(
    candidateScreeningController
  )
);

router.patch(
  "/update-candidate-result/:candidateScreeningId",
  strictLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.updateCandidateResult
  ),
  candidateScreeningController.updateCandidateResult.bind(
    candidateScreeningController
  )
);

router.post(
  "/submit-candidate-result/:screeningAssessmentId",
  strictLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.submitCandidateResult
  ),
  candidateScreeningController.submitCandidateResult.bind(
    candidateScreeningController
  )
);

router.get(
  "/get-video-preview/:videoQuestionFileId",
  strictLimiter,
  ValidatorMiddleware.validate(CandidateScreeningValidator.getVideoPreview),
  candidateScreeningController.getVideoPreview.bind(
    candidateScreeningController
  )
);

router.post(
  "/save-candidate-feedback",
  strictLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.saveCandidateFeedback
  ),
  candidateScreeningController.saveCandidateFeedback.bind(
    candidateScreeningController
  )
);

// ======================================================
// PROGRAMMING QUESTION SPECIFIC ROUTES
// ======================================================

// Run programming code with test cases
router.post(
  "/programming/run",
  screeningLimiter,
  ValidatorMiddleware.validate(CandidateScreeningValidator.runProgrammingCode),
  candidateScreeningController.runProgrammingCode.bind(
    candidateScreeningController
  )
);

// Run programming code with custom input (no test cases)
router.post(
  "/programming/run-custom-input",
  screeningLimiter,
  ValidatorMiddleware.validate(
    CandidateScreeningValidator.runProgrammingCodeCustomInput
  ),
  candidateScreeningController.runProgrammingCodeCustomInput.bind(
    candidateScreeningController
  )
);

// Get programming draft
router
  .route("/programming/draft")
  .get(
    strictLimiter,
    ValidatorMiddleware.validate(
      CandidateScreeningValidator.getProgrammingDraft
    ),
    candidateScreeningController.getProgrammingDraft.bind(
      candidateScreeningController
    )
  )
  .post(
    strictLimiter,
    ValidatorMiddleware.validate(
      CandidateScreeningValidator.saveProgrammingDraft
    ),
    candidateScreeningController.saveProgrammingDraft.bind(
      candidateScreeningController
    )
  );

// Save Editor Events
router.post(
  "/editor-events",
  strictLimiter,
  ValidatorMiddleware.validate(CandidateScreeningValidator.saveEditorEvents),
  candidateScreeningController.saveEditorEvents.bind(
    candidateScreeningController
  )
);

// Get question submissions for a specific programming question
router.get(
  "/question-submissions/:candidateScreeningId/:questionId",
  candidateScreeningController.getQuestionSubmissions.bind(
    candidateScreeningController
  )
);

// Get candidate screening result with optional submission details
router.get(
  "/result-with-submissions/:candidateScreeningId",
  candidateScreeningController.getCandidateResultWithSubmissions.bind(
    candidateScreeningController
  )
);

// ======================================================
// SESSION HEARTBEAT ROUTE
// ======================================================

// Session heartbeat - called by frontend every 30 seconds during exam
// Used to detect abandoned sessions when browser closes unexpectedly
router.post(
  "/heartbeat",
  screeningLimiter,
  ValidatorMiddleware.validate(CandidateScreeningValidator.heartbeat),
  candidateScreeningController.heartbeat.bind(candidateScreeningController)
);

module.exports = router;
