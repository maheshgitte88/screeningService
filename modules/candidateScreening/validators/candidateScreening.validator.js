const Joi = require("joi");
const { objectIdValidator } = require("../../../lib/validators.lib");

const getScreeningAssessmentById = {
  params: Joi.object({
    id: Joi.custom(objectIdValidator).required(),
  }),
  query: Joi.object({
    screeningPreview: Joi.boolean(),
  }),
};

const updateCandidateScreening = {
  params: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
  }),
  body: Joi.object({
    screeningProfilePhoto: Joi.string(),
  }),
};

const checkCandidateEligibility = {
  body: Joi.object({
    name: Joi.string().required(),
    email: Joi.string().email().required(),
    mobile: Joi.object({
      countryCode: Joi.string().required(),
      number: Joi.string().required(),
    }).required(),
    screeningAssessmentId: Joi.custom(objectIdValidator).required(),
  }),
};

const createCandidateScreening = {
  body: Joi.object({
    screeningAssessmentId: Joi.custom(objectIdValidator).required(),
    jobId: Joi.custom(objectIdValidator).required(),
    jobApplicationId: Joi.custom(objectIdValidator).required(),
  }),
};

const authScreeningPreview = {
  body: Joi.object({
    email: Joi.string().email().required(),
    password: Joi.string().required(),
    screeningAssessmentId: Joi.custom(objectIdValidator).required(),
  }),
};

const getScreeningQuestionsById = {
  params: Joi.object({
    id: Joi.custom(objectIdValidator).required(),
  }),
  query: Joi.object({
    candidateApplicationId: Joi.custom(objectIdValidator),
    candidateScreeningId: Joi.custom(objectIdValidator),
    screeningPreview: Joi.boolean(),
    practiceMode: Joi.boolean(),
  }),
};

const updateCandidateResult = {
  params: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
  }),
  body: Joi.object({
    screeningTestId: Joi.custom(objectIdValidator),
    skill: Joi.string().required(),
    type: Joi.string()
      .valid("mcq", "audio", "video", "subjective", "programming")
      .required(),
    questionId: Joi.string().required(),
    answerVideoFileId: Joi.string(),
    answerAudioFileId: Joi.string(),
    candidateAnswer: Joi.alternatives().try(
      Joi.string().allow(""),
      Joi.array().items(Joi.string().allow("")),
      Joi.valid(null, "")
    ),

    programmingLanguageId: Joi.number().when("type", {
      is: "programming",
      then: Joi.required(),
      otherwise: Joi.forbidden(),
    }),

    isCheatingDetected: Joi.boolean(),
    detectedCheatings: Joi.array().items(Joi.string()),
    fullScreenExitCount: Joi.number().integer().min(0),
    tabSwitchCount: Joi.number().integer().min(0),
    timeSpent: Joi.number().integer().min(0),
    jobApplicationId: Joi.string(),
    retakes: Joi.number().integer().min(0),
    experience: Joi.string(),
    jobRoleId: Joi.custom(objectIdValidator).when("type", {
      is: "subjective",
      then: Joi.required(),
      otherwise: Joi.optional(),
    }),
    typingAnalysis: Joi.object(),
    hasTypingAnalysis: Joi.boolean(),
    hasCopyPasteAnalysis: Joi.boolean(),
    copyPasteAnalysis: Joi.object(),
    clientId: Joi.custom(objectIdValidator).required(),
    channelId: Joi.custom(objectIdValidator).required(),
    jobId: Joi.custom(objectIdValidator).required(),
  }),
};

const submitCandidateResult = {
  params: Joi.object({
    screeningAssessmentId: Joi.custom(objectIdValidator).required(),
  }),
  body: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    totalTimeSpent: Joi.number().integer().min(0),
    tabSwitchCount: Joi.number().integer().min(0),
    fullScreenExitCount: Joi.number().integer().min(0),
    releaseScoreImmediately: Joi.boolean().default(false),
    clientId: Joi.custom(objectIdValidator).required(),
    channelId: Joi.custom(objectIdValidator).required(),
    jobId: Joi.custom(objectIdValidator).required(),
  }),
};

const uploadCandidateWebCamSnapShots = {
  body: Joi.object({
    webCamSnapShotId: Joi.string().required(),
    webCamSnapshot: Joi.string().required(),
    candidateProfilePicture: Joi.string().required(),
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    skill: Joi.string().required(),
    questionType: Joi.string().required(),
    questionId: Joi.string().required(),
  }),
};

const uploadCandidateScreenSnapshots = {
  body: Joi.object({
    screenSnapShotId: Joi.string().required(),
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    skill: Joi.string().required(),
    questionType: Joi.string().required(),
    questionId: Joi.custom(objectIdValidator).required(),
  }),
};

const saveCandidateFeedback = {
  body: Joi.object({
    screeningAssessmentId: Joi.custom(objectIdValidator).required(),
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    experienceRating: Joi.number().integer().min(1).max(5),
    questionRating: Joi.number().integer().min(1).max(5),
    feedback: Joi.string().optional().allow(""),
  }),
};

const getVideoPreview = {
  params: Joi.object({
    videoQuestionFileId: Joi.custom(objectIdValidator).required(),
  }),
};

const verifyFileUpload = {
  params: Joi.object({
    fileId: Joi.custom(objectIdValidator).required(),
  }),
};

const generateFileUploadUrl = {
  body: Joi.object({
    originalFilename: Joi.string().min(1).max(255).required(),
    fileType: Joi.string()
      .valid("video", "audio", "image", "document", "general")
      .optional()
      .default("general"),
    mimeType: Joi.string().required(),
    // Optional context fields for structured Azure paths
    clientId: Joi.custom(objectIdValidator).optional(),
    jobId: Joi.custom(objectIdValidator).optional(),
    screeningId: Joi.custom(objectIdValidator).optional(),
    candidateId: Joi.custom(objectIdValidator).optional(),
    candidateScreeningId: Joi.custom(objectIdValidator).optional(),
    clientName: Joi.string().optional(),
    jobName: Joi.string().optional(),
    screeningName: Joi.string().optional(),
    candidateName: Joi.string().optional(),
  }),
};

const analyzeCandidateResponseUri = {
  body: Joi.object({
    fileId: Joi.custom(objectIdValidator).required(),
    question: Joi.string().required(),
    questionId: Joi.custom(objectIdValidator).required(),
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    candidateApplicationId: Joi.custom(objectIdValidator).required(),
    skillName: Joi.string().required(),
    type: Joi.string().valid("video", "audio").required(),
    experience: Joi.string().required(),
    jobRoleId: Joi.custom(objectIdValidator).required(),
    maxTime: Joi.number().integer().min(1).max(10).required(),
    fullScreenExitCount: Joi.number().integer().min(0),
    tabSwitchCount: Joi.number().integer().min(0),
    hasCopyPasteAnalysis: Joi.boolean(),
    copyPasteAnalysis: Joi.object(),
    channelId: Joi.custom(objectIdValidator).required(),
    clientId: Joi.custom(objectIdValidator).required(),
    screeningTestId: Joi.custom(objectIdValidator).required(),
    jobId: Joi.custom(objectIdValidator).required(),
  }),
};

const getFileAuthUrl = {
  params: Joi.object({
    fileId: Joi.custom(objectIdValidator).required(),
  }),
};

const validateAudioPresencePrecheck = {
  body: Joi.object({
    fileId: Joi.custom(objectIdValidator).required(),
    mimetype: Joi.string().optional(),
    mimeType: Joi.string().optional(),
  }),
};

// Programming-specific validators
const runProgrammingCode = {
  body: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    screeningTestId: Joi.custom(objectIdValidator).required(),
    questionId: Joi.custom(objectIdValidator).required(),
    skill: Joi.string().required(),
    code: Joi.string().required(),
    languageId: Joi.number().required(),
    channelId: Joi.custom(objectIdValidator).required(),
    clientId: Joi.custom(objectIdValidator).required(),
    jobId: Joi.custom(objectIdValidator).required(),
  }),
};

const runProgrammingCodeCustomInput = {
  body: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    screeningTestId: Joi.custom(objectIdValidator).required(),
    questionId: Joi.custom(objectIdValidator).required(),
    skill: Joi.string().required(),
    code: Joi.string().required(),
    languageId: Joi.number().required(),
    customInput: Joi.string().optional(),
    channelId: Joi.custom(objectIdValidator).required(),
    clientId: Joi.custom(objectIdValidator).required(),
    jobId: Joi.custom(objectIdValidator).required(),
  }),
};

const saveProgrammingDraft = {
  body: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    screeningTestId: Joi.custom(objectIdValidator).required(),
    questionId: Joi.custom(objectIdValidator).required(),
    skill: Joi.string().required(),
    languageId: Joi.number().required(),
    code: Joi.string().required(),
  }),
};

const getProgrammingDraft = {
  query: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    questionId: Joi.custom(objectIdValidator).required(),
    languageId: Joi.number().required(),
  }),
};

const saveEditorEvents = {
  body: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    questionId: Joi.string().required(),
    skill: Joi.string().required(),
    events: Joi.array().required().min(1),
  }),
};

// Session heartbeat validator
const heartbeat = {
  body: Joi.object({
    candidateScreeningId: Joi.custom(objectIdValidator).required(),
    browserClosing: Joi.boolean().optional().default(false),
  }),
};

// Lighting quality analysis validator
const analyzeLightingQuality = {
  body: Joi.object({
    image: Joi.string().required(), // Base64 encoded image data
    // 💰 CREDIT BILLING: Required for AI credit deduction
    clientId: Joi.custom(objectIdValidator).required(),
    channelId: Joi.custom(objectIdValidator).required(),
    jobId: Joi.custom(objectIdValidator).required(),
    screeningAssessmentId: Joi.custom(objectIdValidator).required(),
  }),
};

module.exports = {
  getScreeningAssessmentById,
  updateCandidateScreening,
  checkCandidateEligibility,
  createCandidateScreening,
  getScreeningQuestionsById,
  updateCandidateResult,
  submitCandidateResult,
  uploadCandidateWebCamSnapShots,
  uploadCandidateScreenSnapshots,
  saveCandidateFeedback,
  authScreeningPreview,
  getVideoPreview,
  verifyFileUpload,
  generateFileUploadUrl,
  analyzeCandidateResponseUri,
  getFileAuthUrl,
  validateAudioPresencePrecheck,
  // Programming-specific validators
  runProgrammingCode,
  runProgrammingCodeCustomInput,
  saveProgrammingDraft,
  getProgrammingDraft,
  saveEditorEvents,
  // Session heartbeat
  heartbeat,
  // Lighting quality analysis
  analyzeLightingQuality,
};
