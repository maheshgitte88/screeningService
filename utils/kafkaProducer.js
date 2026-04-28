/**
 * Kafka Producer for Screening Service
 * Publishes analysis and summary requests to Kafka topics
 *
 * @module KafkaProducer
 * @version 1.0.0
 */

const { v4: uuidv4 } = require("uuid");
const { getProducer, TOPICS } = require("./kafkaClient");
const { info, error } = require("./logger");

/**
 * Publish media analysis request (video/audio)
 */
const publishMediaAnalysisRequest = async (data) => {
  const correlationId = uuidv4();

  const message = {
    correlationId,
    timestamp: new Date().toISOString(),
    jobType: "media-analysis",

    // Common fields (convert ObjectIds to strings)
    candidateScreeningId: data.candidateScreeningId?.toString(),
    questionId: data.questionId?.toString(),
    screeningAssessmentId: data.screeningAssessmentId?.toString(),

    // Required for database save
    jobApplicationId:
      data.candidateApplicationId?.toString() ||
      data.jobApplicationId?.toString(),
    answerFileId: data.fileId?.toString() || data.answerFileId?.toString(),
    fileId: data.fileId?.toString(),

    skillName: data.skillName,
    experience: data.experience,
    jobRole: data.jobRole,
    question: data.question,
    maxTime: data.maxTime,
    idealAnswer: data.idealAnswer,
    rubricPoints: Array.isArray(data.rubricPoints) ? data.rubricPoints : [],

    // Media-specific fields
    fileUri: data.fileUri || data.azureUrl,
    azureUrl: data.azureUrl,
    mimetype: data.mimetype,
    type: data.type, // "video" or "audio"
    fullScreenExitCount: data.fullScreenExitCount,
    tabSwitchCount: data.tabSwitchCount,
    // 💰 CREDIT BILLING: Required for AI credit deduction
    clientId: data.clientId?.toString(),
    channelId: data.channelId?.toString(),
    jobId: data.jobId?.toString(),

    // Reprocessing
    isReprocessed: data.isReprocessed || false,
    reprocessRequestId: data.reprocessRequestId?.toString(),
  };

  const producer = await getProducer();
  await producer.send({
    topic: TOPICS.ANALYSIS_REQUESTS,
    messages: [
      {
        // Key by questionId so different questions for the same candidate fan
        // out across partitions and run in parallel. There is no ordering
        // requirement between an individual candidate's questions; the summary
        // fan-in (bulkCheckAndTriggerSummaryIfComplete) counts completions
        // regardless of arrival order.
        key: data.questionId?.toString() || correlationId,
        value: JSON.stringify(message),
      },
    ],
  });

  info("Published media analysis request to Kafka", {
    correlationId,
    type: data.type,
    candidateScreeningId: data.candidateScreeningId,
    questionId: data.questionId,
  });

  return { correlationId, jobId: correlationId };
};

/**
 * Publish subjective analysis request
 */
const publishSubjectiveAnalysisRequest = async (data) => {
  const correlationId = uuidv4();

  const message = {
    correlationId,
    timestamp: new Date().toISOString(),
    jobType: "subjective-analysis",

    // Common fields (convert ObjectIds to strings)
    candidateScreeningId: data.candidateScreeningId?.toString(),
    questionId: data.questionId?.toString(),
    screeningAssessmentId: data.screeningAssessmentId,

    // Required for database save
    jobApplicationId: data.jobApplicationId?.toString(),

    skillName: data.skillName,
    experience: data.experience,
    jobRole: data.jobRole,
    question: data.question,
    maxTime: data.maxTime,
    type: data.type || "subjective",
    idealAnswer: data.idealAnswer || data.baseAnswer,
    rubricPoints: Array.isArray(data.rubricPoints) ? data.rubricPoints : [],

    // Subjective-specific fields
    candidateAnswer: data.candidateAnswer,
    baseAnswer: data.baseAnswer,
    typingAnalysis: data.typingAnalysis,
    // 💰 CREDIT BILLING: Required for AI credit deduction
    clientId: data.clientId,
    channelId: data.channelId,
    jobId: data.jobId,

    // Reprocessing
    isReprocessed: data.isReprocessed || false,
    reprocessRequestId: data.reprocessRequestId?.toString(),
  };

  const producer = await getProducer();
  await producer.send({
    topic: TOPICS.ANALYSIS_REQUESTS,
    messages: [
      {
        // See media-analysis publisher above — keyed by questionId for
        // cross-question parallelism within a single candidate.
        key: data.questionId?.toString() || correlationId,
        value: JSON.stringify(message),
      },
    ],
  });

  info("Published subjective analysis request to Kafka", {
    correlationId,
    candidateScreeningId: data.candidateScreeningId,
    questionId: data.questionId,
  });

  return { correlationId, jobId: correlationId };
};

/**
 * Publish programming analysis request
 */
const publishProgrammingAnalysisRequest = async (data) => {
  const correlationId = uuidv4();

  const message = {
    correlationId,
    timestamp: new Date().toISOString(),
    jobType: "programming-analysis",

    // Common fields (convert ObjectIds to strings)
    candidateScreeningId: data.candidateScreeningId?.toString(),
    questionId: data.questionId?.toString(),
    screeningAssessmentId: data.screeningAssessmentId,
    skill: data.skill,
    type: "programming",

    // Programming-specific fields
    code: data.code,
    languageId: data.languageId,
    starterCode: data.starterCode,

    // Question context for AI analysis
    questionTitle: data.questionTitle,
    questionDescription: data.questionDescription,
    testCases: data.testCases,

    // Execution results (score is here, not from AI)
    executionSummary: data.executionSummary,

    // Typing analysis and proctoring data
    typingAnalysis: data.typingAnalysis,
    hasTypingAnalysis: data.hasTypingAnalysis,
    fullScreenExitCount: data.fullScreenExitCount,
    tabSwitchCount: data.tabSwitchCount,
    timeSpent: data.timeSpent,
    retakes: data.retakes,
    // 💰 CREDIT BILLING: Required for AI credit deduction
    clientId: data.clientId,
    channelId: data.channelId,
    jobId: data.jobId,

    // Reprocessing
    isReprocessed: data.isReprocessed || false,
    reprocessRequestId: data.reprocessRequestId?.toString(),
  };

  const producer = await getProducer();
  await producer.send({
    topic: TOPICS.ANALYSIS_REQUESTS,
    messages: [
      {
        // See media-analysis publisher above — keyed by questionId for
        // cross-question parallelism within a single candidate.
        key: data.questionId?.toString() || correlationId,
        value: JSON.stringify(message),
      },
    ],
  });

  info("Published programming analysis request to Kafka", {
    correlationId,
    candidateScreeningId: data.candidateScreeningId,
    questionId: data.questionId,
    hasExecutionSummary: !!data.executionSummary,
    executionPassed: data.executionSummary?.passed,
    executionTotal: data.executionSummary?.total,
  });

  return { correlationId, jobId: correlationId };
};

/**
 * Publish summary request
 */
const publishSummaryRequest = async (data) => {
  const correlationId = uuidv4();

  const message = {
    correlationId,
    timestamp: new Date().toISOString(),

    // Convert ObjectIds to strings
    candidateScreeningId: data.candidateScreeningId?.toString(),
    screeningAssessmentId: data.screeningAssessmentId?.toString(),
    releaseScoreImmediately: data.releaseScoreImmediately,
    v2_5Config: data.v2_5Config,
    // 💰 CREDIT BILLING: Required for AI credit deduction
    clientId: data.clientId?.toString(),
    channelId: data.channelId?.toString(),
    jobId: data.jobId?.toString(),

    // Reprocessing
    isReprocessed: data.isReprocessed || false,
  };

  const producer = await getProducer();
  await producer.send({
    topic: TOPICS.SUMMARY_REQUESTS,
    messages: [
      {
        key: data.candidateScreeningId?.toString() || correlationId,
        value: JSON.stringify(message),
      },
    ],
  });

  info("Published summary request to Kafka", {
    correlationId,
    candidateScreeningId: data.candidateScreeningId,
    screeningAssessmentId: data.screeningAssessmentId,
  });

  return { correlationId, jobId: correlationId };
};

module.exports = {
  publishMediaAnalysisRequest,
  publishSubjectiveAnalysisRequest,
  publishProgrammingAnalysisRequest,
  publishSummaryRequest,
};
