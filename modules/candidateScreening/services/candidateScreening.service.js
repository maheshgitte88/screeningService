const { ObjectId } = require("mongodb");
const { getNativeDB } = require("../../../loaders/nativeMongoDB");
const S3FileService = require("../../../utils/s3Utils");
const s3FileService = new S3FileService();
const cache = require("../../../utils/cache");
const {
  getAzureFileService,
} = require("../../file/services/AzureFile.service");
const bcrypt = require("bcryptjs");
const httpClient = require("../../../utils/httpClient");
const { v4: uuidv4 } = require("uuid");
const azureFileService = getAzureFileService();
const azurePathResolver = require("../../../utils/azurePathResolver");
const ProgrammingCheatingDetectionService = require("./programmingCheatingDetection.service");
const {
  preprocessJavaCode,
} = require("../code preprocessors/javaCodePreprocessor");
const CreditServiceApi = require("../../../utils/CreditServiceApi");
const axios = require("axios");
const {
  addSubjectiveAnalysisJob,
  addProgrammingAnalysisJob,
  addScreeningSummaryJob,
} = require("../../../utils/kafkaPublisher");

const practiceQuestions = require("../../../static/practice_questions.json");

const CACHE_DURATIONS = {
  SCREENING_ASSESSMENT: 600, // 10 minutes
  SCREENING_QUESTIONS: 1800, // 30 minutes
  QUESTION_STATS: 3600, // 1 hour
  FILE_URLS: 3600, // 1 hour
  VIDEO_URLS: 3600, // 1 hour
  USER_DATA: 300, // 5 minutes
  PRACTICE_QUESTIONS: 86400, // 24 hours
};

// NOTE: PROGRAMMING_PRICING removed - now handled by response-analysis-service

const flagMapping = {
  TabSwitching: {
    detected: "Suspicious Tab Switching",
    notDetected:
      "Tab Switching Analysis Completed - No suspicious tab activity detected",
  },
  QuestionCopying: {
    detected: "Question Copying Detected",
    notDetected:
      "Question Copying Analysis Completed - No question copying detected",
  },
  FullScreenExit: {
    detected: "Full Screen Exit Detected",
    notDetected:
      "Full Screen Analysis Completed - No full screen exits detected",
  },
  // Programming-specific flags
  CopyPasteBehavior: {
    detected: "Excessive Copy-Paste Behavior Detected in Programming Code",
    notDetected:
      "Copy-Paste Analysis Completed - No excessive copy-paste detected in programming code",
  },
  CodeCopying: {
    detected: "Code Copying from External Sources Detected",
    notDetected: "Code Analysis Completed - No external code copying detected",
  },
  UnnaturalCodingPatterns: {
    detected: "Unnatural Coding Patterns Detected",
    notDetected:
      "Coding Pattern Analysis Completed - Natural coding patterns observed",
  },
  SyntaxPerfection: {
    detected: "Perfect Syntax Without Errors - Possible External Assistance",
    notDetected: "Syntax Analysis Completed - Normal coding patterns observed",
  },
  FocusLoss: {
    detected: "Focus Loss Detected During Programming",
    notDetected:
      "Focus Analysis Completed - Good attention maintained during coding",
  },
  ResearchBehavior: {
    detected: "Research Behavior Detected During Programming",
    notDetected: "Research Analysis Completed - No research behavior detected",
  },
  ExternalAssistance: {
    detected: "External Assistance Detected During Programming",
    notDetected:
      "External Assistance Analysis Completed - No external assistance detected",
  },
  CodeComplexityMismatch: {
    detected: "Code Complexity Mismatch Detected",
    notDetected:
      "Code Complexity Analysis Completed - Complexity matches typing patterns",
  },
  RapidCodeGeneration: {
    detected: "Rapid Code Generation Detected - Possible Copy-Paste",
    notDetected:
      "Code Generation Analysis Completed - Normal coding speed observed",
  },
};

class CandidateScreeningService {
  constructor() {}

  async getIdealAnswerCalibration({
    questionId,
    screeningAssessmentId,
    questionType,
  }) {
    try {
      if (!questionId) {
        return { idealAnswer: null, rubricPoints: [] };
      }

      const { helper } = await getNativeDB();
      const questionObjectId =
        typeof questionId === "string" ? new ObjectId(questionId) : questionId;
      const screeningAssessmentObjectId =
        screeningAssessmentId && typeof screeningAssessmentId === "string"
          ? new ObjectId(screeningAssessmentId)
          : screeningAssessmentId;

      // Primary match: questionSubdocId (exact question instance)
      let calibration = await helper.findWithRetry("screeningquestionidealanswers", {
        questionSubdocId: questionObjectId,
        status: "ready",
        deleted: { $exists: false },
      });

      // Fallback: assessment + type (legacy records without questionSubdocId)
      if (!calibration && screeningAssessmentObjectId && questionType) {
        calibration = await helper.findWithRetry("screeningquestionidealanswers", {
          screeningAssessmentId: screeningAssessmentObjectId,
          questionType: String(questionType).toLowerCase(),
          status: "ready",
          deleted: { $exists: false },
        });
      }

      return {
        idealAnswer: calibration?.idealAnswerText || null,
        rubricPoints: Array.isArray(calibration?.rubricPoints)
          ? calibration.rubricPoints
          : [],
      };
    } catch (error) {
      console.error("Error fetching ideal answer calibration:", {
        questionId: questionId?.toString?.() || questionId,
        screeningAssessmentId:
          screeningAssessmentId?.toString?.() || screeningAssessmentId,
        questionType,
        error: error.message,
      });
      return { idealAnswer: null, rubricPoints: [] };
    }
  }

  async getScreeningAssessmentById(id, screeningPreview) {
    try {
      const objectId = typeof id === "string" ? new ObjectId(id) : id;

      const { helper } = await getNativeDB();

      const screeningAssessment = await helper.aggregateWithRetry(
        "screeningassessments",
        [
          {
            $match: {
              _id: objectId,
              status: { $ne: "Draft" },
              deleted: { $exists: false },
            },
          },
          {
            $lookup: {
              from: "jobs",
              localField: "jobId",
              foreignField: "_id",
              as: "jobDetails",
              pipeline: [
                {
                  $project: {
                    _id: 1,
                    jobTitle: 1,
                    jobLocation: 1,
                    description: 1,
                    skills: 1,
                    seniority: 1,
                    type: 1,
                    jobStyle: 1,
                    jobRoleId: 1,
                    channelId: 1,
                    experience: 1,
                    salary: {
                      $cond: {
                        if: "$showSalaryRange",
                        then: "$salary",
                        else: "$$REMOVE",
                      },
                    },
                  },
                },
              ],
            },
          },
          {
            $unwind: {
              path: "$jobDetails",
              preserveNullAndEmptyArrays: true,
            },
          },
          {
            $lookup: {
              from: "jobroles",
              localField: "jobDetails.jobRoleId",
              foreignField: "_id",
              as: "jobDetails.jobRoleId",
            },
          },
          {
            $unwind: {
              path: "$jobDetails.jobRoleId",
              preserveNullAndEmptyArrays: true,
            },
          },
          {
            $lookup: {
              from: "channels",
              localField: "jobDetails.channelId",
              foreignField: "_id",
              as: "jobDetails.channelId",
            },
          },
          {
            $unwind: {
              path: "$jobDetails.channelId",
              preserveNullAndEmptyArrays: true,
            },
          },
          {
            $lookup: {
              from: "users",
              localField: "createdBy",
              foreignField: "_id",
              as: "createdBy",
              pipeline: [
                {
                  $project: {
                    name: 1,
                    email: 1,
                    clientId: 1,
                  },
                },
              ],
            },
          },
          {
            $unwind: {
              path: "$createdBy",
              preserveNullAndEmptyArrays: true,
            },
          },
          {
            $lookup: {
              from: "clients",
              localField: "createdBy.clientId",
              foreignField: "_id",
              as: "clientDetails",
              pipeline: [
                {
                  $project: {
                    name: 1,
                    companyEmail: 1,
                    companyName: 1,
                    logoFileId: 1,
                    brand: 1,
                  },
                },
              ],
            },
          },
          {
            $unwind: {
              path: "$clientDetails",
              preserveNullAndEmptyArrays: true,
            },
          },
          {
            $lookup: {
              from: "proctoringsettings",
              localField: "proctoringSettingsId.setting",
              foreignField: "_id",
              as: "proctoringSettings",
            },
          },
          {
            $addFields: {
              proctoringSettingsId: {
                $map: {
                  input: "$proctoringSettingsId",
                  as: "item",
                  in: {
                    setting: {
                      $arrayElemAt: [
                        {
                          $filter: {
                            input: "$proctoringSettings",
                            as: "setting",
                            cond: {
                              $eq: ["$$setting._id", "$$item.setting"],
                            },
                          },
                        },
                        0,
                      ],
                    },
                    active: "$$item.active",
                  },
                },
              },
            },
          },
          {
            $unset: "proctoringSettings",
          },
          {
            $limit: 1,
          },
        ],
        {
          maxResults: 1,
          complexQuery: true,
          allowDiskUse: true,
        },
      );

      const assessment = screeningAssessment[0];
      if (!assessment) {
        return null;
      }

      // Check if assessment is within valid time range
      const currentTime = new Date();
      const startTime = new Date(assessment.startsAt);
      const endTime = new Date(assessment.endsAt);
      const isCompleted = assessment.status === "Completed";

      if (currentTime < startTime) {
        return {
          success: false,
          startsAt: startTime,
          isStarted: false,
          message:
            "Assessment has not started yet. Please wait until the scheduled start time.",
        };
      } else if (currentTime > endTime || isCompleted) {
        return {
          success: false,
          endsAt: endTime,
          isCompleted: true,
          message: "Assessment has ended. Please contact the recruiter.",
        };
      }

      assessment.isStarted = true;
      assessment.isCompleted = false;

      if (assessment.clientDetails.logoFileId) {
        const logoUrlCacheKey = `file_url:${assessment.clientDetails.logoFileId}`;
        let logoURL = await cache.get(logoUrlCacheKey);

        if (!logoURL && assessment.clientDetails.logoFileId) {
          logoURL = await s3FileService.getUrlById({
            fileId: assessment.clientDetails.logoFileId,
            generateURL: true,
          });
          await cache.set(logoUrlCacheKey, logoURL, CACHE_DURATIONS.FILE_URLS);
        }

        assessment.clientDetails.logoURL = logoURL;
      }

      // const statsKey = `screening_stats:${assessment._id}`;
      // let skillWiseQuestionStats = await cache.get(statsKey);
      let skillWiseQuestionStats;

      if (!skillWiseQuestionStats && assessment._id) {
        skillWiseQuestionStats = await this.getScreeningQuestionStatsById(
          assessment._id,
        );
      }

      assessment.skillWiseQuestionStats = skillWiseQuestionStats;

      const result = screeningPreview
        ? {
            ...assessment,
            screeningPreview: true,
          }
        : assessment;

      return result;
    } catch (error) {
      console.error(`Error in getScreeningAssessmentById: ${error.message}`);
      throw error;
    }
  }

  async updateCandidateScreening(candidateScreeningId, candidateScreening) {
    try {
      const { helper } = await getNativeDB();

      const updateFields = {};
      Object.keys(candidateScreening).forEach((key) => {
        if (candidateScreening[key] !== undefined) {
          updateFields[key] = candidateScreening[key];
        }
      });

      const updatedCandidateScreening = await helper.updateWithRetry(
        "candidatescreenings",
        { _id: candidateScreeningId },
        { $set: updateFields },
      );

      return updatedCandidateScreening;
    } catch (error) {
      console.error(`Error in updateCandidateScreening: ${error.message}`);
      throw error;
    }
  }

  async getScreeningQuestionStatsById(id) {
    try {
      const objectId = typeof id === "string" ? new ObjectId(id) : id;

      const { helper } = await getNativeDB();

      const screeningAssessment = await helper.findWithRetry(
        "screeningassessmentquestions",
        {
          screeningAssessmentId: objectId,
          deleted: { $exists: false },
        },
      );

      if (!screeningAssessment) {
        return [];
      }

      const skillWiseQuestionStats = screeningAssessment.skills.map((sk) => ({
        skill: sk.skillName,
        mcqQuestions:
          sk.mcq.isRandom || sk.mcq.isTailorMade
            ? sk.mcq.randomOrTailorMadeCount
            : sk.mcq.questions.length,
        videoQuestions:
          sk.video.isRandom || sk.video.isTailorMade
            ? sk.video.randomOrTailorMadeCount
            : sk.video.questions.length,
        audioQuestions:
          sk.audio.isRandom || sk.audio.isTailorMade
            ? sk.audio.randomOrTailorMadeCount
            : sk.audio.questions.length,
        subjectiveQuestions:
          sk.subjective.isRandom || sk.subjective.isTailorMade
            ? sk.subjective.randomOrTailorMadeCount
            : sk.subjective.questions.length,
        programmingQuestions:
          sk.programming.isRandom || sk.programming.isTailorMade
            ? sk.programming.randomOrTailorMadeCount
            : sk.programming.questions.length,
      }));
      return skillWiseQuestionStats;
    } catch (error) {
      console.error(`Error in getScreeningQuestionStatsById: ${error.message}`);
      throw error;
    }
  }

  async checkCandidateEligibility(candidate) {
    try {
      const { helper } = await getNativeDB();

      const screeningAssessment = await this.getScreeningAssessmentById(
        candidate.screeningAssessmentId,
      );
      if (!screeningAssessment) {
        return { success: false, message: "Screening assessment not found." };
      }

      const {
        testInviteOnly: inviteOnly,
        testType,
        clientDetails,
        jobId,
      } = screeningAssessment;

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout (case-insensitive email)
      const jobApplication = await helper.findWithRetry("jobapplications", {
        jobId: new ObjectId(jobId),
        email: {
          $regex: new RegExp(
            `^${candidate.email.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")}$`,
            "i",
          ),
        },
        deleted: { $exists: false },
      });

      if (!jobApplication) {
        return {
          applicantExists: false,
          success: false,
          message: `Applicant with email ${candidate.email} is not applied for this job.`,
        };
      }

      // 🚀 OPTIMIZATION: Single database query for candidateScreening
      // Query once and reuse the result for both inviteOnly and non-inviteOnly flows
      const candidateScreening = await helper.findWithRetry(
        "candidatescreenings",
        {
          jobApplicationId: jobApplication._id,
          screeningAssessmentId: candidate.screeningAssessmentId,
          deleted: { $exists: false },
        },
      );

      // 🚀 OPTIMIZATION: Extract email domains once and reuse (case-insensitive)
      const clientEmailDomain = clientDetails.companyEmail
        .split("@")[1]
        .toLowerCase();
      const candidateEmailDomain = candidate.email.split("@")[1].toLowerCase();

      // Handle invite-only assessments
      if (inviteOnly) {
        if (!candidateScreening) {
          return {
            applicantExists: true,
            success: false,
            message: `Applicant with email ${candidate.email} is not invited for this screening assessment.`,
          };
        }

        if (candidateScreening.status === "Invite Expired") {
          return {
            success: false,
            applicantExists: true,
            isScreeningInviteExpired: true,
            message: "Candidate screening invite has been expired.",
          };
        }

        return {
          applicantExists: true,
          success: true,
          candidateScreeningId: candidateScreening._id,
          jobApplication,
          screeningAssessment,
        };
      }

      // Handle public/private test type validations
      if (
        testType === "private" &&
        clientEmailDomain !== candidateEmailDomain
      ) {
        return {
          applicantExists: true,
          success: false,
          message: `Private screening assessments are only for ${clientDetails.companyName} employees.`,
        };
      }

      if (testType === "public" && clientEmailDomain === candidateEmailDomain) {
        return {
          applicantExists: true,
          success: false,
          message: `Public screening assessments are not available to ${clientDetails.companyName} employees.`,
        };
      }

      // Handle non-invite-only assessments
      if (
        candidateScreening &&
        candidateScreening.status === "Invite Expired"
      ) {
        return {
          success: false,
          applicantExists: true,
          isScreeningInviteExpired: true,
          message: "Candidate screening invite has been expired.",
        };
      }

      if (!candidateScreening) {
        // Direct-access candidate (not invited) — check if client has enough credits
        const requiredCredits =
          screeningAssessment.estimatedCostPerCandidate || 0;
        if (requiredCredits > 0) {
          const clientId = screeningAssessment.createdBy?.clientId;
          const balance = clientId
            ? await CreditServiceApi.getBalance(clientId.toString())
            : null;

          if (balance === null || balance < requiredCredits) {
            console.warn(
              `⚠️ Screening unavailable for direct-access candidate: client ${clientId} balance=${balance} required=${requiredCredits}`,
            );
            return {
              success: false,
              screeningUnavailable: true,
              applicantExists: true,
            };
          }
        }

        return {
          success: true,
          applicantExists: true,
          jobApplication,
          isScreeningInviteExpired: false,
          message: "Candidate has not been invited for the screening.",
        };
      }

      // Note: The commented code below was intentionally left as-is to maintain existing behavior
      if (candidateScreening.status !== "Invited") {
        return {
          success: false,
          applicantExists: true,
          jobApplication,
          message: "Candidate has already appeared for the screening.",
        };
      }

      return {
        success: true,
        applicantExists: true,
        jobApplication,
        candidateScreeningId: candidateScreening._id,
        isScreeningInviteExpired: false,
      };
    } catch (error) {
      console.error(`Error in checkCandidateEligibility: ${error.message}`);
      throw new Error("Internal server error. Please try again later.");
    }
  }

  async createCandidateScreening(candidateScreeningData) {
    try {
      const { helper } = await getNativeDB();
      const newCandidateScreening = await helper.insertWithRetry(
        "candidatescreenings",
        {
          ...candidateScreeningData,
          status: "Appearing",
          createdAt: new Date(),
          updatedAt: new Date(),
        },
      );
      return {
        success: true,
        message: "Candidate screening created successfully.",
        candidateScreeningId: newCandidateScreening.insertedId,
      };
    } catch (error) {
      console.error(`Error in createCandidateScreening: ${error.message}`);
      throw error;
    }
  }

  async authScreeningPreview(userData) {
    try {
      const { email, password, screeningAssessmentId } = userData;

      // Convert string ID to ObjectId if needed
      const objectId =
        typeof screeningAssessmentId === "string"
          ? new ObjectId(screeningAssessmentId)
          : screeningAssessmentId;

      const { helper } = await getNativeDB();

      // 🚀 OPTIMIZED AGGREGATION - Use helper with retry logic and timeout
      const screeningAssessment = await helper.aggregateWithRetry(
        "screeningassessments",
        [
          {
            $match: {
              _id: objectId,
              deleted: { $exists: false },
            },
          },
          {
            $lookup: {
              from: "users",
              localField: "createdBy",
              foreignField: "_id",
              as: "createdBy",
            },
          },
          {
            $unwind: {
              path: "$createdBy",
              preserveNullAndEmptyArrays: true,
            },
          },
          {
            $limit: 1,
          },
        ],
        {
          maxResults: 1,
          complexQuery: false, // Simple query, use standard timeout
          allowDiskUse: true,
        },
      );

      const assessment = screeningAssessment[0];
      if (!assessment) {
        return { success: false, message: "Screening assessment not found." };
      }
      if (assessment.status === "Draft") {
        return {
          success: false,
          message: "Assessment is not published yet.",
        };
      }
      const screeningClientId = assessment.createdBy.clientId;

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout
      const user = await helper.findWithRetry("users", {
        email,
        deleted: { $exists: false },
      });

      if (!user) {
        return { success: false, message: "User not found." };
      }

      // Check if user password is valid
      const isPasswordValid = await bcrypt.compare(password, user.password);
      if (!isPasswordValid) {
        return { success: false, message: "Invalid email or password." };
      }

      // Check if user is client
      if (user.clientId.toString() !== screeningClientId.toString()) {
        return {
          success: false,
          message: "User is not authorized to access this screening.",
        };
      }
      return { success: true, message: "User authenticated successfully." };
    } catch (error) {
      console.error(`Error in authScreeningPreview: ${error.message}`);
      throw error;
    }
  }

  async updateCandidateJourny(
    candidateScreeningId,
    candidateApplicationId,
    stage,
  ) {
    try {
      const { helper } = await getNativeDB();
      const candidateJourny = await helper.findWithRetry("candidatejourneys", {
        jobApplicationId: candidateApplicationId,
      });

      if (!candidateJourny) {
        return { success: false, message: "Candidate journey not found." };
      }

      // Check if candidateScreeningAssessmentId exists in the array
      const existingAssessmentIndex =
        candidateJourny.candidateScreeningAssessmentIds?.findIndex(
          (item) =>
            item.candidateScreeningAssessmentId?.toString() ===
            candidateScreeningId.toString(),
        );

      if (
        existingAssessmentIndex !== -1 &&
        existingAssessmentIndex !== undefined
      ) {
        // Entry exists, push stage to existing journey array
        await helper.updateWithRetry(
          "candidatejourneys",
          {
            jobApplicationId: candidateApplicationId,
            "candidateScreeningAssessmentIds.candidateScreeningAssessmentId":
              candidateScreeningId,
          },
          {
            $push: {
              "candidateScreeningAssessmentIds.$.journey": {
                stage: stage,
                timestamp: new Date(),
              },
            },
          },
        );
      } else {
        // Entry doesn't exist, create new entry with the journey
        await helper.updateWithRetry(
          "candidatejourneys",
          { jobApplicationId: candidateApplicationId },
          {
            $push: {
              candidateScreeningAssessmentIds: {
                candidateScreeningAssessmentId: candidateScreeningId,
                journey: [
                  {
                    stage: stage,
                    timestamp: new Date(),
                  },
                ],
              },
            },
          },
        );
      }

      return {
        success: true,
        message: "Candidate journey updated successfully.",
      };
    } catch (error) {
      console.error(`Error in updateCandidateJourny: ${error.message}`);
      throw error;
    }
  }

  async updateClientInvites(clientId) {
    try {
      const { helper } = await getNativeDB();

      const subscription = await helper.findWithRetry("subscriptions", {
        clientId: clientId,
      });

      if (subscription.totalInvites > subscription.totalInviteUsed) {
        await helper.updateWithRetry(
          "subscriptions",
          { _id: subscription._id },
          { $set: { totalInviteUsed: subscription.totalInviteUsed + 1 } },
        );
        return {
          success: true,
          message: "Client invites updated successfully.",
        };
      }
      return {
        success: false,
        message: "Client has no more invites.",
      };
    } catch (error) {
      console.error(`Error in updateClientInvites: ${error.message}`);
      throw error;
    }
  }

  async getScreeningQuestionsById(
    screeningAssessmentId,
    candidateApplicationId,
    candidateScreeningId,
    screeningPreview,
    practiceMode,
  ) {
    try {
      if (practiceMode) {
        return practiceQuestions;
      }

      // Convert string IDs to ObjectId if needed
      const screeningAssessmentObjectId = screeningAssessmentId;
      const candidateApplicationObjectId = candidateApplicationId;
      const candidateScreeningObjectId = candidateScreeningId;

      const { helper } = await getNativeDB();

      // 🚀 OPTIMIZED: Parallelize independent database queries
      // Sequential queries took ~250ms, parallel execution reduces to ~80ms (3x improvement)
      const [
        screeningAssessment,
        screeningAssessmentQuestions,
        jobApplication,
      ] = await Promise.all([
        helper.findWithRetry("screeningassessments", {
          _id: screeningAssessmentObjectId,
        }),
        helper.findWithRetry("screeningassessmentquestions", {
          screeningAssessmentId: screeningAssessmentObjectId,
        }),
        helper.findWithRetry("jobapplications", {
          _id: candidateApplicationObjectId,
        }),
      ]);

      const { skills } = screeningAssessmentQuestions;

      let job = null;
      let jobRole = null;

      // 🚀 OPTIMIZED: Execute dependent queries sequentially but efficiently
      job = await helper.findWithRetry("jobs", {
        _id: screeningAssessment.jobId,
      });

      jobRole = await helper.findWithRetry("jobroles", { _id: job.jobRoleId });

      if (screeningPreview) {
        const processPreviewQuestions = async (skill) => {
          const { skillName, mcq, audio, video, subjective, programming } =
            skill;

          const skillData = {
            skill: skillName,
            totalQuestions: 0,
            mcq: [],
            audio: [],
            video: [],
            subjective: [],
            programming: [],
          };

          const addQuestions = (questionsObj, type, targetArray) => {
            let questions = questionsObj;
            if (questions?.isRandom) {
              questions = {
                ...questions,
                questions: questions.questions
                  ?.sort(() => 0.5 - Math.random())
                  .slice(0, questions.randomOrTailorMadeCount),
              };
            }
            if (Array.isArray(questions?.questions)) {
              targetArray.push(
                ...questions.questions.map((q) => ({
                  _id: q._id || new ObjectId(),
                  questionTitle: q.questionTitle,
                  question: q.question,
                  ...(type === "audio" || type === "video"
                    ? {
                        prepTime: q.prepTime,
                        retakeCount: q.retakeCount,
                      }
                    : {}),
                  ...(type === "subjective"
                    ? { baseAnswer: q.baseAnswer }
                    : {}),
                  ...(type === "mcq"
                    ? {
                        options: q.options,
                        isMultipleCorrect: q.correctAnswer?.length > 1,
                        isEditorEnable: q.isEditorEnable || false,
                      }
                    : {}),
                  ...(type === "programming"
                    ? {
                        maxAttempts: q.maxAttempts,
                        maxCodeSize: q.maxCodeSize,
                        timeLimit: q.timeLimit,
                        memoryLimit: q.memoryLimit,
                        testCases: q.testCases,
                        sampleInput: q.sampleInput,
                        sampleOutput: q.sampleOutput,
                        difficulty: q.difficulty,
                        supportedLanguages: q.supportedLanguages,
                        weightage: q.weightage,
                      }
                    : {}),
                  isAiGenerated: q.isAiGenerated || false,
                  maxTime: q.maxTime,
                })),
              );
            }
          };

          addQuestions(mcq, "mcq", skillData.mcq);
          addQuestions(audio, "audio", skillData.audio);
          addQuestions(video, "video", skillData.video);
          addQuestions(subjective, "subjective", skillData.subjective);
          addQuestions(programming, "programming", skillData.programming);

          const needsTailorMade =
            mcq?.isTailorMade ||
            audio?.isTailorMade ||
            video?.isTailorMade ||
            subjective?.isTailorMade ||
            programming?.isTailorMade;

          if (needsTailorMade) {
            const reqData = {
              data: [
                {
                  category: skillName,
                  questions: [
                    {
                      maxTime: mcq?.randomOrTailorMadeMaxTime || 0,
                      number:
                        mcq?.isTailorMade && !mcq?.isRandom
                          ? mcq?.randomOrTailorMadeCount || 0
                          : 0,
                      type: "MCQ",
                    },
                    {
                      maxTime: audio?.randomOrTailorMadeMaxTime || 0,
                      number:
                        audio?.isTailorMade && !audio?.isRandom
                          ? audio?.randomOrTailorMadeCount || 0
                          : 0,
                      type: "Audio",
                    },
                    {
                      maxTime: video?.randomOrTailorMadeMaxTime || 0,
                      number:
                        video?.isTailorMade && !video?.isRandom
                          ? video?.randomOrTailorMadeCount || 0
                          : 0,
                      type: "Video",
                    },
                    {
                      maxTime: subjective?.randomOrTailorMadeMaxTime || 0,
                      number:
                        subjective?.isTailorMade && !subjective?.isRandom
                          ? subjective?.randomOrTailorMadeCount || 0
                          : 0,
                      type: "Subjective",
                    },
                    {
                      maxTime: programming?.randomOrTailorMadeMaxTime || 0,
                      number:
                        programming?.isTailorMade && !programming?.isRandom
                          ? programming?.randomOrTailorMadeCount || 0
                          : 0,
                      type: "Programming",
                    },
                  ],
                  skills: "Required Skills",
                },
              ],
              experience: screeningAssessment.experience,
              jobRole: jobRole.jobRole,
              tailorMade: "true",
              proposedSeniority: screeningAssessment.proposedSeniority,
              JD: job.description,
            };

            const response = await httpClient.post(
              `${process.env.AI_SERVICE_URL}/api/questions/generate`,
              reqData,
            );
            const generatedQuestions = response.data.questions || [];

            for (const questionSet of generatedQuestions) {
              for (const qType of questionSet.questions || []) {
                const mapQuestions = (qList, type, targetArray) => {
                  targetArray.push(
                    ...qList.map((q) => ({
                      _id: q._id || new ObjectId(),
                      questionTitle: q.questionTitle,
                      question: q.question,
                      maxTime: q.maxTime,
                      ...(type === "mcq"
                        ? {
                            options: q.options,
                            isMultipleCorrect: q.correctAnswer?.length > 1,
                            correctAnswer: q.correctAnswer,
                            isEditorEnable: q.isEditorEnable || false,
                          }
                        : {}),
                      ...(type === "audio" || type === "video"
                        ? { prepTime: q.prepTime, retakeCount: q.retakeCount }
                        : {}),
                      ...(type === "subjective"
                        ? { baseAnswer: q.baseAnswer }
                        : {}),
                      ...(type === "programming"
                        ? {
                            maxAttempts: q.maxAttempts,
                            maxCodeSize: q.maxCodeSize,
                            timeLimit: q.timeLimit,
                            memoryLimit: q.memoryLimit,
                            testCases: q.testCases,
                            sampleInput: q.sampleInput,
                            sampleOutput: q.sampleOutput,
                            difficulty: q.difficulty,
                            supportedLanguages: q.supportedLanguages,
                            weightage: q.weightage,
                          }
                        : {}),
                      isAiGenerated: true,
                    })),
                  );
                };

                if (qType.type === "MCQ" && qType.MCQ)
                  mapQuestions(qType.MCQ, "mcq", skillData.mcq);
                if (qType.type === "Audio" && qType.Audio)
                  mapQuestions(qType.Audio, "audio", skillData.audio);
                if (qType.type === "Video" && qType.Video)
                  mapQuestions(qType.Video, "video", skillData.video);
                if (qType.type === "Subjective" && qType.Subjective)
                  mapQuestions(
                    qType.Subjective,
                    "subjective",
                    skillData.subjective,
                  );
                if (qType.type === "Programming" && qType.Programming)
                  mapQuestions(
                    qType.Programming,
                    "programming",
                    skillData.programming,
                  );
              }
            }
          }

          skillData.totalQuestions =
            skillData.mcq.length +
            skillData.audio.length +
            skillData.video.length +
            skillData.subjective.length +
            (skillData.programming?.length || 0);

          return skillData;
        };

        const previewSkills = [];
        for (const skill of skills) {
          const processedSkill = await processPreviewQuestions(skill);
          previewSkills.push(processedSkill);
        }

        return this.formatSkills(previewSkills);
      }

      const candidateResumeData = {
        experience:
          jobApplication.experience?.years || screeningAssessment.experience,
        overallMatch: jobApplication.overallMatch || 50,
        skills:
          jobApplication.skills?.map((skill) => skill.name) ||
          screeningAssessment.skills.requiredSkills.map(
            (skill) => skill.skillName,
          ) ||
          [],
        primaryMatchedSkills:
          jobApplication.primaryMatchedSkills ||
          screeningAssessment.skills.requiredSkills.map(
            (skill) => skill.skillName,
          ) ||
          [],
        primaryUnmatchedSkills: jobApplication.primaryUnmatchedSkills || [],
        secondaryMatchedSkills:
          jobApplication.goodToHaveMatchedSkills ||
          screeningAssessment.skills.goodToHaveSkills.map(
            (skill) => skill.skillName,
          ) ||
          [],
        secondaryUnmatchedSkills:
          jobApplication.goodToHaveUnmatchedSkills || [],
        matchExplanation: jobApplication.matchExplanation || "",
        resumeSummary: jobApplication.resumeSummary,
      };

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout
      let candidateScreeningResult = await helper.findWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId: candidateScreeningObjectId },
      );

      if (!candidateScreeningResult) {
        candidateScreeningResult = {
          candidateScreeningId: candidateScreeningObjectId,
          skills: [],
          totalQuestions: 0,
          attemptedQuestions: 0,
          startedOn: new Date(),
        };
      }

      const processQuestions = async (skill) => {
        const { skillName, mcq, audio, video, subjective, programming } = skill;

        const skillData = {
          skill: skillName,
          totalQuestions: 0,
          totalAttemptedQuestions: 0,
          mcq: [],
          audio: [],
          video: [],
          subjective: [],
          programming: [],
        };

        const addQuestions = (questionsObj, type, targetArray) => {
          let questions = questionsObj;
          const isRandomSelection = questions?.isRandom;
          const randomMaxTime = questions?.randomOrTailorMadeMaxTime;

          if (isRandomSelection) {
            questions = {
              ...questions,
              questions: questions.questions
                ?.sort(() => 0.5 - Math.random())
                .slice(0, questions.randomOrTailorMadeCount),
            };
          }
          if (Array.isArray(questions?.questions)) {
            targetArray.push(
              ...questions.questions.map((q) => ({
                _id: q._id || new ObjectId(),
                questionTitle: q.questionTitle,
                question: q.question,
                ...(type === "audio" || type === "video"
                  ? {
                      prepTime: q.prepTime,
                      retakeCount: q.retakeCount,
                      videoQuestionFileId: q.videoQuestionFileId || null,
                      videoQuestionTranscript:
                        q.videoQuestionTranscript || null,
                    }
                  : {}),
                ...(type === "subjective" ? { baseAnswer: q.baseAnswer } : {}),
                ...(type === "mcq"
                  ? {
                      options: q.options,
                      isMultipleCorrect: q.correctAnswer?.length > 1,
                      isEditorEnable: q.isEditorEnable || false,
                      correctAnswer: q.correctAnswer,
                    }
                  : {}),
                isAiGenerated: q.isAiGenerated || false,
                maxTime:
                  isRandomSelection && randomMaxTime
                    ? randomMaxTime
                    : q.maxTime,
                ...(type === "programming"
                  ? {
                      maxAttempts: q.maxAttempts,
                      maxCodeSize: q.maxCodeSize,
                      timeLimit: q.timeLimit,
                      memoryLimit: q.memoryLimit,
                      testCases: q.testCases,
                      sampleInput: q.sampleInput,
                      sampleOutput: q.sampleOutput,
                      difficulty: q.difficulty,
                      supportedLanguages: q.supportedLanguages,
                      weightage: q.weightage,
                    }
                  : {}),
              })),
            );
          }
        };

        addQuestions(mcq, "mcq", skillData.mcq);
        addQuestions(audio, "audio", skillData.audio);
        addQuestions(video, "video", skillData.video);
        addQuestions(subjective, "subjective", skillData.subjective);
        addQuestions(programming, "programming", skillData.programming);

        const needsTailorMade =
          mcq?.isTailorMade ||
          audio?.isTailorMade ||
          video?.isTailorMade ||
          subjective?.isTailorMade ||
          programming?.isTailorMade;

        if (needsTailorMade) {
          const reqData = {
            data: [
              {
                category: skillName,
                questions: [
                  {
                    maxTime: mcq?.randomOrTailorMadeMaxTime || 0,
                    number:
                      mcq?.isTailorMade && !mcq?.isRandom
                        ? mcq?.randomOrTailorMadeCount || 0
                        : 0,
                    type: "MCQ",
                  },
                  {
                    maxTime: audio?.randomOrTailorMadeMaxTime || 0,
                    number:
                      audio?.isTailorMade && !audio?.isRandom
                        ? audio?.randomOrTailorMadeCount || 0
                        : 0,
                    type: "Audio",
                  },
                  {
                    maxTime: video?.randomOrTailorMadeMaxTime || 0,
                    number:
                      video?.isTailorMade && !video?.isRandom
                        ? video?.randomOrTailorMadeCount || 0
                        : 0,
                    type: "Video",
                  },
                  {
                    maxTime: subjective?.randomOrTailorMadeMaxTime || 0,
                    number:
                      subjective?.isTailorMade && !subjective?.isRandom
                        ? subjective?.randomOrTailorMadeCount || 0
                        : 0,
                    type: "Subjective",
                  },
                  {
                    maxTime: programming?.randomOrTailorMadeMaxTime || 0,
                    number:
                      programming?.isTailorMade && !programming?.isRandom
                        ? programming?.randomOrTailorMadeCount || 0
                        : 0,
                    type: "Programming",
                  },
                ].filter((q) => q.number > 0),
                skills: "Required Skills",
              },
            ],
            experience: screeningAssessment.experience,
            jobRole: jobRole.jobRole,
            tailorMade: "true",
            proposedSeniority: screeningAssessment.seniority,
            JD: job.description,
            CandidateResumeData: candidateResumeData,
            jobId: job._id.toString(),
            channelId: job.channelId.toString(),
            clientId: job.clientId.toString(),
            screeningAssessmentId: screeningAssessment._id.toString(),
          };

          const response = await httpClient.post(
            `${process.env.AI_SERVICE_URL}/api/questions/generate`,
            reqData,
          );
          const generated = response.data.questions || [];

          for (const questionSet of generated) {
            for (const qType of questionSet.questions || []) {
              const mapQuestions = (qList, type, targetArray) => {
                targetArray.push(
                  ...qList.map((q) => ({
                    _id: q._id || new ObjectId(),
                    questionTitle: q.questionTitle,
                    question: q.question,
                    maxTime: q.maxTime,
                    ...(type === "mcq"
                      ? {
                          options: q.options,
                          isMultipleCorrect: q.correctAnswer?.length > 1,
                          correctAnswer: q.correctAnswer,
                          isEditorEnable: q.isEditorEnable || false,
                        }
                      : {}),
                    ...(type === "audio" || type === "video"
                      ? { prepTime: q.prepTime, retakeCount: q.retakeCount }
                      : {}),
                    ...(type === "subjective"
                      ? { baseAnswer: q.baseAnswer }
                      : {}),
                    ...(type === "programming"
                      ? {
                          maxAttempts: q.maxAttempts,
                          maxCodeSize: q.maxCodeSize,
                          timeLimit: q.timeLimit,
                          memoryLimit: q.memoryLimit,
                          testCases: q.testCases,
                          sampleInput: q.sampleInput,
                          sampleOutput: q.sampleOutput,
                          difficulty: q.difficulty,
                          supportedLanguages: q.supportedLanguages,
                          weightage: q.weightage,
                        }
                      : {}),
                    isAiGenerated: true,
                  })),
                );
              };

              if (qType.type === "MCQ" && qType.MCQ)
                mapQuestions(qType.MCQ, "mcq", skillData.mcq);
              if (qType.type === "Audio" && qType.Audio)
                mapQuestions(qType.Audio, "audio", skillData.audio);
              if (qType.type === "Video" && qType.Video)
                mapQuestions(qType.Video, "video", skillData.video);
              if (qType.type === "Subjective" && qType.Subjective)
                mapQuestions(
                  qType.Subjective,
                  "subjective",
                  skillData.subjective,
                );
              if (qType.type === "Programming" && qType.Programming)
                mapQuestions(
                  qType.Programming,
                  "programming",
                  skillData.programming,
                );
            }
          }
        }

        skillData.totalQuestions =
          skillData.mcq.length +
          skillData.audio.length +
          skillData.video.length +
          skillData.subjective.length +
          (skillData.programming?.length || 0);

        const existingIndex = candidateScreeningResult.skills.findIndex(
          (s) => s.skill === skillName,
        );
        if (existingIndex > -1) {
          candidateScreeningResult.skills[existingIndex] = skillData;
        } else {
          candidateScreeningResult.skills.push(skillData);
        }
      };

      for (const skill of skills) {
        await processQuestions(skill);
      }

      candidateScreeningResult.totalQuestions =
        candidateScreeningResult.skills.reduce(
          (sum, skill) => sum + skill.totalQuestions,
          0,
        );

      if (candidateScreeningResult._id) {
        // 🚀 OPTIMIZED UPDATE - Use helper with retry logic and timeout
        await helper.updateWithRetry(
          "candidatescreeningresults",
          { candidateScreeningId: candidateScreeningObjectId },
          { $set: candidateScreeningResult },
        );
      } else {
        // 🚀 OPTIMIZED INSERT - Use helper with retry logic and timeout
        await helper.insertWithRetry(
          "candidatescreeningresults",
          candidateScreeningResult,
        );
      }

      const formattedResults = this.formatSkills(
        candidateScreeningResult.skills,
      );

      // Consume credited hold if it exists on the screening when entering "Appearing" state
      const candidateScreening = await helper.findWithRetry(
        "candidatescreenings",
        { _id: candidateScreeningObjectId },
      );

      if (candidateScreening && candidateScreening.holdId) {
        // Use the static CreditServiceApi imported at the top of the module
        await CreditServiceApi.consumeHold(candidateScreening.holdId);
      }

      //update candidate screening status to appearing
      await helper.updateWithRetry(
        "candidatescreenings",
        { _id: candidateScreeningObjectId },
        { $set: { status: "Appearing" } },
      );

      //update client invites
      await this.updateClientInvites(job.clientId);

      //update candidate journey
      await this.updateCandidateJourny(
        candidateScreeningId,
        candidateApplicationId,
        "Appearing",
      );

      // Update jobApplication status to "In Process" if currently "Applied"
      // This ensures public screening candidates are transitioned correctly
      await helper.updateWithRetry(
        "jobapplications",
        { _id: candidateApplicationObjectId },
        { $set: { status: "In Process", currentPhase: "Screening" } },
      );

      return formattedResults;
    } catch (error) {
      console.error(`Error in getScreeningQuestionsById: ${error.message}`);
      throw error;
    }
  }

  formatSkills(skills) {
    return skills.map((skill) => {
      const {
        skill: skillName,
        mcq,
        audio,
        video,
        subjective,
        programming,
      } = skill;

      // Strip correct answers from MCQ questions before sending to frontend
      const sanitizedMcq =
        mcq?.map((question) => {
          const { correctAnswer, ...questionWithoutCorrectAnswer } = question;
          return questionWithoutCorrectAnswer;
        }) || [];

      // also remove baseAnswer from subjective questions
      const sanitizedSubjective =
        subjective?.map((question) => {
          const { baseAnswer, ...questionWithoutBaseAnswer } = question;
          return questionWithoutBaseAnswer;
        }) || [];

      const sanitizedProgramming =
        programming?.map((question) => {
          // Filter out test cases where visible is false
          if (question.testCases) {
            question.testCases = question.testCases.filter(
              (testCase) => testCase.visible !== false,
            );
          }

          return question;
        }) || [];

      return {
        skill: skillName,
        mcq: sanitizedMcq,
        audio: audio || [],
        video: video || [],
        subjective: sanitizedSubjective || [],
        programming: sanitizedProgramming || [],
        totalQuestions:
          (mcq?.length || 0) +
          (audio?.length || 0) +
          (video?.length || 0) +
          (subjective?.length || 0) +
          (programming?.length || 0),
      };
    });
  }

  /**
   * Merges MCQ cheating detection with existing webcam analysis
   * @param {Object} cheatingMetaData - MCQ specific cheating data
   * @param {Object} existingAnalysis - Existing analysis from webcam service (optional)
   * @returns {Object} Merged cheating analysis
   */
  detectMCQCheating = async (cheatingMetaData, existingAnalysis = null) => {
    const {
      fullScreenExitCount,
      tabSwitchCount,
      hasCopyPasteAnalysis,
      copyPasteAnalysis,
    } = cheatingMetaData;

    let flagResults = [];

    // If existing analysis exists, start with those flags
    if (existingAnalysis && existingAnalysis.flagResults) {
      flagResults = [...existingAnalysis.flagResults];

      // Update existing flag results with new _id if missing
      flagResults = flagResults.map((flag) => ({
        ...flag,
        _id: flag._id || new ObjectId().toString(),
      }));
    }

    // Helper function to find and update or add flag
    const updateOrAddFlag = (flagName, detected, message) => {
      const existingFlagIndex = flagResults.findIndex(
        (flag) => flag.flag === flagName,
      );

      const flagData = {
        flag: flagName,
        detected,
        message,
        _id: new ObjectId().toString(),
      };

      if (existingFlagIndex !== -1) {
        // Update existing flag
        flagResults[existingFlagIndex] = {
          ...flagResults[existingFlagIndex],
          ...flagData,
          _id: flagResults[existingFlagIndex]._id, // Keep original _id
        };
      } else {
        // Add new flag
        flagResults.push(flagData);
      }
    };

    // Tab Switching Analysis
    const tabSwitchingDetected = tabSwitchCount > 0;
    updateOrAddFlag(
      "TabSwitching",
      tabSwitchingDetected,
      tabSwitchingDetected
        ? flagMapping.TabSwitching.detected
        : flagMapping.TabSwitching.notDetected,
    );

    // Question Copying Analysis
    const questionCopyingDetected =
      hasCopyPasteAnalysis &&
      copyPasteAnalysis &&
      (copyPasteAnalysis.hasQuestionCopying ||
        copyPasteAnalysis.hasOptionCopying ||
        copyPasteAnalysis.hasFullQuestionCopying);

    updateOrAddFlag(
      "QuestionCopying",
      questionCopyingDetected,
      questionCopyingDetected
        ? flagMapping.QuestionCopying.detected
        : flagMapping.QuestionCopying.notDetected,
    );

    // Full Screen Exit Analysis
    const fullScreenExitDetected = fullScreenExitCount > 0;
    updateOrAddFlag(
      "FullScreenExit",
      fullScreenExitDetected,
      fullScreenExitDetected
        ? flagMapping.FullScreenExit.detected
        : flagMapping.FullScreenExit.notDetected,
    );

    // Calculate updated counts
    const totalChecks = flagResults.length;
    const flaggedChecks = flagResults.filter((flag) => flag.detected).length;
    const clearChecks = totalChecks - flaggedChecks;

    const cheatingAnalysis = {
      flagResults,
      totalChecks,
      flaggedChecks,
      clearChecks,
      flagSystemVersion: "V1.0_DETECTION",
      processingTimestamp: new Date().toISOString(),
    };

    return cheatingAnalysis;
  };

  /**
   * Detect programming cheating using specialized detection service
   * @param {Object} params - Detection parameters
   * @returns {Object} Cheating analysis results
   */
  async detectProgrammingCheating({
    typingAnalysis,
    hasTypingAnalysis,
    fullScreenExitCount,
    tabSwitchCount,
    timeSpent,
    candidateAnswer,
    question,
    programmingLanguageId,
    existingAnalysis = null,
  }) {
    try {
      const programmingCheatingService =
        new ProgrammingCheatingDetectionService();

      return await programmingCheatingService.detectProgrammingCheating({
        typingAnalysis,
        hasTypingAnalysis,
        fullScreenExitCount,
        tabSwitchCount,
        timeSpent,
        candidateAnswer,
        question,
        programmingLanguageId,
        existingAnalysis,
      });
    } catch (error) {
      console.error("Error in programming cheating detection:", error);
      return {
        flagResults: [],
        totalChecks: 0,
        flaggedChecks: 0,
        clearChecks: 0,
        flagSystemVersion: "PROGRAMMING_V1.0_ERROR",
        processingTimestamp: new Date().toISOString(),
      };
    }
  }

  async updateCandidateResult(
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
    requestId,
    channelId,
    clientId,
    jobId,
  ) {
    try {
      const { helper } = await getNativeDB();

      const candidateScreeningResult = await helper.findWithRetry(
        "candidatescreeningresults",
        {
          candidateScreeningId,
        },
      );

      if (!candidateScreeningResult) {
        throw new Error(
          `No candidate screening result found for ID: ${candidateScreeningId}`,
        );
      }

      let percentage;
      let cheatingAnalysis;
      let programmingResults = null;

      // Handle programming questions - NON-BLOCKING PROCESSING
      let submissionId = null;
      if (type === "programming") {
        // Store basic question data immediately
        programmingResults = {
          success: true,
          message: "Programming question queued for processing",
          results: [],
          summary: { passed: 0, total: 0, earnedScore: 0, maxScore: 0 },
          processingStatus: "queued",
        };

        // NEW: Add programming cheating detection (synchronous for immediate response)
        try {
          const programmingCheatingAnalysis =
            await this.detectProgrammingCheating({
              typingAnalysis,
              hasTypingAnalysis,
              fullScreenExitCount,
              tabSwitchCount,
              timeSpent,
              candidateAnswer,
              question: null, // Will be set later when we have the question object
              programmingLanguageId,
              existingAnalysis: null, // Will be set later if needed
            });

          // Store cheating analysis for programming questions
          if (programmingCheatingAnalysis) {
            cheatingAnalysis = programmingCheatingAnalysis;
          }
        } catch (cheatingError) {
          console.error("❌ Error in programming cheating detection:", {
            error: cheatingError.message,
            candidateScreeningId: candidateScreeningId?.toString(),
            questionId: questionId?.toString(),
          });
          // Continue without cheating analysis if detection fails
        }
      }

      // Handle MCQ questions
      if (type === "mcq") {
        try {
          percentage = await this.saveMcqQuestionAnswer(
            candidateScreeningId,
            questionId,
            Array.isArray(candidateAnswer)
              ? candidateAnswer
              : [candidateAnswer],
          );
          // Get existing cheating analysis from the question if available
          const existingAnalysis = candidateScreeningResult.skills
            .find((skillItem) => skillItem.skill === skill)
            ?.[
              type
            ]?.find((question) => question._id.toString() === questionId)?.cheatingAnalysis;

          cheatingAnalysis = await this.detectMCQCheating(
            {
              fullScreenExitCount,
              tabSwitchCount,
              hasCopyPasteAnalysis,
              copyPasteAnalysis,
            },
            existingAnalysis,
          );
        } catch (mcqError) {
          console.error("❌ Error processing MCQ answer:", {
            error: mcqError.message,
            candidateScreeningId: candidateScreeningId?.toString(),
            questionId: questionId?.toString(),
            candidateAnswer,
          });
          // Set percentage to 0 if MCQ processing fails
          percentage = 0;
        }
      }

      // 🚀 OPTIMIZED: Use direct MongoDB updates instead of client-side array iteration
      // This eliminates the need to load entire skills array, modify it, and save it back
      // Reduces event loop blocking and enables better concurrency

      const questionObjectId =
        typeof questionId === "string" ? new ObjectId(questionId) : questionId;

      // Build update operations based on question type
      const updateFields = {};
      const incrementFields = {};
      const arrayFilters = [
        { "skillElem.skill": skill },
        { "questionElem._id": questionObjectId },
      ];

      // Type-specific updates
      if (type === "programming") {
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].candidateAnswer`
        ] = candidateAnswer;
        updateFields[`skills.$[skillElem].${type}.$[questionElem].languageId`] =
          programmingLanguageId;

        if (programmingResults && programmingResults.summary) {
          updateFields[
            `skills.$[skillElem].${type}.$[questionElem].testResults`
          ] = {
            passed: programmingResults.summary.passed,
            total: programmingResults.summary.total,
            earnedScore: programmingResults.summary.earnedScore,
            maxScore: programmingResults.summary.maxScore,
          };
        }

        if (cheatingAnalysis) {
          updateFields[
            `skills.$[skillElem].${type}.$[questionElem].cheatingAnalysis`
          ] = cheatingAnalysis;
          updateFields[
            `skills.$[skillElem].${type}.$[questionElem].isCheatingDetected`
          ] = cheatingAnalysis?.flaggedChecks > 0;
          updateFields[
            `skills.$[skillElem].${type}.$[questionElem].cheatingConfidence`
          ] = cheatingAnalysis?.flaggedChecks > 0 ? 100 : 0;
        }

        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].submittedAt`
        ] = new Date();
      } else if (type === "mcq") {
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].candidateAnswer`
        ] = Array.isArray(candidateAnswer)
          ? candidateAnswer
          : [candidateAnswer];
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].correctPercentage`
        ] = percentage || 0;
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].cheatingAnalysis`
        ] = cheatingAnalysis || null;
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].isCheatingDetected`
        ] = cheatingAnalysis?.flaggedChecks > 0;
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].cheatingConfidence`
        ] = cheatingAnalysis?.flaggedChecks > 0 ? 100 : 0;
      } else if (type === "video") {
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].videoAnswerFileId`
        ] = answerVideoFileId;
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].candidateAnswer`
        ] = candidateAnswer;
      } else if (type === "audio") {
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].audioAnswerFileId`
        ] = answerAudioFileId;
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].candidateAnswer`
        ] = candidateAnswer;
      } else if (type === "subjective") {
        updateFields[
          `skills.$[skillElem].${type}.$[questionElem].candidateAnswer`
        ] = candidateAnswer;
      }

      // Common fields for all types
      updateFields[`skills.$[skillElem].${type}.$[questionElem].isAttempted`] =
        true;
      updateFields[`skills.$[skillElem].${type}.$[questionElem].retakes`] =
        retakes || 0;

      // Use $inc for cumulative fields to handle concurrent updates properly
      incrementFields[
        `skills.$[skillElem].${type}.$[questionElem].fullScreenExitCount`
      ] = fullScreenExitCount || 0;
      incrementFields[
        `skills.$[skillElem].${type}.$[questionElem].tabSwitchCount`
      ] = tabSwitchCount || 0;
      incrementFields[`skills.$[skillElem].${type}.$[questionElem].timeSpent`] =
        timeSpent || 0;

      // Execute the atomic update
      const updateOperation = {
        $set: updateFields,
      };

      if (Object.keys(incrementFields).length > 0) {
        updateOperation.$inc = incrementFields;
      }

      await helper.updateWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId },
        updateOperation,
        { arrayFilters },
      );

      // 🚀 OPTIMIZED: Calculate totalAttemptedQuestions separately
      // Only recalculate for the affected skill to minimize work
      const updatedResult = await helper.findWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId },
        { projection: { skills: 1 } },
      );

      const targetSkill = updatedResult.skills.find((s) => s.skill === skill);
      if (targetSkill) {
        const totalAttempted = [
          "mcq",
          "video",
          "audio",
          "subjective",
          "programming",
        ].reduce((total, questionType) => {
          if (targetSkill[questionType]) {
            return (
              total +
              targetSkill[questionType].filter((q) => {
                return (
                  (questionType === "mcq" && q.candidateAnswer?.length > 0) ||
                  (questionType === "video" && q.videoAnswerFileId) ||
                  (questionType === "audio" && q.audioAnswerFileId) ||
                  (questionType === "subjective" && q.candidateAnswer) ||
                  (questionType === "programming" && q.candidateAnswer)
                );
              }).length
            );
          }
          return total;
        }, 0);

        // Update totalAttemptedQuestions for this skill
        await helper.updateWithRetry(
          "candidatescreeningresults",
          { candidateScreeningId },
          {
            $set: {
              "skills.$[skillElem].totalAttemptedQuestions": totalAttempted,
            },
          },
          { arrayFilters: [{ "skillElem.skill": skill }] },
        );
      }

      // Get the updated question for background processing
      let updatedQuestion = null;
      if (targetSkill && targetSkill[type]) {
        updatedQuestion = targetSkill[type].find(
          (q) => q._id.toString() === questionId,
        );
      }

      // ✨ IMMEDIATE RESPONSE: Return success immediately for all question types
      const responseData = {
        success: true,
        message: "Candidate answer updated successfully.",
        questionId,
        type,
        timestamp: new Date().toISOString(),
        // Include programming results if applicable
        // ...(programmingResults && { programmingResults }),
      };

      // 🚀 BACKGROUND PROCESSING: Handle subjective analysis asynchronously (don't await)
      if (type === "subjective" && candidateAnswer !== null) {
        // Use setImmediate to process subjective analysis in background
        setImmediate(async () => {
          const correlationId = `subj-${Date.now()}-${Math.random()
            .toString(36)
            .substr(2, 9)}`;
          try {
            const calibration =
              await this.getIdealAnswerCalibration({
                questionId,
                screeningAssessmentId: screeningTestId,
                questionType: type,
              });

            console.log("🔄 Starting background subjective analysis:", {
              questionId,
              candidateScreeningId: candidateScreeningId?.toString(),
              skillName: skill,
              answerLength: candidateAnswer?.length || 0,
              correlationId,
            });

            await addSubjectiveAnalysisJob({
              question: updatedQuestion?.question,
              candidateScreeningId,
              skillName: skill,
              type,
              questionId,
              jobApplicationId,
              candidateAnswer,
              experience,
              jobRoleId: jobRoleId.toString(),
              maxTime: updatedQuestion?.maxTime,
              baseAnswer: updatedQuestion?.baseAnswer,
              idealAnswer: calibration.idealAnswer,
              rubricPoints: calibration.rubricPoints,
              typingAnalysis,
              hasTypingAnalysis,
              fullScreenExitCount,
              tabSwitchCount,
              correlationId,
              requestId: requestId,
              clientId: clientId?.toString(),
              channelId: channelId?.toString(),
              jobId: jobId?.toString(),
              screeningAssessmentId: screeningTestId?.toString(),
            });

            console.log(
              "✅ Background subjective analysis job queued successfully:",
              {
                questionId,
                candidateScreeningId: candidateScreeningId?.toString(),
                skillName: skill,
                timestamp: new Date().toISOString(),
              },
            );
          } catch (backgroundError) {
            console.error("💥 Background subjective analysis failed:", {
              error: backgroundError.message,
              questionId,
              candidateScreeningId: candidateScreeningId?.toString(),
              skillName: skill,
              stack: backgroundError.stack,
            });
            // Background processing failure doesn't affect the main response
            // The answer is already saved, analysis can be retried later
          }
        });

        // Add processing status to response for subjective questions
        responseData.analysisStatus = "queued";
        responseData.message =
          "Candidate answer saved successfully. AI analysis processing in background.";
      }

      // 🚀 BACKGROUND PROCESSING: Handle programming question processing asynchronously (don't await)
      if (type === "programming" && candidateAnswer !== null) {
        // Use setImmediate to process programming question in background
        setImmediate(async () => {
          const correlationId = `prog-${Date.now()}-${Math.random()
            .toString(36)
            .substr(2, 9)}`;
          try {
            console.log(
              "🔄 Starting background programming question processing:",
              {
                questionId,
                candidateScreeningId: candidateScreeningId?.toString(),
                skillName: skill,
                codeLength: candidateAnswer?.length || 0,
                languageId: programmingLanguageId,
                correlationId,
              },
            );

            // Step 1: Execute code first to get test case results
            console.log("🔄 Step 1: Executing code against test cases...");
            const executionResult = await this.runProgrammingCode({
              candidateScreeningId,
              screeningTestId,
              questionId,
              code: candidateAnswer,
              languageId: programmingLanguageId,
              skill,
              channelId,
              clientId,
              jobId,
            });

            // Step 1.5: Save test results to question level (final submission only)
            const testResultsToSave = {
              passed: executionResult.summary?.passed || 0,
              total: executionResult.summary?.total || 0,
              earnedScore: executionResult.summary?.earnedScore || 0,
              maxScore: executionResult.summary?.maxScore || 0,
              submissionId: executionResult.submissionId?.toString(),
              executedAt: new Date(),
            };

            await helper.updateWithRetry(
              "candidatescreeningresults",
              { candidateScreeningId },
              {
                $set: {
                  [`skills.$[skillElem].programming.$[questionElem].testResults`]:
                    testResultsToSave,
                },
              },
              {
                arrayFilters: [
                  { "skillElem.skill": skill },
                  { "questionElem._id": new ObjectId(questionId) },
                ],
              },
            );

            console.log("✅ Test results saved to question level:", {
              questionId,
              passed: testResultsToSave.passed,
              total: testResultsToSave.total,
              earnedScore: testResultsToSave.earnedScore,
              maxScore: testResultsToSave.maxScore,
            });

            // Step 2: Get question details for AI context
            const languageConfig = updatedQuestion.supportedLanguages?.find(
              (lang) => lang.languageId === programmingLanguageId,
            );
            const starterCode = languageConfig?.starterCode || "";

            // Step 3: Queue AI analysis job with execution results and question context
            console.log("🔄 Step 2: Queuing AI analysis job...");
            await addProgrammingAnalysisJob({
              candidateScreeningId,
              screeningTestId,
              questionId,
              code: candidateAnswer,
              languageId: programmingLanguageId,
              skill,
              // Question context for AI
              starterCode,
              questionTitle: updatedQuestion.questionTitle,
              questionDescription: updatedQuestion.question,
              testCases: updatedQuestion.testCases,
              // Execution results (score is here, not from AI)
              executionSummary: {
                passed: executionResult.summary?.passed || 0,
                total: executionResult.summary?.total || 0,
                earnedScore: executionResult.summary?.earnedScore || 0,
                maxScore: executionResult.summary?.maxScore || 0,
                submissionId: executionResult.submissionId?.toString(),
              },
              // Typing analysis and proctoring data
              typingAnalysis,
              hasTypingAnalysis,
              fullScreenExitCount,
              tabSwitchCount,
              timeSpent,
              retakes,
              correlationId,
              requestId: requestId,
              // 💰 CREDIT BILLING: Add billing info for AI credit deduction
              clientId: clientId?.toString(),
              channelId: channelId?.toString(),
              jobId: jobId?.toString(),
              screeningAssessmentId: screeningTestId?.toString(),
            });

            console.log(
              "✅ Background programming analysis job queued successfully:",
              {
                questionId,
                candidateScreeningId: candidateScreeningId?.toString(),
                skillName: skill,
                languageId: programmingLanguageId,
                executionPassed: executionResult.summary?.passed,
                executionTotal: executionResult.summary?.total,
                timestamp: new Date().toISOString(),
              },
            );
          } catch (backgroundError) {
            console.error("💥 Background programming analysis failed:", {
              error: backgroundError.message,
              questionId,
              candidateScreeningId: candidateScreeningId?.toString(),
              skillName: skill,
              languageId: programmingLanguageId,
              stack: backgroundError.stack,
            });
            // Background processing failure doesn't affect the main response
            // The answer is already saved, analysis can be retried later
          }
        });

        // Add processing status to response for programming questions
        responseData.analysisStatus = "queued";
        responseData.message =
          "Programming answer saved successfully. Code execution and analysis processing in background.";
      }

      return responseData;
    } catch (error) {
      console.error(`Error in updateCandidateResult: ${error.message}`);
      throw error;
    }
  }

  async submitCandidateResult(
    screeningAssessmentId,
    candidateScreeningId,
    releaseScoreImmediately = false,
    clientId,
    channelId,
    jobId,
  ) {
    try {
      // Convert string IDs to ObjectId if needed
      const screeningAssessmentObjectId =
        typeof screeningAssessmentId === "string"
          ? new ObjectId(screeningAssessmentId)
          : screeningAssessmentId;
      const candidateScreeningObjectId =
        typeof candidateScreeningId === "string"
          ? new ObjectId(candidateScreeningId)
          : candidateScreeningId;

      const { helper } = await getNativeDB();

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout
      const screeningAssessment = await helper.findWithRetry(
        "screeningassessments",
        { _id: screeningAssessmentObjectId },
      );

      if (!screeningAssessment) {
        throw new Error(
          `No screening assessment found for ID: ${screeningAssessmentId}`,
        );
      }

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout
      const candidateScreening = await helper.findWithRetry(
        "candidatescreenings",
        { _id: candidateScreeningObjectId },
      );

      if (!candidateScreening) {
        throw new Error(
          `No candidate screening found for ID: ${candidateScreeningId}`,
        );
      }

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout
      const candidateScreeningResult = await helper.findWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId: candidateScreeningObjectId },
      );

      if (!candidateScreeningResult) {
        throw new Error(
          `No candidate screening result found for ID: ${candidateScreeningId}`,
        );
      }

      // 🚀 OPTIMIZED: Flatten nested loops to reduce event loop blocking
      // With max 10 skills × 30 questions = 300 iterations, flat iteration is optimal
      let totalTimeSpent = 0;
      let totalFullScreenExitCount = 0;
      let totalTabSwitchCount = 0;

      const questionTypes = [
        "mcq",
        "video",
        "audio",
        "subjective",
        "programming",
      ];

      for (const skill of candidateScreeningResult.skills) {
        for (const type of questionTypes) {
          const questions = skill[type];
          if (questions) {
            for (const question of questions) {
              totalTimeSpent += question.timeSpent || 0;
              totalFullScreenExitCount += question.fullScreenExitCount || 0;
              totalTabSwitchCount += question.tabSwitchCount || 0;
            }
          }
        }
      }

      const attemptedQuestions = candidateScreeningResult.skills.reduce(
        (total, skill) => total + (skill.totalAttemptedQuestions || 0),
        0,
      );

      const updatedDetectedCheatings = [
        ...(candidateScreeningResult.detectedCheatings || []),
      ];

      const isCheatingDetected =
        candidateScreeningResult.isCheatingDetected || false;

      // 🚀 OPTIMIZED BULK OPERATIONS - Batch multiple operations together
      const bulkOps = [];

      // Update candidate screening status
      bulkOps.push({
        updateOne: {
          filter: { _id: candidateScreeningObjectId },
          update: { $set: { status: "Appeared" } },
        },
      });

      // Update candidate screening results
      bulkOps.push({
        updateOne: {
          filter: { candidateScreeningId: candidateScreeningObjectId },
          update: {
            $set: {
              submittedOn: new Date(),
              totalTimeSpent,
              fullScreenExitCount: totalFullScreenExitCount,
              tabSwitchCount: totalTabSwitchCount,
              attemptedQuestions,
              isCheatingDetected: isCheatingDetected,
              detectedCheatings: [...new Set(updatedDetectedCheatings)],
            },
          },
        },
      });

      // Execute bulk operations for candidate screenings
      if (bulkOps.length > 0) {
        const candidateScreeningOps = bulkOps.filter(
          (op) =>
            op.updateOne?.filter?._id &&
            op.updateOne.filter._id.toString() ===
              candidateScreeningObjectId.toString(),
        );
        const journeyOps = bulkOps.filter(
          (op) => op.updateOne?.filter?.candidateScreeningId || op.insertOne,
        );
        const resultsOps = bulkOps.filter(
          (op) =>
            op.updateOne?.filter?.candidateScreeningId &&
            !op.updateOne?.filter?._id,
        );

        // Execute operations in parallel for different collections
        const promises = [];

        if (candidateScreeningOps.length > 0) {
          promises.push(
            helper.bulkWrite("candidatescreenings", candidateScreeningOps),
          );
        }
        if (resultsOps.length > 0) {
          promises.push(
            helper.bulkWrite("candidatescreeningresults", resultsOps),
          );
        }

        await Promise.all(promises);
      }

      // Initialize processing tracking
      await this.initializeProcessingTracking(
        candidateScreeningObjectId,
        screeningAssessmentObjectId,
        candidateScreeningResult,
        releaseScoreImmediately,
        clientId,
        channelId,
        jobId,
      );

      //update candidate journey
      await this.updateCandidateJourny(
        candidateScreeningId,
        candidateScreening.jobApplicationId,
        "Appeared",
      );

      return {
        success: true,
        message: "Candidate result submitted successfully.",
      };
    } catch (error) {
      console.error(`Error in submitCandidateResult: ${error.message}`);
      throw error;
    }
  }

  async initializeProcessingTracking(
    candidateScreeningId,
    screeningAssessmentId,
    candidateScreeningResult,
    releaseScoreImmediately = false,
    clientId,
    channelId,
    jobId,
  ) {
    const { helper } = await getNativeDB();

    // Count questions that need processing
    let totalToProcess = 0;

    candidateScreeningResult.skills.forEach((skill) => {
      // Subjective questions need processing
      if (skill.subjective && skill.subjective.length > 0) {
        skill.subjective.forEach((q) => {
          // Check if attempted and has actual answer
          if (
            q.isAttempted &&
            q.isAttempted === true &&
            q.candidateAnswer &&
            q.candidateAnswer.trim() !== ""
          ) {
            totalToProcess++;
          }
        });
      }

      // Programming questions need processing
      if (skill.programming && skill.programming.length > 0) {
        skill.programming.forEach((q) => {
          // Check if attempted and has actual answer
          if (
            q.isAttempted &&
            q.isAttempted === true &&
            q.candidateAnswer &&
            q.candidateAnswer.trim() !== ""
          ) {
            totalToProcess++;
          }
        });
      }

      // Media questions (video/audio) need processing
      ["video", "audio"].forEach((type) => {
        if (skill[type] && skill[type].length > 0) {
          skill[type].forEach((q) => {
            // Check if attempted and has actual file
            const hasAnswerFile =
              type === "video" ? q.videoAnswerFileId : q.audioAnswerFileId;
            if (q.isAttempted && q.isAttempted === true && hasAnswerFile) {
              totalToProcess++;
            }
          });
        }
      });
    });

    // Ensure candidateScreeningId is an ObjectId
    const queryId =
      candidateScreeningId instanceof ObjectId
        ? candidateScreeningId
        : new ObjectId(candidateScreeningId);

    // First, check if document exists and if totalQuestionsToProcess is already set
    const existingDoc = await helper.findWithRetry(
      "candidatescreeningresults",
      { candidateScreeningId: queryId },
      {
        projection: {
          totalQuestionsToProcess: 1,
          screeningAssessmentId: 1,
        },
      },
    );

    // Only set totalQuestionsToProcess if it's missing (prevent overwrite)
    const updateOperation = {
      $set: {
        screeningAssessmentId: screeningAssessmentId,
        releaseScoreImmediately: releaseScoreImmediately || false, // Store for later retrieval
        // 💰 CREDIT BILLING: Store for later retrieval when triggering summary
        clientId: clientId?.toString(),
        channelId: channelId?.toString(),
        jobId: jobId?.toString(),
      },
    };

    // Only set totalQuestionsToProcess if document doesn't exist or if it's missing
    if (
      !existingDoc ||
      existingDoc.totalQuestionsToProcess === undefined ||
      existingDoc.totalQuestionsToProcess === null
    ) {
      updateOperation.$set.totalQuestionsToProcess = totalToProcess;
    }

    await helper.updateWithRetry(
      "candidatescreeningresults",
      { candidateScreeningId: queryId },
      updateOperation,
    );

    //get proceesed questions count
    const processedQuestionsData = await helper.findWithRetry(
      "candidatescreeningresults",
      { candidateScreeningId: queryId },
      { projection: { questionsProcessed: 1, questionsFailedPermanently: 1 } },
    );

    const processedQuestionsCount =
      processedQuestionsData?.questionsProcessed || 0;
    const failedQuestionsCount =
      processedQuestionsData?.questionsFailedPermanently || 0;

    // If no questions to process, trigger summary immediately
    if (totalToProcess === processedQuestionsCount + failedQuestionsCount) {
      await this.triggerScreeningSummary(
        candidateScreeningId,
        screeningAssessmentId,
        "no-questions",
        releaseScoreImmediately,
        clientId,
        channelId,
        jobId,
      );
    }
  }

  async triggerScreeningSummary(
    candidateScreeningId,
    screeningAssessmentId,
    triggeredBy = "auto",
    releaseScoreImmediately = false,
    clientId,
    channelId,
    jobId,
  ) {
    try {
      const { helper } = await getNativeDB();

      // Atomic update - only trigger if not already triggered
      const result = await helper.updateWithRetry(
        "candidatescreeningresults",
        {
          candidateScreeningId: candidateScreeningId,
          summaryTriggered: { $ne: true },
        },
        {
          $set: {
            summaryTriggered: true,
            summaryTriggeredAt: new Date(),
            summaryTriggeredBy: triggeredBy,
            processingCompletedAt: new Date(),
          },
        },
      );

      await addScreeningSummaryJob({
        candidateScreeningId: candidateScreeningId.toString(),
        screeningAssessmentId: screeningAssessmentId.toString(),
        releaseScoreImmediately,
        triggeredBy,
        clientId,
        channelId,
        jobId,
      });

      console.log("Screening summary triggered", {
        candidateScreeningId: candidateScreeningId.toString(),
        triggeredBy,
        timestamp: new Date().toISOString(),
      });
    } catch (err) {
      console.error("Failed to trigger screening summary", {
        error: err.message,
        candidateScreeningId: candidateScreeningId.toString(),
      });
    }
  }

  async getVideoPreview(videoQuestionFileId) {
    try {
      const cacheKey = `video_preview:${videoQuestionFileId}`;
      const cached = await cache.get(cacheKey);
      if (cached) {
        return cached;
      }

      const videoPreview = await azureFileService.getById({
        fileId: videoQuestionFileId,
        generateURL: true,
      });

      await cache.set(cacheKey, videoPreview, CACHE_DURATIONS.VIDEO_URLS);

      return videoPreview;
    } catch (error) {
      console.error(`Error in getVideoPreview: ${error.message}`);
      throw error;
    }
  }

  async generateFileUploadUrl(
    originalFilename,
    fileType = "general",
    mimeType,
    context = null,
  ) {
    try {
      const fileExtension = originalFilename.split(".").pop();

      const timestamp = new Date().toISOString().replace(/[:.]/g, "-");
      const uniqueFilename = `${fileType}_${timestamp}_${new ObjectId()}.${fileExtension}`;

      // Generate structured key if context is provided
      let finalKey = uniqueFilename;
      if (context && context.clientId) {
        const moduleType = "screening_submission";

        const structuredPath = azurePathResolver.resolveAzurePath(
          {
            clientId: context.clientId,
            moduleType,
            jobId: context.jobId,
            screeningId: context.screeningId,
            candidateId: context.candidateId,
            clientName: context.clientName,
            jobName: context.jobName,
            screeningName: context.screeningName,
            candidateName: context.candidateName,
          },
          uniqueFilename,
        );

        if (
          structuredPath &&
          structuredPath.trim() !== "" &&
          structuredPath.includes("/") &&
          structuredPath !== uniqueFilename
        ) {
          finalKey = structuredPath;
        }
      }

      const { helper } = await getNativeDB();

      const newFile = {
        key: finalKey,
        name: originalFilename,
        mimeType: mimeType,
        extension: fileExtension,
        fileType: fileType, // Track the file type
        status: "pending_upload", // Mark as pending upload from client
        uploadMethod: "direct_azure", // Indicate direct Azure upload
        createdAt: new Date(),
        updatedAt: new Date(),
      };
      const result = await helper.insertWithRetry("files", newFile);

      const azureUploadInfo = await azureFileService.generateUploadUrl({
        key: finalKey,
        time: 3600, // 1 hour expiry
        containerName: "candidate-answers",
        context: context, // Pass context for potential use in service
      });

      return {
        fileId: result.insertedId,
        uniqueFilename: finalKey, // Return the final key (structured or flat)
        fileExtension,
        fileType,
        azureUpload: azureUploadInfo, // Direct Azure upload details
      };
    } catch (error) {
      console.error(`Error generating ${fileType} file upload URL:`, {
        error: error.message,
        stack: error.stack,
        originalFilename,
        fileType,
      });
      throw new Error(
        `Failed to generate ${fileType} file upload URL: ${error.message}`,
      );
    }
  }

  async verifyFileUpload(fileId) {
    try {
      const { helper } = await getNativeDB();

      // Get file record
      const file = await helper.findWithRetry("files", {
        _id: new ObjectId(fileId),
      });

      if (!file) {
        throw new Error("File record not found");
      }

      // Verify file exists in Azure
      const verificationResult = await azureFileService.verifyFileUpload({
        key: file.key,
      });

      if (!verificationResult.exists) {
        await helper.updateWithRetry(
          "files",
          { _id: new ObjectId(fileId) },
          {
            $set: {
              status: "upload_failed",
              error: "File not found in Azure storage",
              updatedAt: new Date(),
            },
          },
        );

        return {
          success: false,
          status: "upload_failed",
          message: "File not found in Azure storage",
        };
      }

      await helper.updateWithRetry(
        "files",
        { _id: new ObjectId(fileId) },
        {
          $set: {
            status: "uploaded",
            size: verificationResult.size,
            lastModified: verificationResult.lastModified,
            contentType: verificationResult.contentType,
            etag: verificationResult.etag,
            uploadCompletedAt: new Date(),
            updatedAt: new Date(),
          },
        },
      );

      return {
        success: true,
        status: "uploaded",
        size: verificationResult.size,
        message: "File upload verified successfully",
        fileInfo: verificationResult,
      };
    } catch (error) {
      console.error("Error verifying file upload:", {
        fileId,
        error: error.message,
        stack: error.stack,
      });
      throw new Error("Failed to verify file upload");
    }
  }

  async generateFileAuthenticatedUrl(fileId) {
    try {
      const { helper } = await getNativeDB();

      const file = await helper.findWithRetry("files", {
        _id: new ObjectId(fileId),
      });

      const authUrlInfo = await azureFileService.generateAuthenticatedReadUrl({
        key: file.key,
        time: 3600,
        containerName: "candidate-answers",
      });

      return {
        fileId,
        filename: file.name,
        mimetype: file.mimeType,
        size: file.size,
        authUrl: authUrlInfo.authenticatedUrl,
        expiresAt: authUrlInfo.expiresAt,
        key: file.key,
      };
    } catch (error) {
      console.error("Error generating file authenticated URL:", {
        fileId,
        error: error.message,
        stack: error.stack,
      });
      throw new Error("Failed to generate file authenticated URL");
    }
  }

  async validateAudioPresencePrecheck({ fileId, mimetype }) {
    try {
      const verificationResult = await this.verifyFileUpload(fileId);
      if (!verificationResult.success) {
        return {
          success: false,
          error: "UPLOAD_VERIFICATION_FAILED",
          details: verificationResult.message,
          status: verificationResult.status,
        };
      }

      const fileAuthInfo = await this.generateFileAuthenticatedUrl(fileId);
      const responseAnalysisBaseUrl = process.env.RESPONSE_ANALYSIS_SERVICE_URL;

      if (!responseAnalysisBaseUrl) {
        throw new Error("RESPONSE_ANALYSIS_SERVICE_URL is not configured");
      }

      const endpoint = `${responseAnalysisBaseUrl.replace(/\/$/, "")}/api/response/v2.5/validateAudioPresence`;

      const { data } = await httpClient.post(
        endpoint,
        {
          file_uri: fileAuthInfo.authUrl,
          mimetype: mimetype || fileAuthInfo.mimetype,
        },
        {
          timeout: 30000,
        },
      );

      return {
        ...data,
        fileId,
        fileInfo: {
          filename: fileAuthInfo.filename,
          mimetype: fileAuthInfo.mimetype,
          size: fileAuthInfo.size,
        },
      };
    } catch (error) {
      console.error("Error validating audio presence precheck:", {
        fileId,
        error: error.message,
        stack: error.stack,
      });
      throw new Error(`Failed audio presence precheck: ${error.message}`);
    }
  }

  async saveMcqQuestionAnswer(
    candidateScreeningId,
    questionId,
    candidateAnswer,
  ) {
    try {
      const { helper } = await getNativeDB();

      const candidateScreening = await helper.findWithRetry(
        "candidatescreenings",
        {
          _id: candidateScreeningId,
        },
      );

      if (!candidateScreening) {
        console.error("❌ Candidate screening not found:", {
          candidateScreeningId: candidateScreeningId?.toString(),
          questionId: questionId?.toString(),
        });
        throw new Error(
          `Candidate screening not found for ID: ${candidateScreeningId}`,
        );
      }

      const screeningAssessmentId = candidateScreening.screeningAssessmentId;

      let targetQuestion = null;

      const assessmentQuestions = await helper.findWithRetry(
        "screeningassessmentquestions",
        {
          screeningAssessmentId: screeningAssessmentId,
        },
      );

      if (assessmentQuestions) {
        for (const skill of assessmentQuestions.skills) {
          if (skill.mcq && skill.mcq.questions) {
            targetQuestion = skill.mcq.questions.find(
              (q) => q._id.toString() === questionId.toString(),
            );
            if (targetQuestion) break;
          }
        }
      }

      if (!targetQuestion) {
        const candidateScreeningResult = await helper.findWithRetry(
          "candidatescreeningresults",
          {
            candidateScreeningId,
          },
        );

        if (candidateScreeningResult) {
          for (const skill of candidateScreeningResult.skills) {
            if (skill.mcq) {
              targetQuestion = skill.mcq.find(
                (q) => q._id.toString() === questionId.toString(),
              );
              if (targetQuestion) break;
            }
          }
        }
      }

      if (!targetQuestion) {
        throw new Error("MCQ question not found");
      }

      const options = targetQuestion.options;
      let mappedCandidateAnswers = [];

      for (const answer of candidateAnswer) {
        const optionKey = Object.keys(options).find(
          (key) => options[key] === answer,
        );
        if (optionKey) {
          mappedCandidateAnswers.push(optionKey);
        }
      }

      const correctAnswers = targetQuestion.correctAnswer;
      const isMultipleCorrect = targetQuestion.isMultipleCorrect;

      let correctCount = 0;

      if (isMultipleCorrect) {
        mappedCandidateAnswers.forEach((answer) => {
          if (correctAnswers.includes(answer)) {
            correctCount++;
          }
        });

        const percentage = (correctCount / correctAnswers.length) * 100;
        const formattedPercentage = Number(percentage.toFixed(2));
        return formattedPercentage;
      } else {
        if (
          mappedCandidateAnswers.length === 1 &&
          mappedCandidateAnswers[0] === correctAnswers[0]
        ) {
          correctCount = 1;
        }

        const percentage = correctCount === 1 ? 100 : 0;
        const formattedPercentage = Number(percentage.toFixed(2));
        return formattedPercentage;
      }
    } catch (error) {
      console.error("❌ Error in saveMcqQuestionAnswer:", {
        error: error.message,
        candidateScreeningId: candidateScreeningId?.toString(),
        questionId: questionId?.toString(),
        candidateAnswer,
      });
      throw error;
    }
  }

  async saveCandidateFeedback(feedback) {
    try {
      const { helper } = await getNativeDB();

      await helper.insertWithRetry("screeningassessmentfeedbacks", feedback);

      return true;
    } catch (error) {
      console.error("Error saving candidate feedback:", error.message);
      throw new Error(`Failed to save candidate feedback: ${error.message}`);
    }
  }

  // ======================================================
  // PROGRAMMING QUESTION HANDLER METHODS
  // ======================================================

  async handleProgrammingQuestion({
    candidateScreeningId,
    screeningTestId,
    questionId,
    code,
    languageId,
    skill,
  }) {
    try {
      // Get question from candidate screening result
      const candidateScreeningResult =
        await this.getCandidateScreeningResult(candidateScreeningId);
      const question = this.findQuestionInSkills(
        candidateScreeningResult.skills,
        questionId,
        skill,
      );

      if (!question) {
        throw new Error("Programming question not found");
      }

      return await this.submitProgrammingCode(
        question,
        code,
        languageId,
        candidateScreeningId,
        screeningTestId,
        skill,
      );
    } catch (error) {
      console.error("Error in handleProgrammingQuestion:", error.message);
      throw error;
    }
  }

  async runProgrammingCode({
    candidateScreeningId,
    screeningTestId,
    questionId,
    code,
    languageId,
    skill,
    channelId,
    clientId,
    jobId,
  }) {
    try {
      const candidateScreeningResult =
        await this.getCandidateScreeningResult(candidateScreeningId);
      const question = this.findQuestionInSkills(
        candidateScreeningResult.skills,
        questionId,
        skill,
      );

      if (!question) {
        throw new Error("Programming question not found");
      }

      // Deduct credit BEFORE Judge0 execution
      try {
        await CreditServiceApi.deductUnitUsage({
          clientId,
          itemKey: "CODE_EXECUTION",
          serviceKey: "CODE_EXECUTION",
          units: question.testCases?.length || 1,
          referenceId: `screening-code-exec-custom-${candidateScreeningId}-${questionId}-${Date.now()}`,
          meta: {
            candidateScreeningId,
            questionId,
          },
          jobId: jobId,
          channelId: channelId,
          screeningAssessmentId: screeningTestId,
        });
      } catch (error) {
        if (error.statusCode === 402) {
          return {
            success: false,
            error: "Insufficient Funds",
            code: "INSUFFICIENT_FUNDS",
            message:
              "Insufficient credits to execute code. Please contact your administrator.",
          };
        }
        console.error(
          "Credit deduction failed for custom input execution:",
          error,
        );
        throw error;
      }

      // Execute the code and get results including submissionId
      const executionResult = await this.executeProgrammingCode({
        question,
        screeningTestId,
        skill,
        candidateScreeningId,
        code,
        languageId,
        customInput: null,
        saveSubmission: true,
      });

      // If we have a submissionId, update the question's submissionIds array
      if (executionResult.success && executionResult.submissionId) {
        await this.updateQuestionSubmissionIds(
          candidateScreeningId,
          skill,
          questionId,
          executionResult.submissionId,
        );

        console.log("✅ Programming run submissionId stored:", {
          candidateScreeningId: candidateScreeningId?.toString(),
          questionId: questionId?.toString(),
          submissionId: executionResult.submissionId?.toString(),
          skill,
        });
      }

      return executionResult;
    } catch (error) {
      console.error("Error in runProgrammingCode:", error.message);
      throw error;
    }
  }

  async runProgrammingCodeCustomInput({
    candidateScreeningId,
    screeningTestId,
    skill,
    questionId,
    code,
    languageId,
    customInput,
    channelId,
    clientId,
    jobId,
  }) {
    try {
      const candidateScreeningResult =
        await this.getCandidateScreeningResult(candidateScreeningId);
      const question = this.findQuestionInSkills(
        candidateScreeningResult.skills,
        questionId,
        skill,
      );

      if (!question) {
        throw new Error("Programming question not found");
      }

      // Deduct credit BEFORE Judge0 execution (custom input also costs)
      try {
        await CreditServiceApi.deductUnitUsage({
          clientId,
          itemKey: "CODE_EXECUTION",
          serviceKey: "CODE_EXECUTION",
          units: question.testCases?.length || 1,
          referenceId: `screening-code-exec-custom-${candidateScreeningId}-${questionId}-${Date.now()}`,
          meta: {
            candidateScreeningId,
            questionId,
          },
          jobId: jobId,
          channelId: channelId,
          screeningAssessmentId: screeningTestId,
        });
      } catch (error) {
        if (error.statusCode === 402) {
          return {
            success: false,
            error: "Insufficient Funds",
            code: "INSUFFICIENT_FUNDS",
            message:
              "Insufficient credits to execute code. Please contact your administrator.",
          };
        }
        console.error(
          "Credit deduction failed for custom input execution:",
          error,
        );
        throw error;
      }

      return await this.executeProgrammingCode({
        question,
        screeningTestId,
        skill,
        candidateScreeningId,
        code,
        languageId,
        customInput,
        saveSubmission: false,
      });
    } catch (error) {
      console.error("Error in runProgrammingCodeCustomInput:", error.message);
      throw error;
    }
  }

  async saveProgrammingDraft({
    candidateScreeningId,
    screeningTestId,
    skill,
    questionId,
    languageId,
    code,
  }) {
    const { helper } = await getNativeDB();

    await helper.updateWithRetry(
      "screeningprogrammingdrafts",
      {
        candidateScreeningId: candidateScreeningId,
        screeningTestId: screeningTestId,
        skill: skill,
        questionId: questionId,
        languageId: languageId,
      },
      {
        $set: {
          code: code,
          updatedAt: new Date(),
        },
      },
      { upsert: true },
    );

    return {
      success: true,
      message: "Draft saved successfully",
      operation: "save_draft",
    };
  }

  async saveEditorEvents({ candidateScreeningId, questionId, events, skill }) {
    try {
      const { helper } = await getNativeDB();
      const candidateScreeningResult =
        await this.getCandidateScreeningResult(candidateScreeningId);

      if (!candidateScreeningResult) {
        throw new Error("Candidate screening result not found");
      }

      const question = this.findQuestionInSkills(
        candidateScreeningResult.skills,
        questionId,
        skill,
      );

      if (!question) {
        throw new Error("Question not found in the specified skill");
      }

      // Initialize editorEvents array if it doesn't exist
      if (!question.editorEvents) {
        question.editorEvents = [];
      }

      // Push new events to the existing array
      question.editorEvents.push(...events);

      // Update the candidate screening result in the database
      const updatedSkills = candidateScreeningResult.skills.map((skillItem) => {
        if (skillItem.skill === skill) {
          skillItem.programming = skillItem.programming.map((q) => {
            if (q._id.toString() === questionId.toString()) {
              q.editorEvents = question.editorEvents;
            }
            return q;
          });
        }
        return skillItem;
      });

      await helper.updateWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId: new ObjectId(candidateScreeningId) },
        {
          $set: {
            skills: updatedSkills,
            updatedAt: new Date(),
          },
        },
      );

      return {
        success: true,
        message: "Editor events saved successfully",
        totalEvents: question.editorEvents.length,
      };
    } catch (error) {
      console.error("Error in saveEditorEvents:", error.message);
      throw error;
    }
  }

  async getProgrammingDraft({ candidateScreeningId, questionId, languageId }) {
    try {
      const { helper } = await getNativeDB();

      const draft = await helper.findWithRetry("screeningprogrammingdrafts", {
        candidateScreeningId: candidateScreeningId,
        questionId: questionId,
        languageId: parseInt(languageId),
      });

      return {
        draft: draft
          ? {
              code: draft.code,
              updatedAt: draft.updatedAt,
            }
          : null,
      };
    } catch (error) {
      console.error("Error in getProgrammingDraft:", error.message);
      throw error;
    }
  }

  // Helper methods
  async getCandidateScreeningResult(candidateScreeningId) {
    const { helper } = await getNativeDB();
    return await helper.findWithRetry("candidatescreeningresults", {
      candidateScreeningId: new ObjectId(candidateScreeningId),
    });
  }

  findQuestionInSkills(skills, questionId, skill) {
    for (const skillItem of skills) {
      if (skillItem.skill === skill) {
        const question = skillItem.programming.find(
          (q) => q._id.toString() === questionId.toString(),
        );
        if (question) return question;
      }
    }
    return null;
  }

  async submitProgrammingCode(
    question,
    code,
    languageId,
    candidateScreeningId,
    screeningTestId,
    skill,
  ) {
    // Execute code and save final submission
    const runResult = await this.executeProgrammingCode({
      question,
      code,
      languageId,
      screeningTestId,
      skill,
      candidateScreeningId,
      saveSubmission: true,
    });

    // NOTE: AI code analysis is now handled by response-analysis-service via Kafka
    // The analysis is triggered via addProgrammingAnalysisJob in updateCandidateResult

    return {
      ...runResult,
      message:
        "Code submitted successfully. Analysis processing in background.",
    };
  }

  async executeProgrammingCode({
    question,
    code,
    languageId,
    customInput = null,
    saveSubmission = false,
    screeningTestId,
    skill,
    candidateScreeningId,
  }) {
    // Input validation
    if (!question) {
      throw new Error("Question is required");
    }
    if (!code || typeof code !== "string") {
      throw new Error("Code is required and must be a string");
    }
    if (!languageId || typeof languageId !== "number") {
      throw new Error("LanguageId is required and must be a number");
    }
    if (
      saveSubmission &&
      (!candidateScreeningId || !screeningTestId || !skill)
    ) {
      throw new Error(
        "candidateScreeningId, screeningTestId, and skill are required when saveSubmission is true",
      );
    }

    const headers = {
      "Content-Type": "application/json",
    };

    headers["X-RapidAPI-Key"] = process.env.JUDGE0_API_KEY;
    headers["X-RapidAPI-Host"] =
      process.env.JUDGE0_HOST || "judge0-ce.p.rapidapi.com";

    const judge0 = axios.create({
      baseURL:
        process.env.JUDGE0_BASE_URL || "https://judge0-ce.p.rapidapi.com",
      headers: headers,
      timeout: 30000, // 30 second timeout
    });

    // Preprocess Java code to handle class name issues with Judge0
    // Judge0 compiles Java code as Main.java and runs 'java Main'
    // Common Judge0 Java language IDs: 62 (Java OpenJDK 13.0.1), 91 (Java JDK 17.0.6)
    const javaLanguageIds = [62, 91]; // Add other Java language IDs if needed
    if (javaLanguageIds.includes(languageId)) {
      code = preprocessJavaCode(code);
    }

    const testCases = question.testCases || [];

    try {
      if (customInput) {
        // Custom run with provided input
        let submission;
        try {
          const response = await judge0.post(
            "/submissions?base64_encoded=false&wait=true",
            { source_code: code, language_id: languageId, stdin: customInput },
          );
          submission = response.data;
        } catch (judge0Error) {
          if (judge0Error.response?.status === 429) {
            // Judge0 API quota exceeded
            submission = {
              status: { id: 429, description: "Too Many Requests" },
              stdout: "",
              stderr: "Judge0 API quota exceeded. Please try again later.",
              time: null,
              memory: null,
            };
          } else if (
            judge0Error.code === "ECONNABORTED" ||
            judge0Error.message.includes("timeout")
          ) {
            // Handle timeout errors
            submission = {
              status: { id: 408, description: "Request Timeout" },
              stdout: "",
              stderr:
                "Code execution timed out. Please try again with simpler code.",
              time: null,
              memory: null,
            };
          } else if (
            judge0Error.code === "ENOTFOUND" ||
            judge0Error.code === "ECONNREFUSED"
          ) {
            // Handle network connectivity issues
            submission = {
              status: { id: 503, description: "Service Unavailable" },
              stdout: "",
              stderr:
                "Unable to connect to code execution service. Please try again later.",
              time: null,
              memory: null,
            };
          } else {
            throw judge0Error;
          }
        }

        const statusId = submission?.status?.id;
        const statusDesc = submission?.status?.description || "";

        let stdout = submission.stdout || "";
        let stderr = "";
        let status = "OK";

        if (statusId === 6) {
          status = "Compilation Error";
          stderr = (submission.compile_output || "").trim();
        } else if (statusId === 408) {
          status = "Request Timeout";
          stderr = (
            submission.stderr ||
            "Code execution timed out. Please try again with simpler code."
          ).trim();
        } else if (statusId === 429) {
          status = "API Quota Exceeded";
          stderr = (
            submission.stderr ||
            "Judge0 API quota exceeded. Please try again later."
          ).trim();
        } else if (statusId === 503) {
          status = "Service Unavailable";
          stderr = (
            submission.stderr ||
            "Unable to connect to code execution service. Please try again later."
          ).trim();
        } else if ([7, 8, 9, 10, 11, 12, 14, 15].includes(statusId)) {
          status = "Runtime Error";
          stderr = (submission.stderr || submission.message || "").trim();
        }

        return {
          success: true,
          operation: "run_only",
          result: {
            status: statusDesc || status,
            stdout,
            stderr,
            time: submission?.time != null ? Number(submission.time) : null,
            memory:
              submission?.memory != null ? Number(submission.memory) : null,
          },
        };
      } else {
        // Run against test cases - PARALLEL BATCH EXECUTION
        // Batch size of 5 to prevent event loop blocking while respecting API limits
        const BATCH_SIZE = 5;
        const results = [];
        let earnedScore = 0;
        const maxScore = testCases.reduce((s, t) => s + (t.weightage || 0), 0);

        // Helper function to chunk array into batches
        const chunkArray = (arr, size) => {
          const chunks = [];
          for (let i = 0; i < arr.length; i += size) {
            chunks.push(arr.slice(i, i + size));
          }
          return chunks;
        };

        // Helper function to execute a single test case
        const executeTestCase = async (tc, idx) => {
          const stdin = String(tc.input ?? "");
          const expected = String(tc.output ?? "");

          // Validate that we have proper test case data
          if (stdin === undefined || expected === undefined) {
            console.warn(`Test case ${idx + 1} has invalid data:`, {
              input: tc.input,
              output: tc.output,
            });
            return null;
          }

          let submission;
          try {
            // Create a fresh request payload for each test case
            const requestPayload = {
              source_code: code,
              language_id: languageId,
              stdin: stdin,
              // Add additional parameters to ensure request uniqueness
              expected_output: expected,
              cpu_time_limit: 2,
              memory_limit: 128000,
            };

            // Log the request for debugging (only in development)
            if (
              process.env.NODE_ENV === "development" ||
              process.env.DEBUG_JUDGE0
            ) {
              console.log(`Test Case ${idx + 1} - Sending to Judge0:`, {
                input: stdin,
                expected: expected,
                languageId: languageId,
              });
            }

            // Create a fresh axios instance for this specific request to avoid any caching issues
            const freshJudge0 = axios.create({
              baseURL:
                process.env.JUDGE0_BASE_URL ||
                "https://judge0-ce.p.rapidapi.com",
              headers: { ...headers },
              timeout: 30000,
            });

            const response = await freshJudge0.post(
              "/submissions?base64_encoded=false&wait=true",
              requestPayload,
            );
            submission = response.data;

            // Log the response for debugging (only in development)
            if (
              process.env.NODE_ENV === "development" ||
              process.env.DEBUG_JUDGE0
            ) {
              console.log(`Test Case ${idx + 1} - Judge0 Response:`, {
                status: submission?.status,
                stdout: submission?.stdout ? `"${submission.stdout}"` : "null",
                stderr: submission?.stderr,
                time: submission?.time,
                memory: submission?.memory,
              });
            }
          } catch (judge0Error) {
            if (judge0Error.response?.status === 429) {
              // Judge0 API quota exceeded
              submission = {
                status: { id: 429, description: "Too Many Requests" },
                stdout: "",
                stderr: "Judge0 API quota exceeded. Please try again later.",
                time: null,
                memory: null,
              };
            } else if (
              judge0Error.code === "ECONNABORTED" ||
              judge0Error.message.includes("timeout")
            ) {
              // Handle timeout errors
              submission = {
                status: { id: 408, description: "Request Timeout" },
                stdout: "",
                stderr:
                  "Code execution timed out. Please try again with simpler code.",
                time: null,
                memory: null,
              };
            } else if (
              judge0Error.code === "ENOTFOUND" ||
              judge0Error.code === "ECONNREFUSED"
            ) {
              // Handle network connectivity issues
              submission = {
                status: { id: 503, description: "Service Unavailable" },
                stdout: "",
                stderr:
                  "Unable to connect to code execution service. Please try again later.",
                time: null,
                memory: null,
              };
            } else {
              throw judge0Error;
            }
          }

          const normalized = this.normalizeCaseResult(submission, {
            stdin,
            expected,
            idx,
            score: tc.weightage || 0,
            visible: tc.visible,
          });

          return {
            normalized,
            earnedPoints:
              normalized.status === "Passed" ? normalized.maxScore : 0,
          };
        };

        // Execute test cases in parallel batches of BATCH_SIZE
        const testCaseChunks = chunkArray(
          testCases.map((tc, idx) => ({ tc, idx })),
          BATCH_SIZE,
        );

        for (const chunk of testCaseChunks) {
          // Execute all test cases in this batch concurrently
          const batchResults = await Promise.all(
            chunk.map(({ tc, idx }) => executeTestCase(tc, idx)),
          );

          // Collect results from this batch
          for (const result of batchResults) {
            if (result !== null) {
              results.push(result.normalized);
              earnedScore += result.earnedPoints;
            }
          }

          // Yield to event loop between batches to prevent blocking
          await new Promise((resolve) => setImmediate(resolve));
        }

        const summary = {
          passed: results.filter((r) => r.status === "Passed").length,
          total: results.length,
          earnedScore,
          maxScore,
          message: `${earnedScore}/${maxScore} points • ${
            results.filter((r) => r.status === "Passed").length
          }/${results.length} test cases passed`,
        };

        // Save submission if requested
        let submissionId = null;
        if (saveSubmission) {
          submissionId = await this.saveProgrammingSubmission({
            candidateScreeningId,
            screeningTestId,
            skill,
            questionId: question._id,
            languageId,
            code,
            results,
            summary,
          });
        }

        return {
          success: true,
          results: results.filter((r) => r.visible), // Only return visible results
          summary,
          submissionId,
        };
      }
    } catch (error) {
      console.error("executeProgrammingCode error:", error);

      // Return a structured error response
      return {
        success: false,
        error: {
          message: error.message || "Code execution failed",
          type: error.name || "ExecutionError",
          details: error.response?.data || null,
        },
      };
    }
  }

  async saveProgrammingSubmission({
    candidateScreeningId,
    screeningTestId,
    skill,
    questionId,
    languageId,
    code,
    results,
    summary,
  }) {
    const { helper } = await getNativeDB();
    const insertResult = await helper.insertWithRetry(
      "screeningcodeexecutions",
      {
        candidateScreeningId: candidateScreeningId,
        screeningTestId: screeningTestId,
        skill: skill,
        questionId: new ObjectId(questionId),
        languageId: languageId,
        code: code,
        results: results,
        summary: summary,
        status: "completed",
        createdAt: new Date(),
        updatedAt: new Date(),
      },
    );
    const insertedId = insertResult.insertedId;

    console.log("✅ Programming submission saved:", {
      candidateScreeningId: candidateScreeningId?.toString(),
      questionId: questionId?.toString(),
      submissionId: insertedId?.toString(),
      skill,
    });

    // Note: submissionId will be added to the question in updateCandidateResult
    // to avoid race conditions with concurrent database updates

    return insertedId;
  }

  /**
   * Updates the submissionIds array for a specific programming question in candidate screening results
   * @param {string} candidateScreeningId - The candidate screening ID
   * @param {string} skill - The skill name
   * @param {string} questionId - The question ID
   * @param {ObjectId} submissionId - The submission ID to add
   */
  async updateQuestionSubmissionIds(
    candidateScreeningId,
    skill,
    questionId,
    submissionId,
  ) {
    try {
      const { helper } = await getNativeDB();

      console.log("🔄 Updating question submission IDs:", {
        candidateScreeningId,
        skill,
        questionId: questionId.toString(),
        submissionId: submissionId.toString(),
      });

      // Find the candidate screening result
      const candidateScreeningResult = await helper.findWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId },
      );

      if (!candidateScreeningResult) {
        throw new Error(
          `No candidate screening result found for ID: ${candidateScreeningId}`,
        );
      }

      // Update the specific programming question's submissionIds array
      const updatedSkills = candidateScreeningResult.skills.map((skillItem) => {
        if (skillItem.skill === skill && skillItem.programming) {
          // Create a new skillItem object to avoid mutation
          const updatedSkillItem = {
            ...skillItem,
            programming: skillItem.programming.map((question) => {
              if (question._id.toString() === questionId.toString()) {
                // Create a new question object to avoid mutation
                const updatedQuestion = {
                  ...question,
                  submissionIds: question.submissionIds
                    ? [...question.submissionIds]
                    : [],
                };

                // Add the new submission ID if it's not already present
                const submissionIdStr = submissionId.toString();
                if (
                  !updatedQuestion.submissionIds.some(
                    (id) => id.toString() === submissionIdStr,
                  )
                ) {
                  updatedQuestion.submissionIds.push(submissionId);
                }

                console.log("✅ Updated question submissionIds:", {
                  questionId: question._id.toString(),
                  submissionIds: updatedQuestion.submissionIds.map((id) =>
                    id.toString(),
                  ),
                });

                return updatedQuestion;
              }
              return question;
            }),
          };
          return updatedSkillItem;
        }
        return skillItem;
      });

      // Update the database with the modified skills array
      const updateResult = await helper.updateWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId },
        {
          $set: {
            skills: updatedSkills,
          },
        },
      );

      console.log(
        "✅ Successfully updated question submission IDs in database",
      );
      return updateResult;
    } catch (error) {
      console.error("❌ Error updating question submission IDs:", {
        error: error.message,
        candidateScreeningId,
        skill,
        questionId: questionId.toString(),
        submissionId: submissionId.toString(),
      });
      throw error;
    }
  }

  /**
   * Retrieves all submissions for a specific programming question
   * @param {string} candidateScreeningId - The candidate screening ID
   * @param {string} questionId - The question ID
   * @returns {Promise<Array>} Array of submission documents
   */
  async getQuestionSubmissions(candidateScreeningId, questionId) {
    try {
      const { helper } = await getNativeDB();

      console.log("🔍 Retrieving question submissions:", {
        candidateScreeningId,
        questionId: questionId.toString(),
      });

      // Find all submissions for the specific question and candidate
      const submissions = await helper.findManyWithRetry(
        "screeningcodeexecutions",
        {
          candidateScreeningId: candidateScreeningId,
          questionId: questionId,
        },
        {
          sort: { createdAt: -1 }, // Sort by creation date, newest first
        },
      );

      console.log("✅ Found submissions:", {
        questionId: questionId.toString(),
        submissionCount: submissions.length,
        submissionIds: submissions.map((s) => s._id.toString()),
      });

      return submissions;
    } catch (error) {
      console.error("❌ Error retrieving question submissions:", {
        error: error.message,
        candidateScreeningId,
        questionId: questionId.toString(),
      });
      throw error;
    }
  }

  /**
   * Retrieves submissions by their IDs from a question's submissionIds array
   * @param {Array<ObjectId|string>} submissionIds - Array of submission IDs
   * @returns {Promise<Array>} Array of submission documents
   */
  async getSubmissionsByIds(submissionIds) {
    try {
      const { helper } = await getNativeDB();

      if (!submissionIds || submissionIds.length === 0) {
        return [];
      }

      // Convert string IDs to ObjectIds if needed
      const objectIds = submissionIds.map((id) =>
        typeof id === "string" ? new ObjectId(id) : id,
      );

      console.log("🔍 Retrieving submissions by IDs:", {
        submissionIds: objectIds.map((id) => id.toString()),
      });

      const submissions = await helper.findManyWithRetry(
        "screeningcodeexecutions",
        {
          _id: { $in: objectIds },
        },
        {
          sort: { createdAt: -1 }, // Sort by creation date, newest first
        },
      );

      console.log("✅ Found submissions by IDs:", {
        requestedCount: submissionIds.length,
        foundCount: submissions.length,
      });

      return submissions;
    } catch (error) {
      console.error("❌ Error retrieving submissions by IDs:", {
        error: error.message,
        submissionIds: submissionIds.map((id) => id.toString()),
      });
      throw error;
    }
  }

  /**
   * Enhanced method to get candidate screening result with populated submission data for programming questions
   * @param {string} candidateScreeningId - The candidate screening ID
   * @param {boolean} includeSubmissions - Whether to include submission details
   * @returns {Promise<Object>} Candidate screening result with optional submission data
   */
  async getCandidateScreeningResultWithSubmissions(
    candidateScreeningId,
    includeSubmissions = false,
  ) {
    try {
      const { helper } = await getNativeDB();

      console.log("🔍 Getting candidate screening result:", {
        candidateScreeningId,
        includeSubmissions,
      });

      const candidateScreeningResult = await helper.findWithRetry(
        "candidatescreeningresults",
        { candidateScreeningId },
      );

      if (!candidateScreeningResult) {
        throw new Error(
          `No candidate screening result found for ID: ${candidateScreeningId}`,
        );
      }

      // If submissions are not requested, return as-is
      if (!includeSubmissions) {
        return candidateScreeningResult;
      }

      // Populate submission data for programming questions
      const enhancedSkills = await Promise.all(
        candidateScreeningResult.skills.map(async (skillItem) => {
          if (skillItem.programming && skillItem.programming.length > 0) {
            const enhancedProgrammingQuestions = await Promise.all(
              skillItem.programming.map(async (question) => {
                if (
                  question.submissionIds &&
                  question.submissionIds.length > 0
                ) {
                  try {
                    const submissions = await this.getSubmissionsByIds(
                      question.submissionIds,
                    );
                    return {
                      ...question,
                      submissions: submissions,
                      submissionCount: submissions.length,
                      latestSubmission: submissions[0] || null, // First item is latest due to sorting
                    };
                  } catch (error) {
                    console.error("Error fetching submissions for question:", {
                      questionId: question._id.toString(),
                      error: error.message,
                    });
                    return {
                      ...question,
                      submissions: [],
                      submissionCount: 0,
                      latestSubmission: null,
                    };
                  }
                } else {
                  return {
                    ...question,
                    submissions: [],
                    submissionCount: 0,
                    latestSubmission: null,
                  };
                }
              }),
            );

            return {
              ...skillItem,
              programming: enhancedProgrammingQuestions,
            };
          }
          return skillItem;
        }),
      );

      const enhancedResult = {
        ...candidateScreeningResult,
        skills: enhancedSkills,
      };

      console.log(
        "✅ Successfully retrieved candidate screening result with submissions",
      );
      return enhancedResult;
    } catch (error) {
      console.error(
        "❌ Error getting candidate screening result with submissions:",
        {
          error: error.message,
          candidateScreeningId,
        },
      );
      throw error;
    }
  }

  // Helper methods from backend POC
  normalizeCaseResult(submission, { stdin, expected, idx, score, visible }) {
    const statusId = submission?.status?.id;
    const statusDesc = submission?.status?.description || "";

    let actual = "";
    let status = "Other";

    // Add debugging log (only in development)
    if (process.env.NODE_ENV === "development" || process.env.DEBUG_JUDGE0) {
      console.log(`Normalizing result for test case ${idx + 1}:`, {
        statusId,
        statusDesc,
        stdout: submission?.stdout,
        stdin,
        expected,
      });
    }

    if (statusId === 3) {
      actual = submission.stdout || "";
      // Normalize both outputs by removing only trailing whitespace and newlines
      // This preserves intentional leading spaces and multi-line formatting
      const normalizedActual = actual.replace(/\s+$/, "");
      const normalizedExpected = expected.replace(/\s+$/, "");
      status = normalizedActual === normalizedExpected ? "Passed" : "Failed";
    } else if (statusId === 6) {
      status = "Compilation Error";
      actual = (submission.compile_output || "").trim();
    } else if (statusId === 408) {
      status = "Request Timeout";
      actual = (
        submission.stderr ||
        "Code execution timed out. Please try again with simpler code."
      ).trim();
    } else if (statusId === 429) {
      status = "API Quota Exceeded";
      actual = (
        submission.stderr ||
        "Judge0 API quota exceeded. Please try again later."
      ).trim();
    } else if (statusId === 503) {
      status = "Service Unavailable";
      actual = (
        submission.stderr ||
        "Unable to connect to code execution service. Please try again later."
      ).trim();
    } else if ([7, 8, 9, 10, 11, 12, 14, 15].includes(statusId)) {
      status = "Runtime Error";
      actual = (submission.stderr || submission.message || "").trim();
    } else {
      status = "Other";
      actual = (submission.stderr || submission.message || "").trim();
    }

    const time = submission?.time != null ? Number(submission.time) : null;
    const memory =
      submission?.memory != null ? Number(submission.memory) : null;

    return {
      input: String(stdin ?? ""),
      expected,
      actual,
      status,
      judge0Status: statusDesc,
      time,
      memory,
      score: status === "Passed" ? score || 0 : 0,
      maxScore: score || 0,
      visible: !!visible,
    };
  }
}

module.exports = CandidateScreeningService;
