const { ObjectId } = require("mongodb");
const logger = require("../../../utils/logger");

/**
 * Programming Cheating Detection Service
 * Handles cheating detection specifically for programming questions
 * Uses same flag system as other question types for consistency
 */
class ProgrammingCheatingDetectionService {
  constructor() {
    this.flagWeights = {
      COPY_PASTE: 0.35,
      CODE_COPYING: 0.25,
      QUESTION_COPYING: 0.2,
      UNNATURAL_PATTERNS: 0.15,
      FOCUS_LOSS: 0.05,
      TAB_SWITCHING: 0.05,
      FULL_SCREEN_EXIT: 0.05,
      RESEARCH_BEHAVIOR: 0.05,
      EXTERNAL_ASSISTANCE: 0.05,
      COMPLEXITY_MISMATCH: 0.05,
      RAPID_GENERATION: 0.05,
    };

    this.thresholds = {
      COPY_PASTE_PERCENTAGE: 15, // Higher than subjective (10%)
      COMPLEXITY_MISMATCH_SCORE: 0.7,
      TYPING_SPEED_THRESHOLD: 50, // chars per second
      PASTE_EVENT_THRESHOLD: 3,
      FOCUS_LOSS_THRESHOLD: 3,
      TAB_SWITCH_THRESHOLD: 1,
      FULL_SCREEN_EXIT_THRESHOLD: 1,
    };
  }

  /**
   * Main method to detect programming cheating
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
      logger.info("Programming Cheating Detection: Starting analysis", {
        hasTypingAnalysis,
        fullScreenExitCount,
        tabSwitchCount,
        timeSpent,
        codeLength: candidateAnswer?.length || 0,
        questionId: question?._id?.toString(),
      });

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
          (flag) => flag.flag === flagName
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

      // Programming-specific flag detection
      const flagsToCheck = [
        "CopyPasteBehavior",
        "CodeCopying",
        "QuestionCopying",
        "UnnaturalCodingPatterns",
        "FocusLoss",
        "TabSwitching",
        "FullScreenExit",
        "ResearchBehavior",
        "ExternalAssistance",
        "CodeComplexityMismatch",
        "RapidCodeGeneration",
      ];

      // Process each flag
      flagsToCheck.forEach((flagKey) => {
        const isDetected = this.checkProgrammingFlagDetection(flagKey, {
          typingAnalysis,
          hasTypingAnalysis,
          fullScreenExitCount,
          tabSwitchCount,
          timeSpent,
          candidateAnswer,
          question,
          programmingLanguageId,
        });

        const flagMapping = this.getProgrammingFlagMapping();
        const flagConfig = flagMapping[flagKey];

        if (flagConfig) {
          updateOrAddFlag(
            flagKey,
            isDetected,
            isDetected ? flagConfig.detected : flagConfig.notDetected
          );
        }
      });

      // Calculate updated counts
      const totalChecks = flagResults.length;
      const flaggedChecks = flagResults.filter((flag) => flag.detected).length;
      const clearChecks = totalChecks - flaggedChecks;

      const cheatingAnalysis = {
        flagResults,
        totalChecks,
        flaggedChecks,
        clearChecks,
        flagSystemVersion: "PROGRAMMING_V1.0",
        processingTimestamp: new Date().toISOString(),
      };

      logger.info("Programming Cheating Detection: Analysis completed", {
        totalChecks,
        flaggedChecks,
        clearChecks,
        detectedFlags: flagResults.filter((f) => f.detected).map((f) => f.flag),
      });

      return cheatingAnalysis;
    } catch (error) {
      logger.error("Programming Cheating Detection: Error in analysis", {
        error: error.message,
        stack: error.stack,
      });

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

  /**
   * Check specific programming flag detection
   * @param {string} flagKey - Flag to check
   * @param {Object} context - Detection context
   * @returns {boolean} Whether flag is detected
   */
  checkProgrammingFlagDetection(flagKey, context) {
    const {
      typingAnalysis,
      hasTypingAnalysis,
      fullScreenExitCount,
      tabSwitchCount,
      timeSpent,
      candidateAnswer,
      question,
      programmingLanguageId,
    } = context;

    switch (flagKey) {
      case "CopyPasteBehavior":
        return this.detectCopyPasteBehavior(typingAnalysis, context);

      case "CodeCopying":
        return this.detectCodeCopying(candidateAnswer, context);

      case "QuestionCopying":
        return this.detectQuestionCopying(typingAnalysis, context);

      case "UnnaturalCodingPatterns":
        return this.detectUnnaturalCodingPatterns(
          candidateAnswer,
          typingAnalysis,
          context
        );

      case "FocusLoss":
        return this.detectFocusLoss(typingAnalysis, context);

      case "TabSwitching":
        return this.detectTabSwitching(tabSwitchCount, context);

      case "FullScreenExit":
        return this.detectFullScreenExit(fullScreenExitCount, context);

      case "ResearchBehavior":
        return this.detectResearchBehavior(typingAnalysis, context);

      case "ExternalAssistance":
        return this.detectExternalAssistance(typingAnalysis, context);

      case "CodeComplexityMismatch":
        return this.detectCodeComplexityMismatch(
          candidateAnswer,
          typingAnalysis,
          context
        );

      case "RapidCodeGeneration":
        return this.detectRapidCodeGeneration(
          candidateAnswer,
          typingAnalysis,
          context
        );

      default:
        return false;
    }
  }

  /**
   * Detect copy-paste behavior
   */
  detectCopyPasteBehavior(typingAnalysis, context) {
    if (!typingAnalysis?.pasteAnalysis) return false;

    const pastePercentage = typingAnalysis.pasteAnalysis.pastePercentage || 0;
    const pasteEventCount = typingAnalysis.pasteEventCount || 0;

    // Programming-specific thresholds (higher than subjective)
    return (
      pastePercentage > this.thresholds.COPY_PASTE_PERCENTAGE ||
      pasteEventCount > this.thresholds.PASTE_EVENT_THRESHOLD
    );
  }

  /**
   * Detect code copying from external sources
   */
  detectCodeCopying(candidateAnswer, context) {
    if (!candidateAnswer) return false;

    // Check for common code patterns that suggest copying
    const suspiciousPatterns = [
      /\/\/ TODO: Add your code here/i,
      /\/\/ Your code here/i,
      /\/\/ Implement this function/i,
      /console\.log\("Hello World"\)/i,
      /\/\/ Copy-paste indicators/i,
      /\/\/ Generated by IDE/i,
      /\/\/ Auto-generated/i,
      /\/\/ Template code/i,
    ];

    return suspiciousPatterns.some((pattern) => pattern.test(candidateAnswer));
  }

  /**
   * Detect question copying
   */
  detectQuestionCopying(typingAnalysis, context) {
    if (!typingAnalysis?.globalEventAnalysis) return false;

    return (
      typingAnalysis.globalEventAnalysis.hasQuestionCopying ||
      typingAnalysis.globalEventAnalysis.questionCopyCount > 0
    );
  }

  /**
   * Extract candidate-written code by removing starter/boilerplate code
   */
  extractCandidateCode(submittedCode, starterCode, languageId) {
    if (!starterCode || !submittedCode) {
      return submittedCode; // Return as-is if no starter code
    }

    // Normalize whitespace for comparison
    const normalize = (str) => str.replace(/\s+/g, " ").trim();
    const normalizedStarter = normalize(starterCode);
    const normalizedSubmitted = normalize(submittedCode);

    // If codes are identical, return empty (candidate wrote nothing)
    if (normalizedStarter === normalizedSubmitted) {
      return "";
    }

    // Language-specific extraction strategies
    const javaLanguageIds = [62, 91]; // Java OpenJDK 13.0.1, Java JDK 17.0.6

    if (javaLanguageIds.includes(languageId)) {
      // For Java: Extract function body content
      // Pattern to match: public static ReturnType functionName(params) { ... }
      // Find the function signature (excluding main method)
      const functionSignatureRegex =
        /public\s+static\s+(\w+)\s+(\w+)\s*\([^)]*\)\s*\{/;
      const signatureMatch = submittedCode.match(functionSignatureRegex);

      if (signatureMatch && signatureMatch[2] !== "main") {
        const functionStart = signatureMatch.index + signatureMatch[0].length;
        let braceCount = 1;
        let i = functionStart;

        // Find the matching closing brace
        while (i < submittedCode.length && braceCount > 0) {
          const char = submittedCode[i];
          if (char === "{") braceCount++;
          else if (char === "}") braceCount--;
          i++;
        }

        if (braceCount === 0) {
          // Extract function body (excluding the closing brace)
          let functionBody = submittedCode
            .substring(functionStart, i - 1)
            .trim();

          // Remove common boilerplate patterns
          const boilerplatePatterns = [
            /\/\/\s*Write\s+your\s+code\s+here\s*/gi,
            /return\s+(""|null|0|\[\]|new\s+\w+\(\))\s*;/g,
          ];

          boilerplatePatterns.forEach((pattern) => {
            functionBody = functionBody.replace(pattern, "");
          });

          const cleanedBody = functionBody.trim();

          // If there's meaningful code left, return it
          if (cleanedBody.length > 0 && cleanedBody !== "return") {
            return cleanedBody;
          }
        }
      }

      // Fallback: Try to find differences between submitted and starter code
      // Remove starter code sections that match exactly
      let candidateCode = submittedCode;

      // Check if starter code is at the beginning
      if (submittedCode.trim().startsWith(starterCode.trim())) {
        candidateCode = submittedCode
          .substring(starterCode.trim().length)
          .trim();
      }

      // Check if starter code is at the end
      if (submittedCode.trim().endsWith(starterCode.trim())) {
        candidateCode = submittedCode
          .substring(0, submittedCode.length - starterCode.trim().length)
          .trim();
      }

      return candidateCode.trim() || submittedCode;
    }

    // For other languages: Try simple substring removal
    let candidateCode = submittedCode;

    // Remove starter code from beginning if it matches
    if (submittedCode.trim().startsWith(starterCode.trim())) {
      candidateCode = submittedCode.substring(starterCode.trim().length).trim();
    }

    // Remove starter code from end if it matches
    if (submittedCode.trim().endsWith(starterCode.trim())) {
      candidateCode = submittedCode
        .substring(0, submittedCode.length - starterCode.trim().length)
        .trim();
    }

    // Remove common boilerplate comments
    candidateCode = candidateCode.replace(
      /\/\/\s*Write\s+your\s+code\s+here\s*/gi,
      ""
    );
    candidateCode = candidateCode.replace(
      /#\s*Write\s+your\s+code\s+here\s*/gi,
      ""
    );
    candidateCode = candidateCode.replace(/pass\s*/g, "");

    return candidateCode.trim() || submittedCode; // Fallback to original if extraction fails
  }

  /**
   * Detect unnatural coding patterns
   * Only flags when copy-paste events are detected and keystrokes don't match candidate-written code
   */
  detectUnnaturalCodingPatterns(candidateAnswer, typingAnalysis, context) {
    if (!candidateAnswer || !typingAnalysis) return false;

    // First check: Only flag if copy-paste events are detected
    const pasteEventCount = typingAnalysis.pasteEventCount || 0;
    const pastePercentage = typingAnalysis.pasteAnalysis?.pastePercentage || 0;
    const hasCopyPaste = 
      pasteEventCount > this.thresholds.PASTE_EVENT_THRESHOLD ||
      pastePercentage > this.thresholds.COPY_PASTE_PERCENTAGE;

    // If no copy-paste detected, don't flag as unnatural patterns
    if (!hasCopyPaste) {
      return false;
    }

    // Calculate candidate-written characters by subtracting starter code length
    let candidateWrittenChars = candidateAnswer.length;
    let starterCodeLength = 0;

    if (context.question && context.programmingLanguageId) {
      const languageConfig = context.question.supportedLanguages?.find(
        (lang) => lang.languageId === context.programmingLanguageId
      );
      const starterCode = languageConfig?.starterCode || "";

      if (starterCode) {
        starterCodeLength = starterCode.length;
        // Subtract starter code length from total to get only candidate-written chars
        candidateWrittenChars = Math.max(0, candidateAnswer.length - starterCodeLength);
      }
    }

    // If no meaningful candidate code was written (only starter code or minimal changes),
    // don't flag as unnatural patterns
    const meaningfulCodeThreshold = 10; // Minimum characters to consider as meaningful code
    if (candidateWrittenChars < meaningfulCodeThreshold) {
      return false;
    }

    const typingTime = typingAnalysis.totalDuration || 0;
    const keystrokeCount = typingAnalysis.keystrokeCount || 0;

    // Compare keystrokes with only candidate-written chars (excluding starter code)
    // If keystroke count is much less than candidate-written chars, it suggests copy-paste
    // Account for some typing overhead (backspace, formatting, etc.) - use 0.4 instead of 0.3
    if (keystrokeCount > 0 && keystrokeCount < candidateWrittenChars * 0.4) {
      return true;
    }

    // Additional check: If code is very long but typing time is very short
    if (candidateWrittenChars > 500 && typingTime < 30000) {
      // 30 seconds
      return true;
    }

    return false;
  }

  /**
   * Detect focus loss
   */
  detectFocusLoss(typingAnalysis, context) {
    if (!typingAnalysis?.focusAnalysis) return false;

    return (
      typingAnalysis.focusAnalysis.focusLossCount >
      this.thresholds.FOCUS_LOSS_THRESHOLD
    );
  }

  /**
   * Detect tab switching
   */
  detectTabSwitching(tabSwitchCount, context) {
    return tabSwitchCount > this.thresholds.TAB_SWITCH_THRESHOLD;
  }

  /**
   * Detect full screen exit
   */
  detectFullScreenExit(fullScreenExitCount, context) {
    return fullScreenExitCount > this.thresholds.FULL_SCREEN_EXIT_THRESHOLD;
  }

  /**
   * Detect research behavior
   */
  detectResearchBehavior(typingAnalysis, context) {
    if (!typingAnalysis?.pauseAnalysis) return false;

    return (
      typingAnalysis.pauseAnalysis.score > 0.6 ||
      typingAnalysis.pauseAnalysis.excessivePauseCount > 0
    );
  }

  /**
   * Detect external assistance
   */
  detectExternalAssistance(typingAnalysis, context) {
    if (!typingAnalysis) return false;

    // Check for patterns that suggest external help
    const hasExternalPatterns =
      typingAnalysis.globalEventAnalysis?.hasQuestionCopying ||
      typingAnalysis.copyPasteCorrelations?.riskLevel === "high";

    return hasExternalPatterns;
  }

  /**
   * Detect code complexity mismatch
   */
  detectCodeComplexityMismatch(candidateAnswer, typingAnalysis, context) {
    if (!candidateAnswer || !typingAnalysis) return false;

    const codeComplexity = this.calculateCodeComplexity(candidateAnswer);
    const typingSpeed = this.calculateTypingSpeed(typingAnalysis);

    // If code is complex but typing speed is very high (suggesting copy-paste)
    return (
      codeComplexity > this.thresholds.COMPLEXITY_MISMATCH_SCORE &&
      typingSpeed > this.thresholds.TYPING_SPEED_THRESHOLD
    );
  }

  /**
   * Detect rapid code generation
   */
  detectRapidCodeGeneration(candidateAnswer, typingAnalysis, context) {
    if (!candidateAnswer || !typingAnalysis) return false;

    const codeLength = candidateAnswer.length;
    const typingTime = typingAnalysis.totalDuration || 0;
    const typingSpeed = this.calculateTypingSpeed(typingAnalysis);

    // Very fast typing with complex code
    return (
      typingSpeed > this.thresholds.TYPING_SPEED_THRESHOLD &&
      codeLength > 200 &&
      typingTime < 120000
    ); // 2 minutes
  }

  /**
   * Calculate code complexity
   */
  calculateCodeComplexity(code) {
    if (!code) return 0;

    // Simple complexity calculation based on nesting and keywords
    const nestingDepth = (code.match(/\{/g) || []).length;
    const keywordCount = (
      code.match(/\b(if|for|while|switch|try|catch|function|class)\b/g) || []
    ).length;
    const lineCount = code.split("\n").length;

    // Normalize complexity score (0-1)
    const complexity =
      (nestingDepth * 0.3 + keywordCount * 0.4 + lineCount * 0.01) / 10;
    return Math.min(1, complexity);
  }

  /**
   * Calculate typing speed
   */
  calculateTypingSpeed(typingAnalysis) {
    if (!typingAnalysis?.totalDuration || !typingAnalysis?.keystrokeCount)
      return 0;

    const durationInSeconds = typingAnalysis.totalDuration / 1000;
    return typingAnalysis.keystrokeCount / durationInSeconds;
  }

  /**
   * Get programming flag mapping
   */
  getProgrammingFlagMapping() {
    return {
      CopyPasteBehavior: {
        detected: "Excessive Copy-Paste Behavior Detected in Programming Code",
        notDetected:
          "Copy-Paste Analysis Completed - No excessive copy-paste detected in programming code",
      },
      CodeCopying: {
        detected: "Code Copying from External Sources Detected",
        notDetected:
          "Code Analysis Completed - No external code copying detected",
      },
      QuestionCopying: {
        detected: "Question Text Copying Detected During Programming",
        notDetected:
          "Question Copying Analysis Completed - No question copying detected",
      },
      UnnaturalCodingPatterns: {
        detected: "Unnatural Coding Patterns Detected",
        notDetected:
          "Coding Pattern Analysis Completed - Natural coding patterns observed",
      },
      FocusLoss: {
        detected: "Focus Loss Detected During Programming",
        notDetected:
          "Focus Analysis Completed - Good attention maintained during coding",
      },
      TabSwitching: {
        detected: "Suspicious Tab Switching During Programming",
        notDetected:
          "Tab Switching Analysis Completed - No suspicious tab activity detected",
      },
      FullScreenExit: {
        detected: "Full Screen Exit Detected During Programming",
        notDetected:
          "Full Screen Analysis Completed - No full screen exits detected",
      },
      ResearchBehavior: {
        detected: "Research Behavior Detected During Programming",
        notDetected:
          "Research Analysis Completed - No research behavior detected",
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
  }
}

module.exports = ProgrammingCheatingDetectionService;
