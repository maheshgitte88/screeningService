// Comprehensive error handling system

const { error: logError, warn: logWarn, info: logInfo } = require("./logger");
const multer = require("multer");

class ErrorHandler {
  constructor() {
    this.errorStats = {
      unhandledRejections: 0,
      uncaughtExceptions: 0,
      headerErrors: 0,
      uploadErrors: 0,
      timeoutErrors: 0,
      startTime: Date.now(),
    };

    this.setupUnhandledRejectionHandler();
    this.setupUncaughtExceptionHandler();
    this.setupProcessHandlers();
  }

  setupUnhandledRejectionHandler() {
    process.on("unhandledRejection", (reason, promise) => {
      this.errorStats.unhandledRejections++;

      // Check if it's a headers sent error
      if (reason && reason.code === "ERR_HTTP_HEADERS_SENT") {
        this.errorStats.headerErrors++;
        logWarn("🚨 Unhandled ERR_HTTP_HEADERS_SENT rejection:", {
          error: reason.message,
          stack: reason.stack,
          timestamp: new Date().toISOString(),
          count: this.errorStats.headerErrors,
        });

        // Don't crash the process for headers already sent errors
        return;
      }

      logError("🛑 Unhandled Rejection at:", {
        promise,
        reason: reason?.message || reason,
        stack: reason?.stack,
        timestamp: new Date().toISOString(),
        count: this.errorStats.unhandledRejections,
      });

      // In production, try to continue running for most errors
      if (process.env.NODE_ENV === "production") {
        if (this.shouldRestartProcess(reason)) {
          this.gracefulShutdown("UNHANDLED_REJECTION");
        }
      } else {
        // In development, exit for debugging
        this.gracefulShutdown("UNHANDLED_REJECTION");
      }
    });
  }

  setupUncaughtExceptionHandler() {
    process.on("uncaughtException", (error) => {
      this.errorStats.uncaughtExceptions++;

      logError("💥 Uncaught Exception:", {
        error: error.message,
        stack: error.stack,
        timestamp: new Date().toISOString(),
        count: this.errorStats.uncaughtExceptions,
      });

      // Always restart on uncaught exceptions
      this.gracefulShutdown("UNCAUGHT_EXCEPTION");
    });
  }

  setupProcessHandlers() {
    // Handle SIGTERM (graceful shutdown)
    process.on("SIGTERM", () => {
      logInfo("📡 SIGTERM received. Starting graceful shutdown...");
      this.gracefulShutdown("SIGTERM");
    });

    // Handle SIGINT (Ctrl+C)
    process.on("SIGINT", () => {
      logInfo("🛑 SIGINT received. Starting graceful shutdown...");
      this.gracefulShutdown("SIGINT");
    });

    // Handle worker disconnect in cluster mode
    process.on("disconnect", () => {
      logInfo("🔌 Worker disconnected from master. Shutting down...");
      this.gracefulShutdown("DISCONNECT");
    });

    // Handle memory warnings
    process.on("warning", (warning) => {
      if (warning.name === "MaxListenersExceededWarning") {
        logWarn("⚠️ MaxListenersExceededWarning:", {
          warning: warning.message,
          stack: warning.stack,
          timestamp: new Date().toISOString(),
        });
      }
    });
  }

  shouldRestartProcess(error) {
    // Critical errors that require restart
    const criticalErrors = [
      "EMFILE",
      "ENFILE",
      "ENOMEM",
      "ENOSPC",
      "MongoDB topology was destroyed",
    ];

    const errorMessage = error?.message || error?.toString() || "";
    return criticalErrors.some((criticalError) =>
      errorMessage.includes(criticalError)
    );
  }

  gracefulShutdown(signal) {
    logInfo(`🔄 Starting graceful shutdown due to: ${signal}`);

    const shutdownTimeout =
      parseInt(process.env.GRACEFUL_SHUTDOWN_TIMEOUT) || 10000;

    // Set a timeout to force exit if graceful shutdown takes too long
    const forceExitTimeout = setTimeout(() => {
      logError("⏰ Graceful shutdown timeout exceeded. Force exiting...");
      process.exit(1);
    }, shutdownTimeout);

    // Try to close server gracefully
    if (global.server) {
      global.server.close((err) => {
        if (err) {
          logError("❌ Error during server shutdown:", err);
        } else {
          logInfo("✅ Server closed successfully");
        }

        clearTimeout(forceExitTimeout);
        process.exit(signal === "SIGTERM" || signal === "SIGINT" ? 0 : 1);
      });
    } else {
      clearTimeout(forceExitTimeout);
      process.exit(signal === "SIGTERM" || signal === "SIGINT" ? 0 : 1);
    }
  }

  // Handle specific upload errors
  handleUploadError(error, req, res, uploadId) {
    this.errorStats.uploadErrors++;

    logError("📁 Upload error handled:", {
      error: error.message,
      uploadId,
      path: req?.path,
      method: req?.method,
      filename: req?.file?.originalname,
      timestamp: new Date().toISOString(),
      count: this.errorStats.uploadErrors,
    });

    // Don't send response if already sent
    if (res && !res.headersSent && !res.isResponseSent?.()) {
      return res.status(500).json({
        error: "Upload processing failed",
        code: "UPLOAD_ERROR",
        uploadId,
        details:
          process.env.NODE_ENV === "development"
            ? error.message
            : "Internal server error",
        timestamp: new Date().toISOString(),
      });
    }
  }

  // Handle timeout errors
  handleTimeoutError(error, req, res) {
    this.errorStats.timeoutErrors++;

    logError("⏰ Timeout error handled:", {
      error: error.message,
      path: req?.path,
      method: req?.method,
      timestamp: new Date().toISOString(),
      count: this.errorStats.timeoutErrors,
    });

    if (res && !res.headersSent && !res.isResponseSent?.()) {
      return res.status(408).json({
        error: "Request timeout",
        code: "TIMEOUT_ERROR",
        details: "The request took too long to process",
        timestamp: new Date().toISOString(),
      });
    }
  }

  // Get error statistics
  getErrorStats() {
    const uptime = Date.now() - this.errorStats.startTime;

    return {
      ...this.errorStats,
      uptime,
      uptimeHours: (uptime / (1000 * 60 * 60)).toFixed(2),
      memoryUsage: process.memoryUsage(),
      timestamp: new Date().toISOString(),
    };
  }

  // Create middleware for express error handling
  getExpressErrorHandler() {
    return (error, req, res, next) => {
      // If response already sent, just log and continue
      if (res.headersSent || res.isResponseSent?.()) {
        logError("🚨 Error after response sent:", {
          error: error.message,
          path: req.path,
          method: req.method,
          timestamp: new Date().toISOString(),
        });
        return next(error);
      }

      // Handle specific error types
      if (error.code === "TIMEOUT" || error.code === "ETIMEDOUT") {
        return this.handleTimeoutError(error, req, res);
      }

      // Handle multer errors specifically
      if (error instanceof multer.MulterError) {
        if (error.code === "LIMIT_FILE_SIZE") {
          return res.status(400).json({
            error: "File too large",
            message: `File size exceeds the limit`,
            code: "LIMIT_FILE_SIZE",
            timestamp: new Date().toISOString(),
          });
        }
        if (error.code === "LIMIT_FILE_COUNT") {
          return res.status(400).json({
            error: "Too many files",
            message: "Only one file upload allowed at a time",
            code: "LIMIT_FILE_COUNT",
            timestamp: new Date().toISOString(),
          });
        }
        if (error.code === "LIMIT_UNEXPECTED_FILE") {
          return res.status(400).json({
            error: "Unexpected file field",
            message: "File field name is incorrect",
            code: "LIMIT_UNEXPECTED_FILE",
            timestamp: new Date().toISOString(),
          });
        }
        // Generic multer error
        return res.status(400).json({
          error: "File upload error",
          message: error.message,
          code: error.code,
          timestamp: new Date().toISOString(),
        });
      }

      if (
        error.message?.includes("upload") ||
        error.message?.includes("file")
      ) {
        return this.handleUploadError(error, req, res, req.uploadId);
      }

      // Default error handling
      logError("🔥 Express error handler:", {
        error: error.message,
        stack: error.stack,
        path: req.path,
        method: req.method,
        timestamp: new Date().toISOString(),
      });

      res.status(error.status || 500).json({
        error:
          process.env.NODE_ENV === "production"
            ? "Internal server error"
            : error.message,
        code: error.code || "INTERNAL_ERROR",
        timestamp: new Date().toISOString(),
      });
    };
  }
}

// Create singleton instance
const errorHandler = new ErrorHandler();

module.exports = {
  errorHandler,
  handleUploadError: errorHandler.handleUploadError.bind(errorHandler),
  handleTimeoutError: errorHandler.handleTimeoutError.bind(errorHandler),
  getErrorStats: errorHandler.getErrorStats.bind(errorHandler),
  getExpressErrorHandler:
    errorHandler.getExpressErrorHandler.bind(errorHandler),
};
