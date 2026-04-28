const fs = require("fs");
const path = require("path");

/**
 * Professional Logger Utility
 * Replaces console.log with proper log levels and environment controls
 */
class Logger {
  constructor() {
    // Log levels (lower number = higher priority)
    this.levels = {
      ERROR: 0,
      WARN: 1,
      INFO: 2,
      DEBUG: 3,
      TRACE: 4,
    };

    // Current log level from environment (default: INFO for production, DEBUG for development)
    this.currentLevel = this.getLevelFromEnv();

    // Enable/disable console output
    this.enableConsole = process.env.ENABLE_CONSOLE_LOGS !== "false";

    // Enable/disable file logging
    this.enableFileLogging = process.env.ENABLE_FILE_LOGGING === "true";

    // Log file path
    this.logFile = process.env.LOG_FILE_PATH || "./logs/app.log";

    // Ensure log directory exists
    if (this.enableFileLogging) {
      this.ensureLogDirectory();
    }

    // Colors for console output (only in development)
    this.colors = {
      ERROR: "\x1b[31m", // Red
      WARN: "\x1b[33m", // Yellow
      INFO: "\x1b[36m", // Cyan
      DEBUG: "\x1b[35m", // Magenta
      TRACE: "\x1b[37m", // White
      RESET: "\x1b[0m", // Reset
    };
  }

  getLevelFromEnv() {
    const envLevel =
      process.env.LOG_LEVEL ||
      (process.env.NODE_ENV === "production" ? "INFO" : "DEBUG");
    return this.levels[envLevel.toUpperCase()] ?? this.levels.INFO;
  }

  ensureLogDirectory() {
    const logDir = path.dirname(this.logFile);
    if (!fs.existsSync(logDir)) {
      fs.mkdirSync(logDir, { recursive: true });
    }
  }

  shouldLog(level) {
    return this.levels[level] <= this.currentLevel;
  }

  formatMessage(level, message, meta = {}) {
    const timestamp = new Date().toISOString();
    const pid = process.pid;

    // Base log object
    const logObj = {
      timestamp,
      level,
      pid,
      message,
      ...meta,
    };

    return {
      console: this.formatConsoleMessage(level, timestamp, message, meta),
      file: JSON.stringify(logObj),
    };
  }

  formatConsoleMessage(level, timestamp, message, meta) {
    const isDev = process.env.NODE_ENV !== "production";
    const color = isDev ? this.colors[level] : "";
    const reset = isDev ? this.colors.RESET : "";

    let formattedMessage = `${color}[${timestamp}] ${level}: ${message}${reset}`;

    // Add metadata if present
    if (Object.keys(meta).length > 0) {
      formattedMessage += ` ${JSON.stringify(meta)}`;
    }

    return formattedMessage;
  }

  writeToFile(message) {
    if (!this.enableFileLogging) return;

    try {
      fs.appendFileSync(this.logFile, message + "\n");
    } catch (error) {
      // Fallback to console if file logging fails
      console.error("Failed to write to log file:", error.message);
    }
  }

  log(level, message, meta = {}) {
    if (!this.shouldLog(level)) return;

    const formatted = this.formatMessage(level, message, meta);

    // Console output
    if (this.enableConsole) {
      console.log(formatted.console);
    }

    // File output
    if (this.enableFileLogging) {
      this.writeToFile(formatted.file);
    }
  }

  // Public methods for different log levels
  error(message, meta = {}) {
    this.log("ERROR", message, meta);
  }

  warn(message, meta = {}) {
    this.log("WARN", message, meta);
  }

  info(message, meta = {}) {
    this.log("INFO", message, meta);
  }

  debug(message, meta = {}) {
    this.log("DEBUG", message, meta);
  }

  trace(message, meta = {}) {
    this.log("TRACE", message, meta);
  }

  // Convenience methods for common scenarios

  // Database operations
  db(message, meta = {}) {
    this.debug(`[DB] ${message}`, meta);
  }

  // HTTP requests
  http(message, meta = {}) {
    this.debug(`[HTTP] ${message}`, meta);
  }

  // Performance monitoring
  perf(message, meta = {}) {
    this.trace(`[PERF] ${message}`, meta);
  }

  // Memory monitoring
  memory(message, meta = {}) {
    this.trace(`[MEMORY] ${message}`, meta);
  }

  // Job queue operations
  job(message, meta = {}) {
    this.debug(`[JOB] ${message}`, meta);
  }

  // Security events
  security(message, meta = {}) {
    this.warn(`[SECURITY] ${message}`, meta);
  }

  // Business logic
  business(message, meta = {}) {
    this.info(`[BUSINESS] ${message}`, meta);
  }

  // System startup/shutdown
  system(message, meta = {}) {
    this.info(`[SYSTEM] ${message}`, meta);
  }

  // Development only logs (completely suppressed in production)
  dev(message, meta = {}) {
    if (process.env.NODE_ENV !== "production") {
      this.debug(`[DEV] ${message}`, meta);
    }
  }

  // Performance timing utility
  time(label) {
    if (this.shouldLog("DEBUG")) {
      console.time(label);
    }
  }

  timeEnd(label) {
    if (this.shouldLog("DEBUG")) {
      console.timeEnd(label);
    }
  }

  // Structured error logging
  logError(error, context = {}) {
    const errorMeta = {
      name: error.name,
      message: error.message,
      stack: error.stack,
      ...context,
    };
    this.error("Application error occurred", errorMeta);
  }

  // Request logging
  logRequest(req, res, duration) {
    const meta = {
      method: req.method,
      url: req.url,
      status: res.statusCode,
      duration: `${duration}ms`,
      userAgent: req.headers["user-agent"],
      ip: req.ip,
    };

    if (res.statusCode >= 400) {
      this.warn("HTTP request completed with error", meta);
    } else {
      this.http("HTTP request completed", meta);
    }
  }

  // Database query logging
  logQuery(operation, collection, duration, meta = {}) {
    this.db(`${operation} on ${collection}`, {
      duration: `${duration}ms`,
      ...meta,
    });
  }
}

// Create singleton instance
const logger = new Logger();

// Export both the class and instance
module.exports = {
  Logger,
  logger,
  // Convenience exports
  error: logger.error.bind(logger),
  warn: logger.warn.bind(logger),
  info: logger.info.bind(logger),
  debug: logger.debug.bind(logger),
  trace: logger.trace.bind(logger),
  db: logger.db.bind(logger),
  http: logger.http.bind(logger),
  perf: logger.perf.bind(logger),
  memory: logger.memory.bind(logger),
  job: logger.job.bind(logger),
  security: logger.security.bind(logger),
  business: logger.business.bind(logger),
  system: logger.system.bind(logger),
  dev: logger.dev.bind(logger),
  logError: logger.logError.bind(logger),
  logRequest: logger.logRequest.bind(logger),
  logQuery: logger.logQuery.bind(logger),
};
