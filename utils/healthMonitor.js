// Health monitoring and error tracking
const express = require("express");
const router = express.Router();

// Global error tracking
global.errorStats = {
  totalRequests: 0,
  totalErrors: 0,
  connectionResets: 0,
  timeouts: 0,
  lastErrors: [],
  startTime: Date.now(),
};

// Middleware to track requests
const trackRequest = (req, res, next) => {
  global.errorStats.totalRequests++;

  // Track response timing
  const startTime = Date.now();

  // Track response - prevent double sending
  const originalSend = res.send;
  let responseSent = false;

  res.send = function (data) {
    // Prevent double responses
    if (responseSent) {
      console.warn("🚨 Attempted to send response twice for:", {
        path: req.path,
        method: req.method,
        statusCode: res.statusCode,
        timestamp: new Date().toISOString(),
      });
      return this;
    }

    responseSent = true;
    const responseTime = Date.now() - startTime;

    if (res.statusCode >= 400) {
      global.errorStats.totalErrors++;

      // Track specific error types
      if (res.statusCode === 408) {
        global.errorStats.timeouts++;
      }

      // Store last 10 errors
      global.errorStats.lastErrors.unshift({
        timestamp: new Date().toISOString(),
        status: res.statusCode,
        path: req.path,
        method: req.method,
        responseTime,
        error: typeof data === "string" ? data : JSON.stringify(data),
      });

      if (global.errorStats.lastErrors.length > 10) {
        global.errorStats.lastErrors.pop();
      }
    }

    try {
      originalSend.call(this, data);
    } catch (error) {
      if (error.code === "ERR_HTTP_HEADERS_SENT") {
        console.warn("🚨 Headers already sent for:", {
          path: req.path,
          method: req.method,
          statusCode: res.statusCode,
          error: error.message,
          timestamp: new Date().toISOString(),
        });
      } else {
        throw error;
      }
    }
  };

  // Add safe response helper
  res.safeSend = function (statusCode, data) {
    if (responseSent) {
      console.warn("🚨 Attempted safeSend after response sent:", {
        path: req.path,
        method: req.method,
        statusCode,
        timestamp: new Date().toISOString(),
      });
      return this;
    }
    return this.status(statusCode).send(data);
  };

  next();
};

// Track connection resets
process.on("uncaughtException", (error) => {
  if (error.code === "ECONNRESET") {
    global.errorStats.connectionResets++;
  }
});

// Enhanced health endpoint
router.get("/health", (req, res) => {
  const uptime = process.uptime();
  const memoryUsage = process.memoryUsage();
  const totalTime = Date.now() - global.errorStats.startTime;

  const healthData = {
    status: "OK",
    timestamp: new Date().toISOString(),
    uptime: `${Math.floor(uptime / 60)}m ${Math.floor(uptime % 60)}s`,
    worker: {
      pid: process.pid,
      memory: {
        rss: `${Math.round(memoryUsage.rss / 1024 / 1024)}MB`,
        heapUsed: `${Math.round(memoryUsage.heapUsed / 1024 / 1024)}MB`,
        heapTotal: `${Math.round(memoryUsage.heapTotal / 1024 / 1024)}MB`,
      },
    },
    performance: {
      totalRequests: global.errorStats.totalRequests,
      totalErrors: global.errorStats.totalErrors,
      errorRate:
        global.errorStats.totalRequests > 0
          ? (
              (global.errorStats.totalErrors /
                global.errorStats.totalRequests) *
              100
            ).toFixed(2) + "%"
          : "0%",
      connectionResets: global.errorStats.connectionResets,
      timeouts: global.errorStats.timeouts,
      requestsPerSecond:
        global.errorStats.totalRequests > 0
          ? (global.errorStats.totalRequests / (totalTime / 1000)).toFixed(2)
          : "0",
    },
    recentErrors: global.errorStats.lastErrors.slice(0, 5),
  };

  res.status(200).json(healthData);
});

// Detailed stats endpoint
router.get("/stats", (req, res) => {
  const cpuUsage = process.cpuUsage();
  const memoryUsage = process.memoryUsage();

  res.status(200).json({
    process: {
      pid: process.pid,
      uptime: process.uptime(),
      cpu: cpuUsage,
      memory: memoryUsage,
      version: process.version,
    },
    errors: global.errorStats,
    environment: {
      nodeEnv: process.env.NODE_ENV,
      port: process.env.PORT,
    },
  });
});

module.exports = { router, trackRequest };
