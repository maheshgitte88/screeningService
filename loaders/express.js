const express = require("express");
const helmet = require("helmet");
const compression = require("compression");
const cors = require("cors");
const morgan = require("morgan");
const { v4: uuidv4 } = require("uuid");
const { info, error } = require("../utils/logger");
const { getExpressErrorHandler } = require("../utils/errorHandler");

const app = express();

// Configure request logging with Morgan
const morganFormat = process.env.NODE_ENV === "production" ? "combined" : "dev";

// Add request ID to all requests
app.use((req, res, next) => {
  req.id = uuidv4();
  next();
});

// Setup morgan logging
app.use(
  morgan(morganFormat, {
    stream: {
      write: (message) => info(message.trim()),
    },
  }),
);

// 🚀 ENHANCED SECURITY - Helmet configuration
app.use(
  helmet({
    contentSecurityPolicy: {
      directives: {
        defaultSrc: ["'self'"],
        styleSrc: ["'self'", "'unsafe-inline'"],
        scriptSrc: ["'self'"],
        imgSrc: ["'self'", "data:", "https:"],
      },
    },
    crossOriginEmbedderPolicy: false, // Disable for file uploads
    crossOriginResourcePolicy: { policy: "cross-origin" },
  }),
);

// 🚀 COMPRESSION - Gzip compression for responses (skip file uploads)
app.use(
  compression({
    filter: (req, res) => {
      // Don't compress responses with this request header
      if (req.headers["x-no-compression"]) {
        return false;
      }
      // Skip compression for file upload endpoints to save CPU
      if (req.url.includes("/generate-") || req.url.includes("/upload-")) {
        return false;
      }
      // Use compression filter function
      return compression.filter(req, res);
    },
    level: 4, // Reduced compression level (1-9, 4 is faster than 6)
    threshold: 2048, // Only compress responses larger than 2KB
  }),
);

// 🚀 CORS - Configure CORS for production (applies to ALL routes)
// Use dynamic CORS configuration based on request path
app.use((req, res, next) => {
  // Check if this is a speed-test endpoint (public access)
  const isSpeedTestEndpoint =
    req.url?.includes("/speed-test/") || req.path?.includes("/speed-test/");

  if (isSpeedTestEndpoint) {
    // Speed-test endpoints: allow all origins (public access)
    return cors({
      origin: true, // Allow all origins
      credentials: false,
      methods: ["GET", "POST", "OPTIONS"],
      allowedHeaders: [
        "Content-Type",
        "Accept",
        "Origin",
        "X-Requested-With",
        "Cache-Control",
        "Pragma",
      ],
      exposedHeaders: [
        "Content-Length",
        "Content-Type",
        "Cache-Control",
        "Pragma",
        "Expires",
      ],
    })(req, res, next);
  } else {
    // All other endpoints: use restricted CORS
    // Capture request in closure for logging
    return cors({
      origin: function (origin, callback) {
        // Allow requests with no origin (like mobile apps or curl requests)
        if (!origin) return callback(null, true);

        // Define allowed origins based on environment
        const allowedOrigins = process.env.ALLOWED_ORIGINS
          ? process.env.ALLOWED_ORIGINS.split(",").map((o) => o.trim())
          : [
              "http://localhost:3004",
              "http://127.0.0.1:3004",
              "http://192.168.1.24:3004",
              "http://192.168.0.250:3004",
              "http://localhost:3000",
              "http://127.0.0.1:3000",
              "https://staging.screening.hirecorrecto.com",
              "https://screening.hirecorrecto.com",
            ];

        // Define allowed ngrok domain patterns
        const ngrokDomains = [
          ".ngrok.io",
          ".ngrok-free.app",
          ".ngrok.app",
          ".trycloudflare.com",
          ".hirecorrecto.com",
        ];

        // Check if origin is in allowed list
        const isAllowedOrigin = allowedOrigins.includes(origin);

        // Check if origin ends with any ngrok domain pattern
        const isNgrokOrigin = ngrokDomains.some((domain) =>
          origin.endsWith(domain),
        );

        // Log CORS check for debugging (only in development)
        // Note: req is captured from outer closure scope
        if (process.env.NODE_ENV === "development") {
          const requestPath = req?.url || "unknown";
          console.log(
            `CORS check: origin="${origin}", allowed=${
              isAllowedOrigin || isNgrokOrigin
            }, path=${requestPath}`,
          );
        }

        if (isAllowedOrigin || isNgrokOrigin) {
          callback(null, true);
        } else {
          // Log blocked origin for debugging
          const requestPath = req?.url || "unknown";
          const requestMethod = req?.method || "unknown";
          console.warn(`CORS: Origin blocked: ${origin}`, {
            allowedOrigins,
            path: requestPath,
            method: requestMethod,
          });
          callback(new Error("Not allowed by CORS"));
        }
      },
      credentials: true,
      methods: ["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
      allowedHeaders: [
        "Content-Type",
        "Authorization",
        "X-Requested-With",
        "X-API-Key",
        "X-User-ID",
        "Accept",
        "Origin",
        "Cache-Control",
        "Pragma",
      ],
      exposedHeaders: [
        "Content-Length",
        "Content-Type",
        "Cache-Control",
        "Pragma",
        "Expires",
      ],
    })(req, res, next);
  }
});

// 🚀 BODY PARSING - Configure JSON and URL-encoded body parsing
// Skip JSON parsing for file upload endpoints
app.use((req, res, next) => {
  // Skip JSON parsing for multipart/form-data uploads
  if (
    req.url.includes("/upload-video/") ||
    req.url.includes("/upload-audio/") ||
    req.url.includes("/speed-test/upload")
  ) {
    return next();
  }
  // 🚀 OPTIMIZED: Add logging for large request bodies
  express.json({
    limit: "50mb",
    verify: (req, res, buf, encoding) => {
      // Log large requests to identify potential performance issues
      if (buf.length > 5 * 1024 * 1024) {
        // 5MB
        console.warn("⚠️ Large request body detected:", {
          size: buf.length,
          sizeMB: (buf.length / 1024 / 1024).toFixed(2),
          path: req.path,
          method: req.method,
          timestamp: new Date().toISOString(),
        });
      }
    },
  })(req, res, next);
});

app.use((req, res, next) => {
  // Skip body parsing for file upload endpoints (multipart/form-data)
  if (
    req.url.includes("/upload-video/") ||
    req.url.includes("/upload-audio/") ||
    req.url.includes("/speed-test/upload")
  ) {
    // Skip URL encoding for actual file upload endpoints
    return next();
  }
  express.urlencoded({ extended: true, limit: "50mb" })(req, res, next);
});

// 🚀 REQUEST ID MIDDLEWARE - Add unique request ID for tracing
app.use((req, res, next) => {
  req.id = uuidv4();
  req._startTime = Date.now(); // Add start time for performance tracking
  res.setHeader("X-Request-ID", req.id);
  next();
});

// 🚀 LOGGING - Disabled for high concurrency performance
if (process.env.ENABLE_REQUEST_LOGGING === "true") {
  const morganFormat =
    process.env.NODE_ENV === "production" ? "combined" : "dev";
  app.use(
    morgan(morganFormat, {
      skip: (req, res) => {
        // Skip health check logs to reduce noise
        if (req.url === "/health" && res.statusCode < 400) {
          return true;
        }
        // Skip successful file upload logs to reduce I/O
        if (
          (req.url.includes("/generate-") || req.url.includes("/upload-")) &&
          res.statusCode < 400
        ) {
          return true;
        }
        return false;
      },
    }),
  );
}

// 🚀 RATE LIMITING - Apply rate limiting to all routes
const {
  generalLimiter,
  healthCheckLimiter,
  getStatus: getRateLimitStatus,
} = require("../middlewares/rateLimiter");

// 🚀 HEALTH MONITORING - Add monitoring middleware
const {
  router: healthRouter,
  trackRequest,
} = require("../utils/healthMonitor");

// Apply request tracking middleware
app.use(trackRequest);

// Apply health check rate limiting to health endpoint
app.use("/health", healthCheckLimiter);

// Apply general rate limiting to all routes
app.use(generalLimiter);

// 🚀 ROUTES - Load application routes
const routes = require("../modules");
app.use("/api", routes);

// Use enhanced health monitoring routes
app.use(healthRouter);

// 🚀 UPLOAD METRICS ENDPOINT - Monitor upload performance
app.get("/upload-metrics", (req, res) => {
  try {
    const { uploadMonitor } = require("../utils/uploadMonitor");
    const {
      azureUploadCircuitBreaker,
      aiProcessingCircuitBreaker,
    } = require("../utils/circuitBreaker");

    const metrics = {
      uploads: uploadMonitor.getMetrics(),
      activeUploads: uploadMonitor.getActiveUploads(),
      recentHistory: uploadMonitor.getRecentHistory(5),
      circuitBreakers: {
        azure: azureUploadCircuitBreaker.getState(),
        aiProcessing: aiProcessingCircuitBreaker.getState(),
      },
      timestamp: new Date().toISOString(),
      workerId: process.pid,
    };

    res.json(metrics);
  } catch (err) {
    error("Upload metrics failed", {
      error: err.message,
      workerId: process.pid,
    });
    res.status(500).json({
      error: "Upload metrics failed",
      message: err.message,
      workerId: process.pid,
      timestamp: new Date().toISOString(),
    });
  }
});

// 🚀 404 HANDLER - Handle not found routes
app.use((req, res) => {
  res.status(404).json({
    error: "Route not found",
    requestId: req.id,
    workerId: process.pid,
  });
});

//  COMPREHENSIVE ERROR HANDLER - Must be last middleware
app.use(getExpressErrorHandler());

module.exports = app;
