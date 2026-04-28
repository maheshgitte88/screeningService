const rateLimit = require("express-rate-limit");
const { RedisStore } = require("rate-limit-redis");
const redis = require("../utils/redis");
const { warn, error, info } = require("../utils/logger");

class RateLimiterConfig {
  constructor() {
    this.storeCache = new Map(); // Cache for Redis stores
  }

  // Create a Redis store if available, otherwise return null for memory store
  createRedisStore(prefix) {
    try {
      // Check if Redis is available
      if (!redis.isConnected) {
        return null;
      }

      // Check cache first
      const cacheKey = `${prefix}_${process.pid}`;
      if (this.storeCache.has(cacheKey)) {
        return this.storeCache.get(cacheKey);
      }

      // Create new Redis store
      const store = new RedisStore({
        sendCommand: (...args) => redis.sendCommand(args),
        prefix: `rl:hc_screening:${prefix}:`,
      });

      // Cache the store
      this.storeCache.set(cacheKey, store);
      return store;
    } catch (err) {
      error("Failed to create Redis store", {
        error: err.message,
        prefix,
        workerId: process.pid,
      });
      return null;
    }
  }

  // Create rate limiter with proper middleware function
  createRateLimiter(options = {}) {
    const {
      windowMs = 60 * 1000, // 1 minute default
      max = 1500, // Default limit
      message = "Too many requests from this IP, please try again later.",
      standardHeaders = true,
      legacyHeaders = false,
      skipSuccessfulRequests = false,
      skipFailedRequests = false,
      keyGenerator = null,
      skip = null,
      handler = null,
      storePrefix = "default",
    } = options;

    const defaultHandler = (req, res) => {
      warn(`Rate limit exceeded for IP: ${req.ip}`, {
        ip: req.ip,
        path: req.path,
        method: req.method,
        userAgent: req.get("User-Agent"),
        requestId: req.id,
        workerId: process.pid,
        clustered: !!process.env.CLUSTERED,
      });

      res.status(429).json({
        error: message,
        retryAfter: Math.round(windowMs / 1000),
        requestId: req.id,
        limit: max,
        remaining: 0,
        resetTime: new Date(Date.now() + windowMs).toISOString(),
      });
    };

    // Create rate limiter configuration
    const rateLimiterConfig = {
      windowMs,
      max,
      message,
      standardHeaders,
      legacyHeaders,
      skipSuccessfulRequests,
      skipFailedRequests,
      keyGenerator: keyGenerator || ((req) => req.ip),
      skip: skip || (() => false),
      handler: handler || defaultHandler,
    };

    // Try to create Redis store
    const store = this.createRedisStore(storePrefix);

    if (store) {
      rateLimiterConfig.store = store;
      info("Rate limiter created with Redis store", {
        prefix: storePrefix,
        workerId: process.pid,
        clustered: !!process.env.CLUSTERED,
      });
    } else {
      // Using memory store - log warning for clustering scenarios
      if (process.env.CLUSTERED) {
        warn(
          "Using memory store in clustered mode - rate limits will be per-worker",
          {
            prefix: storePrefix,
            workerId: process.pid,
            effectiveLimit: `${max} per worker (total: ${max} * worker_count)`,
          }
        );
      }
      info("Rate limiter created with memory store", {
        prefix: storePrefix,
        workerId: process.pid,
        clustered: !!process.env.CLUSTERED,
      });
    }

    // Create and return the rate limiter
    return rateLimit(rateLimiterConfig);
  }

  // General API rate limiter
  generalLimiter() {
    return this.createRateLimiter({
      windowMs: 60 * 1000, // 1 minute
      max: 5000, // 5000 requests per minute per IP
      message: "Too many requests from this IP, please slow down.",
      skipSuccessfulRequests: false,
      skipFailedRequests: false,
      storePrefix: "general",
    });
  }

  // Screening rate limiter - optimized for concurrent student usage
  screeningLimiter() {
    return this.createRateLimiter({
      windowMs: 60 * 1000, // 1 minute
      max: 10000, // 10000 requests per minute per IP (increased for concurrent students)
      message:
        "Too many screening requests from this IP, please try again later.",
      skipSuccessfulRequests: false,
      skipFailedRequests: true, // Don't count failed requests
      storePrefix: "screening",
      keyGenerator: (req) => {
        // Use IP + user agent for better distribution if no user ID available
        const userAgent = req.get("User-Agent") || "";
        const shortUA = userAgent.substring(0, 50); // Truncate for consistent keys
        return `${req.ip}:${shortUA}`;
      },
    });
  }

  // Strict rate limiter for sensitive operations - OPTIMIZED FOR 300+ CONCURRENT USERS
  strictLimiter() {
    return this.createRateLimiter({
      windowMs: 60 * 1000, // 1 minute
      max: 15000, // Increased from 10000 to 15000 for better concurrent handling
      message: "Too many requests to this endpoint, please try again later.",
      skipSuccessfulRequests: false,
      skipFailedRequests: true, // Don't count failed requests
      storePrefix: "strict",
      keyGenerator: (req) => {
        // Use IP + candidateScreeningId for better distribution
        const candidateScreeningId =
          req.body?.candidateScreeningId ||
          req.params?.candidateScreeningId ||
          "";
        return candidateScreeningId
          ? `${req.ip}:${candidateScreeningId}`
          : req.ip;
      },
    });
  }

  // File upload rate limiter - OPTIMIZED FOR 300+ CONCURRENT USERS
  uploadLimiter() {
    return this.createRateLimiter({
      windowMs: 60 * 1000, // 1 minute
      max: 10000, // Increased from 5000 to 10000 uploads per minute per IP
      message: "Too many file uploads from this IP, please try again later.",
      skipSuccessfulRequests: false,
      skipFailedRequests: true, // Don't count failed uploads
      storePrefix: "upload",
      keyGenerator: (req) => {
        // Use IP + candidateScreeningId for better distribution
        const candidateScreeningId =
          req.body?.candidateScreeningId ||
          req.params?.candidateScreeningId ||
          "";
        return candidateScreeningId
          ? `${req.ip}:${candidateScreeningId}`
          : req.ip;
      },
      handler: (req, res) => {
        warn(`Upload rate limit exceeded for IP: ${req.ip}`, {
          ip: req.ip,
          path: req.path,
          method: req.method,
          userAgent: req.get("User-Agent"),
          requestId: req.id,
          workerId: process.pid,
          clustered: !!process.env.CLUSTERED,
          fileSize: req.file?.size || 0,
          filename: req.file?.originalname || "unknown",
        });

        res.status(429).json({
          error: "Too many file uploads from this IP, please try again later.",
          retryAfter: Math.round((60 * 1000) / 1000), // 1 minutes in seconds
          requestId: req.id,
          limit: 1000,
          remaining: 0,
          resetTime: new Date(Date.now() + 5 * 60 * 1000).toISOString(),
        });
      },
    });
  }

  // Authentication rate limiter (very restrictive)
  authLimiter() {
    return this.createRateLimiter({
      windowMs: 60 * 1000, // 15 minutes
      max: 1500, // 10 auth attempts per 15 minutes per IP
      message:
        "Too many authentication attempts from this IP, please try again later.",
      skipSuccessfulRequests: true, // Don't count successful auth
      skipFailedRequests: false,
      storePrefix: "auth",
    });
  }

  // Health check rate limiter (very permissive)
  healthCheckLimiter() {
    return this.createRateLimiter({
      windowMs: 1 * 60 * 1000, // 1 minute
      max: parseInt(process.env.HEALTH_RATE_LIMIT) || 60, // 60 requests per minute per IP
      message: "Too many health check requests.",
      skipSuccessfulRequests: true,
      skipFailedRequests: true,
      storePrefix: "health",
    });
  }

  // Get rate limiter status
  getStatus() {
    return {
      redisAvailable: redis.isConnected,
      storeCache: this.storeCache.size,
      fallbackMode: !redis.isConnected,
    };
  }
}

// Create singleton instance
const rateLimiterConfig = new RateLimiterConfig();

// Export rate limiters
module.exports = {
  generalLimiter: rateLimiterConfig.generalLimiter(),
  screeningLimiter: rateLimiterConfig.screeningLimiter(),
  strictLimiter: rateLimiterConfig.strictLimiter(),
  uploadLimiter: rateLimiterConfig.uploadLimiter(),
  authLimiter: rateLimiterConfig.authLimiter(),
  healthCheckLimiter: rateLimiterConfig.healthCheckLimiter(),

  // Factory functions
  customLimiter: rateLimiterConfig.createRateLimiter.bind(rateLimiterConfig),
  createRateLimiter:
    rateLimiterConfig.createRateLimiter.bind(rateLimiterConfig),

  // Config instance and status
  config: rateLimiterConfig,
  getStatus: rateLimiterConfig.getStatus.bind(rateLimiterConfig),
};
