const redis = require("./redis");
const { system, error, debug } = require("./logger");

class CacheManager {
  constructor() {
    this.defaultTTL = 300; // 5 minutes default TTL
    this.keyPrefix = "hc_screening:"; // Prefix for all cache keys
    this.stats = {
      hits: 0,
      misses: 0,
      sets: 0,
      errors: 0,
    };
  }

  // Generate cache key with prefix
  generateKey(key) {
    return `${this.keyPrefix}${key}`;
  }

  // Check Redis connection
  async checkConnection() {
    try {
      const client = redis.getClient();
      if (!client) {
        error("[Cache] Redis client not initialized");
        return false;
      }
      if (!redis.isConnected) {
        error("[Cache] Redis not connected");
        return false;
      }
      return true;
    } catch (err) {
      error("[Cache] Connection check error", { error: err.message });
      return false;
    }
  }

  // Get cached value
  async get(key) {
    try {
      // Check if Redis is available
      if (!(await this.checkConnection())) {
        this.stats.misses++;
        return null;
      }

      const fullKey = this.generateKey(key);
      debug(`[Cache] Attempting to get key: ${fullKey}`);
      const cached = await redis.getClient().get(fullKey);

      if (cached) {
        this.stats.hits++;
        debug(`Cache HIT for key: ${key}`);
        return JSON.parse(cached);
      } else {
        this.stats.misses++;
        debug(`Cache MISS for key: ${key}`);
        return null;
      }
    } catch (err) {
      this.stats.errors++;
      error("Cache get error", { key, error: err.message });
      return null; // Return null on error, don't break the application
    }
  }

  // Set cached value
  async set(key, value, ttl = this.defaultTTL) {
    try {
      // Check if Redis is available
      if (!(await this.checkConnection())) {
        error("[Cache] Cannot set key - Redis not available", { key });
        return false;
      }

      const fullKey = this.generateKey(key);
      debug(`[Cache] Attempting to set key: ${fullKey}, TTL: ${ttl}s`);
      await redis.getClient().setEx(fullKey, ttl, JSON.stringify(value));
      this.stats.sets++;
      debug(`Cache SET for key: ${key}, TTL: ${ttl}s`);
    } catch (err) {
      this.stats.errors++;
      error("Cache set error", { key, error: err.message });
    }
  }

  // Delete cached value
  async del(key) {
    try {
      const fullKey = this.generateKey(key);
      const result = await redis.getClient().del(fullKey);
      debug(`Cache DELETE for key: ${key}, result: ${result}`);
      return result;
    } catch (err) {
      this.stats.errors++;
      error("Cache delete error", { key, error: err.message });
      return 0;
    }
  }

  // Delete multiple keys by pattern
  async delPattern(pattern) {
    try {
      const fullPattern = this.generateKey(pattern);
      const keys = await redis.getClient().keys(fullPattern);
      if (keys.length > 0) {
        const result = await redis.getClient().del(keys);
        debug(`Cache DELETE pattern: ${pattern}, deleted: ${result} keys`);
        return result;
      }
      return 0;
    } catch (err) {
      this.stats.errors++;
      error("Cache delete pattern error", { pattern, error: err.message });
      return 0;
    }
  }

  // Cache-aside pattern: get from cache or fetch and cache
  async getOrSet(key, fetchFunction, ttl = this.defaultTTL) {
    try {
      // Try to get from cache first
      const cached = await this.get(key);
      if (cached !== null) {
        return cached;
      }

      // If not in cache, fetch the data
      debug(`Fetching data for cache key: ${key}`);
      const data = await fetchFunction();

      // Cache the fetched data (only if not null/undefined)
      if (data !== null && data !== undefined) {
        await this.set(key, data, ttl);
      }

      return data;
    } catch (err) {
      this.stats.errors++;
      error("Cache getOrSet error", { key, error: err.message });
      // If caching fails, still try to fetch the data
      try {
        return await fetchFunction();
      } catch (fetchErr) {
        error("Fetch function error in getOrSet", {
          key,
          error: fetchErr.message,
        });
        throw fetchErr;
      }
    }
  }

  // Specialized cache methods for common use cases

  // Cache screening assessment
  async cacheScreeningAssessment(id, data, ttl = 600) {
    const key = `screening_assessment:${id}`;
    await this.set(key, data, ttl);
  }

  async getScreeningAssessment(id) {
    const key = `screening_assessment:${id}`;
    return await this.get(key);
  }

  // Cache candidate screening
  async cacheCandidateScreening(id, data, ttl = 300) {
    const key = `candidate_screening:${id}`;
    await this.set(key, data, ttl);
  }

  async getCandidateScreening(id) {
    const key = `candidate_screening:${id}`;
    return await this.get(key);
  }

  // Cache screening questions
  async cacheScreeningQuestions(assessmentId, candidateId, data, ttl = 1800) {
    const key = `screening_questions:${assessmentId}:${candidateId}`;
    await this.set(key, data, ttl);
  }

  async getScreeningQuestions(assessmentId, candidateId) {
    const key = `screening_questions:${assessmentId}:${candidateId}`;
    return await this.get(key);
  }

  // Cache file URLs
  async cacheFileUrl(fileId, url, ttl = 3600) {
    const key = `file_url:${fileId}`;
    await this.set(key, url, ttl);
  }

  async getFileUrl(fileId) {
    const key = `file_url:${fileId}`;
    return await this.get(key);
  }

  // Cache job role data
  async cacheJobRole(jobRoleId, data, ttl = 1800) {
    const key = `job_role:${jobRoleId}`;
    await this.set(key, data, ttl);
  }

  async getJobRole(jobRoleId) {
    const key = `job_role:${jobRoleId}`;
    return await this.get(key);
  }

  // Invalidate related cache entries
  async invalidateScreeningCache(assessmentId, candidateId = null) {
    const patterns = [
      `screening_assessment:${assessmentId}`,
      `screening_questions:${assessmentId}:*`,
    ];

    if (candidateId) {
      patterns.push(`candidate_screening:${candidateId}`);
      patterns.push(`screening_questions:${assessmentId}:${candidateId}`);
    }

    for (const pattern of patterns) {
      await this.delPattern(pattern);
    }
  }

  // Get cache statistics
  getStats() {
    const hitRate =
      this.stats.hits + this.stats.misses > 0
        ? (
            (this.stats.hits / (this.stats.hits + this.stats.misses)) *
            100
          ).toFixed(2)
        : 0;

    return {
      ...this.stats,
      hitRate: `${hitRate}%`,
      totalRequests: this.stats.hits + this.stats.misses,
    };
  }

  // Reset statistics
  resetStats() {
    this.stats = {
      hits: 0,
      misses: 0,
      sets: 0,
      errors: 0,
    };
  }

  // Health check
  async healthCheck() {
    try {
      const testKey = "health_check";
      const testValue = { timestamp: Date.now() };

      await this.set(testKey, testValue, 10);
      const retrieved = await this.get(testKey);
      await this.del(testKey);

      return {
        status: "healthy",
        canWrite: true,
        canRead: retrieved !== null,
        stats: this.getStats(),
      };
    } catch (err) {
      return {
        status: "unhealthy",
        error: err.message,
        stats: this.getStats(),
      };
    }
  }
}

// Create singleton instance
const cacheManager = new CacheManager();

// Export both the instance and class
module.exports = cacheManager;
module.exports.CacheManager = CacheManager;
