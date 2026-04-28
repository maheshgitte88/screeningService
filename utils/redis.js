const redis = require("redis");
const { warn, error, info } = require("./logger");
require("dotenv").config();

class RedisManager {
  constructor() {
    this.client = null;
    this.isConnected = false;

    // Initialize asynchronously without blocking
    this.init().catch((err) => {
      error("[Redis] Initialization error:", err.message);
    });
  }

  getClient() {
    return this.client;
  }

  getStatus() {
    return {
      connected: this.isConnected,
      client: this.client
        ? {
            isOpen: this.client.isOpen,
            isReady: this.client.isReady,
            isClosing: this.client.isClosing,
          }
        : null,
      lastError: this.lastError,
    };
  }

  async ping() {
    try {
      if (this.client && this.client.isReady) {
        return await this.client.ping();
      }
      throw new Error("Redis client not ready");
    } catch (err) {
      throw new Error(`Redis ping failed: ${err.message}`);
    }
  }

  async init() {
    try {
      info("[Redis] Connecting to:", process.env.REDIS_HOST);

      // Try non-TLS connection first for testing
      const useTLS = false; // Set to true for production
      info(
        `[Redis] Connecting with ${useTLS ? "TLS" : "non-TLS"} configuration`
      );

      this.client = redis.createClient({
        username: "", // Redis Cloud doesn't require username
        password: process.env.REDIS_PASSWORD,
        socket: {
          host: process.env.REDIS_HOST,
          port: parseInt(process.env.REDIS_PORT),
          tls: useTLS,
          secureContext: {
            minVersion: "TLSv1.2",
            maxVersion: "TLSv1.3",
          },
          servername: process.env.REDIS_HOST,
          rejectUnauthorized: false,
        },
        database: 0,
        retryStrategy(retries) {
          const retryDelay = Math.min(retries * 100, 3000);
          info(`[Redis] Retry attempt ${retries}, delay: ${retryDelay}ms`);
          return retryDelay;
        },
      });

      // Set up event handlers
      this.client.on("error", (err) => {
        error("[Redis] Error:", err.message);
        this.isConnected = false;
      });

      this.client.on("connect", () => {
        info("[Redis] Connected");
        this.isConnected = true;
      });

      this.client.on("ready", () => {
        info("[Redis] Ready");
      });

      this.client.on("end", () => {
        info("[Redis] Connection closed");
        this.isConnected = false;
      });

      // Connect to Redis
      await this.client.connect();

      // Test connection
      const ping = await this.client.ping();
      info("[Redis] Ping response:", ping);

      return true;
    } catch (err) {
      error("[Redis] Connection failed:", err.message);
      this.isConnected = false;
      throw err;
    }
  }

  async disconnect() {
    try {
      if (this.client) {
        info("[Redis] Disconnecting...");
        await this.client.quit();
        this.isConnected = false;
        info("[Redis] Disconnected");
      }
    } catch (err) {
      error("[Redis] Disconnect error:", err.message);
    }
  }
}

// Create and export a singleton instance
const redisManager = new RedisManager();

// Ensure getClient and getStatus methods are properly bound to the instance
redisManager.getClient = RedisManager.prototype.getClient;
redisManager.getStatus = RedisManager.prototype.getStatus;

module.exports = redisManager;
