const { warn, error, info } = require("./logger");

class CircuitBreaker {
  constructor(options = {}) {
    this.threshold = options.threshold || 5; // failures before opening circuit
    this.timeout = options.timeout || 60000; // timeout in ms
    this.monitor = options.monitor || false;
    this.failureCount = 0;
    this.lastFailureTime = null;
    this.state = "CLOSED"; // CLOSED, OPEN, HALF_OPEN
    this.nextAttemptTime = null;
    this.name = options.name || "CircuitBreaker";
  }

  async execute(action, fallback = null) {
    if (this.state === "OPEN") {
      if (this.nextAttemptTime && Date.now() < this.nextAttemptTime) {
        const message = `Circuit breaker is OPEN for ${this.name}. Rejecting request.`;
        warn(message);
        if (fallback) {
          return await fallback();
        }
        throw new Error(message);
      } else {
        this.state = "HALF_OPEN";
        info(`Circuit breaker transitioning to HALF_OPEN for ${this.name}`);
      }
    }

    try {
      const result = await action();
      this.onSuccess();
      return result;
    } catch (err) {
      this.onFailure();
      throw err;
    }
  }

  onSuccess() {
    this.failureCount = 0;
    this.lastFailureTime = null;
    this.nextAttemptTime = null;
    if (this.state === "HALF_OPEN") {
      this.state = "CLOSED";
      info(`Circuit breaker transitioned to CLOSED for ${this.name}`);
    }
  }

  onFailure() {
    this.failureCount++;
    this.lastFailureTime = Date.now();

    if (this.failureCount >= this.threshold) {
      this.state = "OPEN";
      this.nextAttemptTime = Date.now() + this.timeout;
      error(
        `Circuit breaker OPENED for ${this.name}. Failure count: ${this.failureCount}`
      );
    }
  }

  getState() {
    return {
      state: this.state,
      failureCount: this.failureCount,
      lastFailureTime: this.lastFailureTime,
      nextAttemptTime: this.nextAttemptTime,
    };
  }

  reset() {
    this.failureCount = 0;
    this.lastFailureTime = null;
    this.nextAttemptTime = null;
    this.state = "CLOSED";
    info(`Circuit breaker reset for ${this.name}`);
  }
}

// Create circuit breakers for different services
const azureUploadCircuitBreaker = new CircuitBreaker({
  threshold: 15, // Allow more failures before opening for uploads
  timeout: 30000, // 30 second timeout
  name: "AzureUpload",
});

const aiProcessingCircuitBreaker = new CircuitBreaker({
  threshold: 25, // Increased threshold for high load (was 5)
  timeout: 45000, // 45 second timeout (was 60 seconds)
  name: "AIProcessing",
});

module.exports = {
  CircuitBreaker,
  azureUploadCircuitBreaker,
  aiProcessingCircuitBreaker,
};
