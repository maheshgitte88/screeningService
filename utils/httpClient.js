const axios = require("axios");
const https = require("https");
const http = require("http");

// Enhanced HTTP client with better connection management
const createHttpClient = () => {
  // Create custom agents with connection pooling
  const httpsAgent = new https.Agent({
    keepAlive: true,
    keepAliveMsecs: 30000,
    maxSockets: 300, // Increased for 200+ concurrent users
    maxFreeSockets: 75, // Increased free sockets
    timeout: 60000,
    freeSocketTimeout: 30000,
  });

  const httpAgent = new http.Agent({
    keepAlive: true,
    keepAliveMsecs: 30000,
    maxSockets: 300, // Increased for 200+ concurrent users
    maxFreeSockets: 75, // Increased free sockets
    timeout: 60000,
    freeSocketTimeout: 30000,
  });

  const client = axios.create({
    timeout: 90000, // Reduced timeout to 90 seconds
    httpsAgent,
    httpAgent,
    maxRedirects: 3,
    maxContentLength: 100 * 1024 * 1024, // 100MB
    maxBodyLength: 100 * 1024 * 1024,
    headers: {
      Connection: "keep-alive",
      "Accept-Encoding": "gzip, deflate",
    },
  });

  // Add retry interceptor
  client.interceptors.response.use(
    (response) => response,
    async (error) => {
      const config = error.config;

      if (!config.retryCount) config.retryCount = 0;

      // Retry on network errors, timeouts, and 5xx errors
      const shouldRetry =
        config.retryCount < 3 &&
        (error.code === "ECONNRESET" ||
          error.code === "ETIMEDOUT" ||
          error.code === "ECONNREFUSED" ||
          (error.response && error.response.status >= 500));

      if (shouldRetry) {
        config.retryCount++;
        const delay = Math.pow(2, config.retryCount) * 1000; // Exponential backoff

        console.warn(
          `🔄 Retrying request to ${config.url} (attempt ${config.retryCount}/3) after ${delay}ms`
        );

        await new Promise((resolve) => setTimeout(resolve, delay));
        return client(config);
      }

      return Promise.reject(error);
    }
  );

  return client;
};

module.exports = createHttpClient();
