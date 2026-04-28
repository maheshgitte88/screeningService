const {
  expressApp,
  connectNativeMongoDB,
  closeConnection,
} = require("./loaders");
const http = require("http");
const {
  startAbandonedSessionCron,
  stopAbandonedSessionCron,
} = require("./utils/abandonedSessionCron");

/**
 * HTTP Server Startup
 * Job processing is handled via Kafka (response-analysis-service)
 *
 * @version 2.0.0 - Kafka-only (BullMQ removed)
 */
const startServer = async () => {
  try {
    console.log("🚀 Starting HireCorrecto Screening Service...");
    console.log(`🌐 Environment: ${process.env.NODE_ENV || "development"}`);
    console.log(`🆔 Process PID: ${process.pid}`);
    console.log(`🔗 Queue System: Kafka`);

    // Connect to database
    console.log("🔄 Connecting to database...");
    await connectNativeMongoDB();
    console.log("✅ Database connected successfully");

    // Start abandoned session cron job (heartbeat monitoring)
    console.log("🔄 Starting abandoned session cron job...");
    startAbandonedSessionCron();
    console.log("✅ Abandoned session cron job started");

    // Start HTTP server
    const port = process.env.PORT || 8080;
    const host = process.env.HOST || "0.0.0.0";

    const server = http.createServer(expressApp);

    // Basic server configuration
    server.timeout = 300000; // 5 minutes for file uploads
    server.keepAliveTimeout = 65000;
    server.headersTimeout = 66000;

    server.listen(port, host, () => {
      console.log("==============================================");
      console.log("🎉 SERVER STARTED SUCCESSFULLY!");
      console.log("==============================================");
      console.log(`🌐 Server URL: http://${host}:${port}`);
      console.log(`🔍 Health endpoint: http://${host}:${port}/health`);
      console.log(`⚡ Environment: ${process.env.NODE_ENV || "development"}`);
      console.log(`🆔 Process PID: ${process.pid}`);
      console.log("==============================================");
    });

    // Graceful shutdown
    const gracefulShutdown = async (signal) => {
      console.log(`\n🛑 Received ${signal}. Shutting down gracefully...`);

      // Stop cron jobs first
      stopAbandonedSessionCron();

      server.close(async (err) => {
        if (err) {
          console.error("❌ Error closing server:", err);
        } else {
          console.log("🔌 Server closed successfully");
        }

        try {
          await closeConnection();
          console.log("📊 Database connection closed");
          process.exit(0);
        } catch (error) {
          console.error("❌ Error during shutdown:", error);
          process.exit(1);
        }
      });
    };

    process.on("SIGTERM", () => gracefulShutdown("SIGTERM"));
    process.on("SIGINT", () => gracefulShutdown("SIGINT"));
  } catch (error) {
    console.error("🚨 Failed to start server:", error);
    process.exit(1);
  }
};

// Start the server
startServer();
