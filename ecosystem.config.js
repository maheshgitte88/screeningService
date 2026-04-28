// PM2 Ecosystem Configuration - Kafka Cluster Mode
// Uses cluster.js for HTTP workers management
// Job processing handled by Kafka (response-analysis-service)

const os = require("os");

module.exports = {
  apps: [
    {
      name: "candidate-screening",
      script: "cluster.js", // Use our cluster entry point
      exec_mode: "fork", // Fork mode - cluster.js handles internal clustering
      instances: 1, // Single master process (it forks workers internally)

      // Node.js arguments
      node_args: ["--max-old-space-size=4096", "--optimize-for-size"],

      // Development environment
      env_development: {
        NODE_ENV: "development",
        STARTUP_MODE: "PM2",
      },

      // Staging environment
      env_staging: {
        NODE_ENV: "staging",
        STARTUP_MODE: "PM2",
      },

      // Production environment
      env_production: {
        NODE_ENV: "production",
        STARTUP_MODE: "PM2",
      },

      // PM2-specific memory management
      max_memory_restart: "3072M",
      min_uptime: "30s",
      max_restarts: 3,
      restart_delay: 2000,
      autorestart: true,

      // PM2 logging configuration
      log_file: "./logs/pm2-combined.log",
      out_file: "./logs/pm2-out.log",
      error_file: "./logs/pm2-error.log",
      log_date_format: "YYYY-MM-DD HH:mm:ss Z",
      merge_logs: true,

      // PM2 advanced settings
      listen_timeout: 10000,
      kill_timeout: 8000,
      wait_ready: true,

      // Health check
      health_check_grace_period: 30000,
    },
  ],
};
