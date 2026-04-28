const { info, warn, error } = require("./logger");

class UploadMonitor {
  constructor() {
    this.metrics = {
      totalUploads: 0,
      successfulUploads: 0,
      failedUploads: 0,
      timeouts: 0,
      averageUploadTime: 0,
      slowUploads: 0, // uploads > 60 seconds
      currentActive: 0,
      maxConcurrent: 0,
    };
    this.activeUploads = new Map();
    this.uploadHistory = [];
    this.maxHistorySize = 1000;
  }

  startUpload(uploadId, fileInfo) {
    const startTime = Date.now();
    this.activeUploads.set(uploadId, {
      startTime,
      fileInfo,
      ...fileInfo,
    });

    this.metrics.totalUploads++;
    this.metrics.currentActive++;
    this.metrics.maxConcurrent = Math.max(
      this.metrics.maxConcurrent,
      this.metrics.currentActive
    );

    info(`Upload started: ${uploadId}`, {
      uploadId,
      filename: fileInfo.filename,
      size: fileInfo.size,
      currentActive: this.metrics.currentActive,
      maxConcurrent: this.metrics.maxConcurrent,
    });
  }

  endUpload(uploadId, success = true, error = null) {
    const uploadInfo = this.activeUploads.get(uploadId);
    if (!uploadInfo) {
      warn(`Upload ${uploadId} not found in active uploads`);
      return;
    }

    const endTime = Date.now();
    const duration = endTime - uploadInfo.startTime;
    const isTimeout = error && error.code === "UPLOAD_TIMEOUT";
    const isSlow = duration > 60000; // 60 seconds

    // Update metrics
    this.metrics.currentActive--;
    if (success) {
      this.metrics.successfulUploads++;
    } else {
      this.metrics.failedUploads++;
      if (isTimeout) {
        this.metrics.timeouts++;
      }
    }

    if (isSlow) {
      this.metrics.slowUploads++;
    }

    // Update average upload time
    this.metrics.averageUploadTime =
      (this.metrics.averageUploadTime * (this.metrics.totalUploads - 1) +
        duration) /
      this.metrics.totalUploads;

    // Store in history
    const uploadRecord = {
      uploadId,
      filename: uploadInfo.filename,
      size: uploadInfo.size,
      duration,
      success,
      error: error?.message || null,
      timestamp: new Date(),
      isTimeout,
      isSlow,
    };

    this.uploadHistory.push(uploadRecord);
    if (this.uploadHistory.length > this.maxHistorySize) {
      this.uploadHistory.shift();
    }

    this.activeUploads.delete(uploadId);

    const logLevel = success ? "info" : "error";
    const logger = success ? info : error;

    logger(`Upload ${success ? "completed" : "failed"}: ${uploadId}`, {
      uploadId,
      filename: uploadInfo.filename,
      size: uploadInfo.size,
      duration: `${duration}ms`,
      success,
      error: error?.message || null,
      currentActive: this.metrics.currentActive,
      isTimeout,
      isSlow,
    });
  }

  getMetrics() {
    const successRate =
      this.metrics.totalUploads > 0
        ? (this.metrics.successfulUploads / this.metrics.totalUploads) * 100
        : 0;

    const timeoutRate =
      this.metrics.totalUploads > 0
        ? (this.metrics.timeouts / this.metrics.totalUploads) * 100
        : 0;

    return {
      ...this.metrics,
      successRate: Math.round(successRate * 100) / 100,
      timeoutRate: Math.round(timeoutRate * 100) / 100,
      timestamp: new Date(),
    };
  }

  getActiveUploads() {
    return Array.from(this.activeUploads.entries()).map(([id, info]) => ({
      uploadId: id,
      filename: info.filename,
      size: info.size,
      duration: Date.now() - info.startTime,
      startTime: info.startTime,
    }));
  }

  getRecentHistory(limit = 10) {
    return this.uploadHistory.slice(-limit);
  }

  alertIfNecessary() {
    const metrics = this.getMetrics();

    // Alert if success rate drops below 80%
    if (metrics.totalUploads > 10 && metrics.successRate < 80) {
      warn("Upload success rate is low", {
        successRate: metrics.successRate,
        totalUploads: metrics.totalUploads,
        failedUploads: metrics.failedUploads,
      });
    }

    // Alert if timeout rate is high
    if (metrics.totalUploads > 5 && metrics.timeoutRate > 20) {
      warn("Upload timeout rate is high", {
        timeoutRate: metrics.timeoutRate,
        timeouts: metrics.timeouts,
        totalUploads: metrics.totalUploads,
      });
    }

    // Alert if too many active uploads
    if (metrics.currentActive > 50) {
      warn("High number of concurrent uploads", {
        currentActive: metrics.currentActive,
        maxConcurrent: metrics.maxConcurrent,
      });
    }
  }

  reset() {
    this.metrics = {
      totalUploads: 0,
      successfulUploads: 0,
      failedUploads: 0,
      timeouts: 0,
      averageUploadTime: 0,
      slowUploads: 0,
      currentActive: 0,
      maxConcurrent: 0,
    };
    this.activeUploads.clear();
    this.uploadHistory = [];
    info("Upload monitor reset");
  }
}

// Create singleton instance
const uploadMonitor = new UploadMonitor();

module.exports = {
  UploadMonitor,
  uploadMonitor,
};
