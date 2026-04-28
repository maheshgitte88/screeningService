const multer = require("multer");
const fs = require("fs");
const path = require("path");
const { error, warn, info } = require("../utils/logger");

class UploadMiddleware {
  constructor() {
    this.maxFileSize = 50 * 1024 * 1024; // 50MB max
    this.tempUploadDir = path.join(process.cwd(), "tmp", "uploads");
    this.ensureTempDirExists();

    // Concurrent uploads management (disk-based)
    this.maxConcurrentUploads = 100; // Increased since we're using disk
    this.currentUploads = 0;

    // Video mime types
    this.videoMimeTypes = new Set([
      "video/mp4",
      "video/avi",
      "video/mov",
      "video/wmv",
      "video/flv",
      "video/webm",
      "video/quicktime",
      "video/x-msvideo",
      "video/3gpp",
    ]);

    // Audio mime types
    this.audioMimeTypes = new Set([
      "audio/mp3",
      "audio/wav",
      "audio/aac",
      "audio/flac",
      "audio/ogg",
      "audio/mpeg",
      "audio/x-wav",
      "audio/webm",
      "audio/mp4",
      "audio/m4a",
    ]);

    // Combined allowed mime types
    this.allowedMimeTypes = new Set([
      ...this.videoMimeTypes,
      ...this.audioMimeTypes,
      "application/octet-stream",
      "blob",
    ]);
  }

  ensureTempDirExists() {
    if (!fs.existsSync(this.tempUploadDir)) {
      fs.mkdirSync(this.tempUploadDir, { recursive: true });
    }
  }

  // Generate unique filename
  generateUniqueFilename(originalname) {
    const timestamp = new Date().toISOString().replace(/[:.]/g, "-");
    const randomId = Math.random().toString(36).substring(2, 15);
    const ext = path.extname(originalname || "");
    const baseName = path.basename(originalname || "upload", ext);
    return `${baseName}_${timestamp}_${randomId}${ext}`;
  }

  // Get disk usage info for monitoring
  getDiskInfo() {
    try {
      const stats = fs.statSync(this.tempUploadDir);
      return {
        tempDirExists: true,
        currentUploads: this.currentUploads,
        maxUploads: this.maxConcurrentUploads,
        utilizationPercent: Math.round(
          (this.currentUploads / this.maxConcurrentUploads) * 100
        ),
      };
    } catch (err) {
      return {
        tempDirExists: false,
        currentUploads: this.currentUploads,
        maxUploads: this.maxConcurrentUploads,
        utilizationPercent: 0,
      };
    }
  }

  // Detect file type based on extension and mimetype
  detectFileType(file) {
    const ext = path.extname(file.originalname || "").toLowerCase();
    const mimetype = file.mimetype.toLowerCase();

    // Audio extensions (priority check)
    const audioExtensions = [".mp3", ".wav", ".aac", ".flac", ".ogg", ".m4a"];
    if (audioExtensions.includes(ext)) {
      return "audio";
    }

    // Video extensions
    const videoExtensions = [
      ".mp4",
      ".avi",
      ".mov",
      ".wmv",
      ".flv",
      ".webm",
      ".3gp",
    ];
    if (videoExtensions.includes(ext)) {
      // Special case: .webm with audio-related naming patterns
      const filename = file.originalname.toLowerCase();
      if (
        filename.includes("audio") ||
        filename.includes("sound") ||
        filename.includes("voice")
      ) {
        return "audio";
      }
      return "video";
    }

    // Fallback to mimetype
    if (mimetype.startsWith("audio/")) {
      return "audio";
    }
    if (mimetype.startsWith("video/")) {
      return "video";
    }

    return "unknown";
  }

  // Disk storage with unique filenames
  getStorage() {
    return multer.diskStorage({
      destination: (req, file, cb) => {
        this.ensureTempDirExists();
        cb(null, this.tempUploadDir);
      },
      filename: (req, file, cb) => {
        const uniqueFilename = this.generateUniqueFilename(file.originalname);
        cb(null, uniqueFilename);
      },
    });
  }

  // Enhanced file filter without memory pressure checks
  fileFilter(req, file, cb) {
    // Check concurrent uploads limit
    if (this.currentUploads >= this.maxConcurrentUploads) {
      const err = new Error(
        "Too many concurrent uploads. Please try again later."
      );
      err.code = "CONCURRENT_LIMIT";
      warn("File upload rejected due to concurrent limit", {
        current: this.currentUploads,
        max: this.maxConcurrentUploads,
      });
      return cb(err, false);
    }

    // Enhanced mimetype validation
    const isValidMimetype =
      this.allowedMimeTypes.has(file.mimetype) ||
      file.mimetype.startsWith("video/") ||
      file.mimetype.startsWith("audio/");

    if (isValidMimetype) {
      // Detect actual file type for better handling
      const detectedType = this.detectFileType(file);

      // Add detected type to file object for controllers to use
      file.detectedType = detectedType;

      info("File accepted", {
        originalname: file.originalname,
        mimetype: file.mimetype,
        detectedType,
        size: file.size || "unknown",
      });

      cb(null, true);
    } else {
      const err = new Error(
        `Invalid file type: ${file.mimetype}. Only video and audio files are allowed.`
      );
      err.code = "INVALID_FILE_TYPE";
      cb(err, false);
    }
  }

  // Enhanced upload middleware with disk storage
  getUploadMiddleware() {
    const upload = multer({
      storage: this.getStorage(),
      limits: {
        fileSize: this.maxFileSize,
        files: 1, // Only one file at a time
        fields: 10,
        fieldSize: 1024 * 1024,
        fieldNameSize: 100,
      },
      fileFilter: this.fileFilter.bind(this),
    });

    return (req, res, next) => {
      // Increment counter before upload
      this.currentUploads++;

      // Use .any() to accept any field name
      upload.any()(req, res, (err) => {
        if (err) {
          // Decrement on error
          this.currentUploads = Math.max(0, this.currentUploads - 1);
          return this.handleUploadError(err, req, res, next);
        }

        // Convert to single file format for compatibility
        if (req.files && req.files.length > 0) {
          req.file = req.files[0];

          if (req.file && req.file.path) {
            info("File saved to disk for processing", {
              filename: req.file.originalname,
              detectedType: req.file.detectedType,
              size: req.file.size,
              path: req.file.path,
              currentUploads: this.currentUploads,
            });

            // File is already on disk, proceed immediately
            next();
          } else {
            this.currentUploads = Math.max(0, this.currentUploads - 1);
            const noFileError = new Error("No file path found");
            noFileError.code = "NO_FILE_PATH";
            this.handleUploadError(noFileError, req, res, next);
          }
        } else {
          this.currentUploads = Math.max(0, this.currentUploads - 1);
          const noFileError = new Error("No file uploaded");
          noFileError.code = "NO_FILE_UPLOADED";
          this.handleUploadError(noFileError, req, res, next);
        }
      });
    };
  }

  // Handle upload errors
  handleUploadError(err, req, res, next) {
    if (err instanceof multer.MulterError) {
      if (err.code === "LIMIT_FILE_SIZE") {
        return res.status(400).json({
          error: "File too large",
          message: `File size exceeds ${
            this.maxFileSize / (1024 * 1024)
          }MB limit`,
          maxSize: this.maxFileSize,
        });
      }
      if (err.code === "LIMIT_FILE_COUNT") {
        return res.status(400).json({
          error: "Too many files",
          message: "Only one file upload allowed at a time",
        });
      }
    }

    // Handle custom error codes
    if (err.code === "CONCURRENT_LIMIT") {
      return res.status(429).json({
        error: "Too many requests",
        message: err.message,
        retryAfter: 2,
      });
    }

    if (
      err.message.includes("Invalid file type") ||
      err.code === "INVALID_FILE_TYPE"
    ) {
      return res.status(400).json({
        error: "Invalid file type",
        message: err.message,
      });
    }

    if (err.code === "NO_FILE_UPLOADED" || err.code === "NO_FILE_PATH") {
      return res.status(400).json({
        error: "No file uploaded",
        message: err.message,
      });
    }

    error("Upload error:", err);
    res.status(500).json({
      error: "Upload failed",
      message: "An error occurred during file upload",
    });
  }

  // Cleanup method for disk-based files
  cleanup(req) {
    if (req.file && req.file.path) {
      try {
        // Delete the temporary file
        if (fs.existsSync(req.file.path)) {
          fs.unlinkSync(req.file.path);
          info("Cleaned up temporary file", { path: req.file.path });
        }
      } catch (cleanupError) {
        warn("Failed to cleanup temporary file", {
          path: req.file.path,
          error: cleanupError.message,
        });
      }

      // Decrement counter
      this.currentUploads = Math.max(0, this.currentUploads - 1);
    }
  }

  // Get status for monitoring
  getStatus() {
    const diskInfo = this.getDiskInfo();

    return {
      currentUploads: this.currentUploads,
      maxUploads: this.maxConcurrentUploads,
      utilizationPercent: diskInfo.utilizationPercent,
      tempDirExists: diskInfo.tempDirExists,
      tempDir: this.tempUploadDir,
      storageType: "disk",
      status:
        this.currentUploads >= this.maxConcurrentUploads * 0.9
          ? "warning"
          : "normal",
    };
  }
}

// Export singleton instance
const uploadMiddleware = new UploadMiddleware();
module.exports = {
  uploadMiddleware,
  // For backward compatibility and monitoring
  getUploadStatus: () => uploadMiddleware.getStatus(),
};
