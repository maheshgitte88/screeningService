const express = require("express");
const router = express.Router();
const { ValidatorMiddleware } = require("../../../middlewares");
const multer = require("multer");

const SpeedTestController = require("../controller/speedTest.controller");
const speedTestController = new SpeedTestController();

const SpeedTestValidator = require("../validator/speedTest.validator");

// Configure multer for memory storage (for upload speed test)
const upload = multer({
  storage: multer.memoryStorage(),
  limits: {
    fileSize: 20 * 1024 * 1024, // 20 MB max (allowing some buffer over 10MB)
  },
});

// GET /api/speed-test/download - Download speed test endpoint
router.get(
  "/download",
  speedTestController.downloadTest.bind(speedTestController)
);

// Multer error handler wrapper
const handleMulterUpload = (req, res, next) => {
  upload.single("file")(req, res, (err) => {
    if (err) {
      if (err instanceof multer.MulterError) {
        if (err.code === "LIMIT_FILE_SIZE") {
          return res.status(400).json({
            error: "File too large",
            message: `File size exceeds 20MB limit`,
            code: "LIMIT_FILE_SIZE",
            maxSize: 20 * 1024 * 1024, // 20 MB
            timestamp: new Date().toISOString(),
          });
        }
        if (err.code === "LIMIT_FILE_COUNT") {
          return res.status(400).json({
            error: "Too many files",
            message: "Only one file upload allowed at a time",
            code: "LIMIT_FILE_COUNT",
            timestamp: new Date().toISOString(),
          });
        }
        if (err.code === "LIMIT_UNEXPECTED_FILE") {
          return res.status(400).json({
            error: "Unexpected file field",
            message: "File field must be named 'file'",
            code: "LIMIT_UNEXPECTED_FILE",
            timestamp: new Date().toISOString(),
          });
        }
      }
      // For other errors, pass to next error handler
      return next(err);
    }
    // No error, continue to next middleware
    next();
  });
};

// POST /api/speed-test/upload - Upload speed test endpoint
router.post(
  "/upload",
  handleMulterUpload,
  ValidatorMiddleware.validate(SpeedTestValidator.uploadTest),
  speedTestController.uploadTest.bind(speedTestController)
);

module.exports = router;
