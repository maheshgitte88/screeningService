const SpeedTestService = require("../service/speedTest.service");
const speedTestService = new SpeedTestService();

class SpeedTestController {
  /**
   * GET /api/speed-test/download
   * Provides a test file for download speed testing
   */
  async downloadTest(req, res) {
    try {
      const result = speedTestService.generateTestFile();

      // Set headers from service
      Object.keys(result.headers).forEach((key) => {
        res.setHeader(key, result.headers[key]);
      });

      res.send(result.data);
    } catch (error) {
      console.error(`Error in downloadTest: ${error.message}`);
      res.status(500).json({
        error: "Failed to generate download test file",
        message: error.message,
      });
    }
  }

  /**
   * POST /api/speed-test/upload
   * Accepts test file for upload speed testing
   */
  async uploadTest(req, res) {
    try {
      const result = speedTestService.processUploadTest(req.file);
      res.json(result);
    } catch (error) {
      console.error(`Error in uploadTest: ${error.message}`);
      res.status(500).json({
        error: "Failed to process upload test",
        message: error.message,
      });
    }
  }
}

module.exports = SpeedTestController;
