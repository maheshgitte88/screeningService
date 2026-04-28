const crypto = require("crypto");

class SpeedTestService {
  /**
   * Generate a 512 KB test file for download speed testing
   * Uses random data to prevent HTTP compression from distorting results
   * @returns {Object} Object containing test data buffer and metadata
   */
  generateTestFile() {
    const testDataSize = 512 * 1024; // 512 KB (matches client config)
    const testData = crypto.randomBytes(testDataSize);

    return {
      data: testData,
      size: testDataSize,
      contentType: "application/octet-stream",
      headers: {
        "Content-Type": "application/octet-stream",
        "Content-Length": testDataSize,
        "Cache-Control": "no-cache, no-store, must-revalidate",
        Pragma: "no-cache",
        Expires: "0",
      },
    };
  }

  /**
   * Process upload test and return response data
   * @param {Object} file - Multer file object
   * @returns {Object} Response data for upload test
   */
  processUploadTest(file) {
    const fileSize = file?.size || 0;

    return {
      success: true,
      message: "Upload test completed",
      size: fileSize,
    };
  }
}

module.exports = SpeedTestService;
