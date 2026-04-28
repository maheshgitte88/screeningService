const { getAzureFileService } = require("../services/AzureFile.service");
const azureFileService = getAzureFileService();
const FileService = require("../../../utils/s3Utils");
const fileService = new FileService();

class FileController {
  async requestS3UploadUrl(req, res, next) {
    const { requirement, module, jobId, screeningId, assessmentId, candidateId, interviewId, moduleType, clientId, clientName, jobName, screeningName, candidateName } = req.body;

    // Build context for S3 path resolution
    const context = {
      clientId,
      moduleType,
      jobId,
      screeningId,
      assessmentId,
      candidateId,
      interviewId,
      clientName,
      jobName,
      screeningName,
      candidateName,
    };

    const result = await fileService.request({
      requirement,
      module,
      context,
    });
    res.json({ data: result });
  }

  async uploadToAzure(req, res, next) {
    try {
      const { key } = req.body;

      // Support both memory buffer (legacy) and disk-based files
      let file;
      if (req.file.buffer) {
        // Memory-based file (legacy support)
        file = req.file.buffer;
      } else if (req.file.path) {
        // Disk-based file (new approach)
        const fs = require("fs");
        file = fs.readFileSync(req.file.path);

        // Clean up temporary file after reading
        try {
          fs.unlinkSync(req.file.path);
        } catch (cleanupError) {
          console.warn(
            "Failed to cleanup temporary file:",
            cleanupError.message
          );
        }
      } else {
        throw new Error("No file data found in request");
      }

      const savedFile = await azureFileService.upload({ key, file });
      res.json({ data: savedFile });
    } catch (error) {
      next(error);
    }
  }

  async getAzureSignedFile(req, res, next) {
    try {
      const { fileId } = req.params;
      const file = await azureFileService.getById({
        fileId,
        generateURL: true,
      });
      res.json({ data: file });
    } catch (error) {
      next(error);
    }
  }

  async deleteAzureFile(req, res, next) {
    try {
      const { fileId } = req.params;
      const file = await azureFileService.delete({ key: fileId });
      res.json({ data: file });
    } catch (error) {
      next(error);
    }
  }
}

module.exports = FileController;
