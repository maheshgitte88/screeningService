const CandidateProctoringService = require("../services/candidateProctoring.service");
const candidateProctoringService = new CandidateProctoringService();

class CandidateProctoringController {
  async uploadCandidateWebCamSnapShots(req, res, next) {
    try {
      const result =
        await candidateProctoringService.uploadCandidateWebCamSnapShots(
          req,
          res,
          next
        );

      res.status(200).json(result);
    } catch (error) {
      if (error.message === "Candidate Screening Result Not Found") {
        return res.status(404).json({
          success: false,
          error: error.message,
        });
      }
      next(error);
    }
  }

  async uploadCandidateScreenSnapshots(req, res, next) {
    try {
      const result =
        await candidateProctoringService.uploadCandidateScreenSnapshots(
          req,
          res,
          next
        );

      res.status(200).json(result);
    } catch (error) {
      if (error.message === "Candidate Screening Result Not Found") {
        return res.status(404).json({
          success: false,
          error: error.message,
        });
      }
      next(error);
    }
  }

  /**
   * Analyzes lighting quality in a candidate's webcam image using AI
   * @param {Object} req - Express request object containing image in body
   * @param {Object} res - Express response object
   * @param {Function} next - Express next middleware function
   */
  async analyzeLightingQuality(req, res, next) {
    try {
      const { image, clientId, channelId, jobId, screeningAssessmentId } =
        req.body;

      const result = await candidateProctoringService.analyzeLightingQuality({
        imageBase64: image,
        clientId,
        channelId,
        jobId,
        screeningAssessmentId,
      });

      res.status(200).json(result);
    } catch (error) {
      console.error("Error in analyzeLightingQuality:", error);
      next(error);
    }
  }
}

module.exports = CandidateProctoringController;
