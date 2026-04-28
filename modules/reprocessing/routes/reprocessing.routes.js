const express = require("express");
const router = express.Router();
const reprocessingController = require("../controllers/reprocessing.controller");
const { authenticate } = require("../../../middlewares/tokenAuth.middleware");

// Apply authentication to all routes
router.use(authenticate);

// Get failed questions for a candidate
router.get(
  "/failed-questions/:candidateScreeningId",
  reprocessingController.getFailedQuestions.bind(reprocessingController)
);

// Get reprocessable errors
router.get(
  "/reprocessable",
  reprocessingController.getReprocessableErrors.bind(reprocessingController)
);

// Get failed summaries for a candidate
router.get(
  "/failed-summaries/:candidateScreeningId",
  reprocessingController.getFailedSummaries.bind(reprocessingController)
);

// Reprocess a specific question
router.post(
  "/reprocess/:errorId",
  reprocessingController.reprocessQuestion.bind(reprocessingController)
);

// Bulk reprocess
router.post(
  "/bulk-reprocess",
  reprocessingController.bulkReprocess.bind(reprocessingController)
);

module.exports = router;
