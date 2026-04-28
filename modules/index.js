const express = require("express");
const candidateScreening = require("./candidateScreening");
const file = require("./file");
const reprocessing = require("./reprocessing");
const speedTest = require("./speed-test");

// Create main router
const router = express.Router();

// Add module routes
router.use("/candidateScreening", candidateScreening.route);
router.use("/file", file.route);
router.use("/reprocessing", reprocessing.route);
router.use("/speed-test", speedTest.route);

module.exports = router;
