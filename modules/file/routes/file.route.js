const express = require("express");
const FileController = require("../controllers/file.controller");

const router = express.Router();
const fileController = new FileController();

router.post("/upload", fileController.uploadToAzure);
router.get("/:fileId", fileController.getAzureSignedFile);
router.delete("/:fileId", fileController.deleteAzureFile);
router.post("/request-s3-upload-url", fileController.requestS3UploadUrl);
module.exports = router;
