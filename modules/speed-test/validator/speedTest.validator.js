const Joi = require("joi");

const uploadTest = {
  // No body/params/query validation needed as file is in multipart/form-data
  // File validation is handled by multer middleware
  // Empty schemas allow the validator middleware to pass through
};

module.exports = {
  uploadTest,
};

