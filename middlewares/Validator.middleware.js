const validate = (schema) => {
  return async (req, res, next) => {
    try {
      const options = {
        abortEarly: true,
        allowUnknown: false,
        stripUnknown: true,
      };

      const queryResult = schema.query
        ? schema.query.validate(req.query, { ...options })
        : { value: {} };
      const bodyResult = schema.body
        ? schema.body.validate(req.body, { ...options })
        : { value: {} };
      const paramsResult = schema.params
        ? schema.params.validate(req.params, { ...options })
        : { value: {} };

      if (queryResult.error || bodyResult.error || paramsResult.error) {
        const errors = {
          ...(queryResult.error && { query: queryResult.error.details }),
          ...(bodyResult.error && { body: bodyResult.error.details }),
          ...(paramsResult.error && { params: paramsResult.error.details }),
        };
        return res.status(400).json({
          status: "error",
          message: "Validation failed",
          errors,
        });
      } else {
        req.query = queryResult.value || {};
        req.body = bodyResult.value || {};
        req.params = paramsResult.value || {};
        next();
      }
    } catch (error) {
      console.error("Validator middleware error:", error.message);
      console.error("Error details:", {
        error: error.message,
        stack: error.stack,
        schema: schema ? "defined" : "undefined",
        requestId: req.id || Date.now().toString(),
        url: req.url,
        method: req.method,
        params: req.params,
        query: req.query,
        body: req.body,
      });
      return res.status(500).json({
        status: "error",
        message: "Internal server error during validation",
        details:
          process.env.NODE_ENV === "development" ? error.message : undefined,
        requestId: req.id || Date.now().toString(),
      });
    }
  };
};

module.exports = { validate };
