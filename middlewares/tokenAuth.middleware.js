const httpClient = require("../utils/httpClient");
const { getNativeDB } = require("../loaders/nativeMongoDB");
const { ObjectId } = require("mongodb");
const { error: logError, info } = require("../utils/logger");

/**
 * Simple Token Authentication Middleware
 * Validates tokens via external auth service and checks system user
 */
const authenticate = async (req, res, next) => {
  try {
    // Extract token from Authorization header
    const authHeader = req.headers.authorization || req.headers.Authorization;
    const token = authHeader?.replace("Bearer ", "").trim();

    if (!token) {
      return res.status(401).json({
        success: false,
        error: "Access token is required",
        code: "MISSING_TOKEN",
      });
    }

    // Validate token with auth service
    const authServiceUrl = process.env.AUTH_SERVICE_URL;
    if (!authServiceUrl) {
      logError("AUTH_SERVICE_URL not configured");
      return res.status(500).json({
        success: false,
        error: "Authentication service not configured",
      });
    }

    const response = await httpClient.post(
      `${authServiceUrl}/auth/auth-user`,
      {},
      {
        headers: {
          Authorization: `Bearer ${token}`,
          "Content-Type": "application/json",
        },
        timeout: 5000,
      }
    );

    // Check if authentication successful
    if (response.status !== 200 || !response.data?.success) {
      return res.status(401).json({
        success: false,
        error: response.data?.message || "Invalid token",
      });
    }

    const userData = response.data.user;
    const userId = userData._id || userData.userId;

    // Check if user is system user
    const { helper } = await getNativeDB();
    const user = await helper.findWithRetry("users", {
      _id: new ObjectId(userId),
      deleted: { $exists: false },
    });

    if (!user) {
      return res.status(403).json({
        success: false,
        error: "User not found",
      });
    }

    // Check system user (adjust based on your user model)
    const isSystemUser =
      user.role === "system" ||
      user.role === "admin" ||
      user.isSystemUser === true ||
      user.isAdmin === true;

    if (!isSystemUser) {
      return res.status(403).json({
        success: false,
        error: "System user privileges required",
      });
    }

    // Attach user to request
    req.authenticatedUser = {
      userId: user._id,
      email: user.email,
      role: user.role,
    };

    next();
  } catch (error) {
    // Handle auth service errors
    if (error.response?.status === 401 || error.response?.status === 403) {
      return res.status(error.response.status).json({
        success: false,
        error: error.response.data?.message || "Authentication failed",
      });
    }

    logError("Token authentication error", {
      error: error.message,
      path: req.path,
    });

    res.status(500).json({
      success: false,
      error: "Authentication service error",
    });
  }
};

module.exports = { authenticate };
