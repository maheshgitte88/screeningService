const axios = require("axios");

/**
 * Credit Service API Client
 * Simplified version using direct axios calls to match project patterns
 */
class CreditServiceApi {
  /**
   * Deduct credits for unit-based usage (invites, code execution, etc.)
   * @param {Object} params
   * @param {string} params.clientId - Client ID
   * @param {string} params.itemKey - Service key (e.g., 'SCREENING_CODE_EXECUTION')
   * @param {number} params.units - Number of units to deduct
   * @param {string} params.referenceId - Unique reference ID for idempotency
   * @returns {Promise<Object>} Deduction result
   */
  static async deductUnitUsage(reqBody) {
    try {
      const CREDIT_SERVICE_URL = process.env.CREDIT_SERVICE_URL;
      const response = await axios.post(
        `${CREDIT_SERVICE_URL}/credits/transaction/unit-usage`,
        reqBody,
        {
          headers: { "x-service-key": process.env.CREDIT_SERVICE_KEY },
          timeout: 5000,
        },
      );
      return response.data;
    } catch (error) {
      this._handleError(error, "deductUnitUsage");
    }
  }

  static async deductAiUsage(reqBody) {
    try {
      const baseUrl = process.env.CREDIT_SERVICE_URL;
      const response = await axios.post(
        `${baseUrl}/credits/transaction/ai-usage`,
        reqBody,
        {
          headers: { "x-service-key": process.env.CREDIT_SERVICE_KEY },
        },
      );
      console.log(`✅ Credit deduction SUCCESS:`, response.data);
      return response.data;
    } catch (error) {
      console.error(
        `❌ Credit deduction FAILED: `,
        error.response?.data || error.message,
      );
      if (error.response) {
        const status = error.response.status;
        const data = error.response.data;

        if (status === 402) {
          throw new Error("INSUFFICIENT_FUNDS");
        }
        if (status === 409) {
          return data; // Already processed
        }
        console.error(
          "❌ Credit service error:",
          data.message || "Unknown error",
        );
      } else if (error.request) {
        console.error("❌ Credit service unreachable");
      } else {
        console.error("❌ Error:", error.message);
      }
      return null; // Non-blocking
    }
  }

  /**
   * Get wallet balance for a client
   * @param {string} clientId
   * @returns {Promise<number|null>} Balance amount, or null if unavailable
   */
  static async getBalance(clientId) {
    try {
      const baseUrl = process.env.CREDIT_SERVICE_URL;
      const response = await axios.get(
        `${baseUrl}/credits/wallet/${clientId}/balance`,
        {
          headers: { "x-service-key": process.env.CREDIT_SERVICE_KEY },
          timeout: 5000,
        },
      );
      const data = response.data;
      const balance =
        data.balance !== undefined
          ? parseFloat(data.balance)
          : data.data?.balance !== undefined
            ? parseFloat(data.data.balance)
            : null;
      return balance;
    } catch (error) {
      console.error(
        `❌ Failed to fetch balance for client ${clientId}:`,
        error.message,
      );
      return null;
    }
  }

  /**
   * Consume a credit hold
   * @param {string} holdId
   * @returns {Promise<Object>} Consumption result
   */
  static async consumeHold(holdId) {
    try {
      const baseUrl = process.env.CREDIT_SERVICE_URL;
      const response = await axios.post(
        `${baseUrl}/credits/consume-hold/${holdId}`,
        {},
        {
          headers: { "x-service-key": process.env.CREDIT_SERVICE_KEY },
          timeout: 5000,
        },
      );
      return response.data;
    } catch (error) {
      if (error.response && error.response.status === 404) {
        const errorData = error.response.data || {};
        const message =
          errorData.message || "Credit hold not found or already consumed.";
        const customError = new Error(`CreditService Error: ${message}`);
        customError.statusCode = 404;
        customError.code = "ACTIVE_HOLD_NOT_FOUND";
        console.error(`❌ Failed to consume credit hold ${holdId}:`, message);
        throw customError;
      }

      console.error(
        `❌ Failed to consume credit hold ${holdId}:`,
        error.message,
      );
      this._handleError(error, "consumeHold");
    }
  }

  /**
   * Standard error handler for Credit Service calls
   */
  static _handleError(error, methodName) {
    const errorData = error.response?.data || {};
    const statusCode = error.response?.status;

    const customError = new Error(errorData.message || error.message);
    customError.code = errorData.code || "CREDIT_SERVICE_ERROR";
    customError.statusCode = statusCode;
    customError.details = errorData;

    console.error(`[CreditService] ${methodName} Failed:`, {
      status: statusCode,
      message: customError.message,
    });

    throw customError;
  }
}

module.exports = CreditServiceApi;
