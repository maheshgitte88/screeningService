const expressApp = require("./express");
const {
  connectNativeMongoDB,
  getNativeDB,
  closeConnection,
  getConnectionStatus,
  reconnect,
  healthCheck,
} = require("./nativeMongoDB");

module.exports = {
  expressApp,
  connectNativeMongoDB,
  getNativeDB,
  closeConnection,
  getConnectionStatus,
  reconnect,
  healthCheck,
};
