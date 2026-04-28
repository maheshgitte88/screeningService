require("dotenv").config();
const { MongoClient } = require("mongodb");
const { system, error, warn, db, dev } = require("../utils/logger");

let client = null;
let nativeDb = null;
let isConnected = false;

// MongoDB Helper Class for Common Operations
class MongoDBHelper {
  constructor(db) {
    this.db = db;
  }

  // 🚀 HELPER: Get multiple collections efficiently
  getCollections(collectionNames) {
    return collectionNames.reduce((acc, name) => {
      acc[name] = this.db.collection(name);
      return acc;
    }, {});
  }

  // 🚀 HELPER: Standard aggregation with error handling and retry
  async aggregateWithRetry(collectionName, pipeline, options = {}) {
    let retries = 3;
    // Variable timeout based on operation complexity
    const baseTimeout = options.complexQuery ? 60000 : 30000; // 60s for complex queries
    const batchSize = options.complexQuery ? 500 : 1000; // Smaller batch for complex queries

    while (retries > 0) {
      try {
        const collection = this.db.collection(collectionName);
        const cursor = collection.aggregate(pipeline, {
          allowDiskUse: true,
          cursor: { batchSize },
          maxTimeMS: baseTimeout,
          ...options,
        });

        // Return cursor for streaming if streamMode is enabled
        if (options.streamMode) {
          return cursor;
        }

        // For backwards compatibility, return array but with size limit
        const results = [];
        const maxResults = options.maxResults || 1000; // Default limit
        let count = 0;

        for await (const doc of cursor) {
          if (count >= maxResults) {
            warn(
              `Aggregation result limited to ${maxResults} documents for ${collectionName}`
            );
            break;
          }
          results.push(doc);
          count++;
        }

        return results;
      } catch (err) {
        retries--;
        if (retries === 0) {
          error(`Failed aggregation on ${collectionName} after 3 attempts`, {
            error: err.message,
            collection: collectionName,
            timeout: baseTimeout,
            complexQuery: options.complexQuery || false,
          });
          throw err;
        }
        dev(
          `Retrying aggregation on ${collectionName}. Retries left: ${retries}`
        );
        // Increased delay between retries for complex queries
        await new Promise((resolve) =>
          setTimeout(resolve, options.complexQuery ? 2000 : 1000)
        );
      }
    }
    // This should never be reached, but adding as a safety net
    throw new Error(
      `Aggregation failed on ${collectionName} - retry loop exited unexpectedly`
    );
  }

  // 🚀 HELPER: Bulk operations with retry
  async bulkWrite(collectionName, operations, options = {}) {
    let retries = 2;
    // Variable timeout based on operation complexity
    const baseTimeout = options.complexQuery ? 45000 : 30000; // 45s for complex queries

    while (retries > 0) {
      try {
        const collection = this.db.collection(collectionName);
        return await collection.bulkWrite(operations, {
          ordered: false,
          maxTimeMS: baseTimeout,
          ...options,
        });
      } catch (err) {
        retries--;
        if (retries === 0) {
          error(`Bulk write failed on ${collectionName} after 2 attempts`, {
            error: err.message,
            collection: collectionName,
            operationCount: operations.length,
            timeout: baseTimeout,
            complexQuery: options.complexQuery || false,
          });
          throw err;
        }
        dev(
          `Retrying bulk write on ${collectionName}. Retries left: ${retries}`
        );
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    // This should never be reached, but adding as a safety net
    throw new Error(
      `Bulk write failed on ${collectionName} - retry loop exited unexpectedly`
    );
  }

  // 🚀 HELPER: Transaction support (only works on replica sets or sharded clusters)
  async withTransaction(callback) {
    // Check if transactions are supported
    try {
      // Try to get server info to check if we're on a replica set or sharded cluster
      const serverInfo = await this.db.admin().isMaster();

      // If not a replica set or sharded cluster, execute callback without transaction
      if (!serverInfo.setName && serverInfo.msg !== "isdbgrid") {
        console.warn(
          "⚠️  Transactions not supported on standalone MongoDB. Executing without transaction."
        );
        // Create a mock session object that can be safely ignored
        const mockSession = {
          inTransaction: () => false,
          endSession: () => Promise.resolve(),
        };
        return await callback(mockSession);
      }

      const session = client.startSession();
      try {
        return await session.withTransaction(callback, {
          readConcern: { level: "majority" },
          writeConcern: { w: "majority" },
          readPreference: "primary",
        });
      } finally {
        await session.endSession();
      }
    } catch (error) {
      console.warn(
        "⚠️  Transaction failed, executing without transaction:",
        error.message
      );
      // Create a mock session object that can be safely ignored
      const mockSession = {
        inTransaction: () => false,
        endSession: () => Promise.resolve(),
      };
      return await callback(mockSession);
    }
  }

  // 🚀 HELPER: Find with retry and timeout
  async findWithRetry(collectionName, query, options = {}) {
    let retries = 2;
    // Variable timeout based on operation complexity
    const baseTimeout = options.complexQuery ? 45000 : 30000; // 45s for complex queries

    while (retries > 0) {
      try {
        const collection = this.db.collection(collectionName);
        return await collection.findOne(query, {
          maxTimeMS: baseTimeout,
          ...options,
        });
      } catch (err) {
        retries--;
        if (retries === 0) {
          error(`Find operation failed on ${collectionName} after 2 attempts`, {
            error: err.message,
            collection: collectionName,
            timeout: baseTimeout,
            complexQuery: options.complexQuery || false,
          });
          throw err;
        }
        dev(`Retrying find on ${collectionName}. Retries left: ${retries}`);
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    // This should never be reached, but adding as a safety net
    throw new Error(
      `Find operation failed on ${collectionName} - retry loop exited unexpectedly`
    );
  }

  // 🚀 HELPER: Find many with retry
  async findManyWithRetry(collectionName, query, options = {}) {
    let retries = 2;
    const baseTimeout = options.complexQuery ? 45000 : 30000;

    while (retries > 0) {
      try {
        const collection = this.db.collection(collectionName);
        const cursor = collection.find(query, {
          maxTimeMS: baseTimeout,
          ...options,
        });

        // Apply limit if specified
        if (options.limit) {
          cursor.limit(options.limit);
        }

        return await cursor.toArray();
      } catch (err) {
        retries--;
        if (retries === 0) {
          error(
            `Find many operation failed on ${collectionName} after 2 attempts`,
            {
              error: err.message,
              collection: collectionName,
              timeout: baseTimeout,
              complexQuery: options.complexQuery || false,
            }
          );
          throw err;
        }
        dev(
          `Retrying find many on ${collectionName}. Retries left: ${retries}`
        );
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    throw new Error(
      `Find many operation failed on ${collectionName} - retry loop exited unexpectedly`
    );
  }

  // 🚀 HELPER: Update with retry
  async updateWithRetry(collectionName, filter, update, options = {}) {
    let retries = 2;
    // Variable timeout based on operation complexity
    const baseTimeout = options.complexQuery ? 45000 : 30000; // 45s for complex queries

    while (retries > 0) {
      try {
        const collection = this.db.collection(collectionName);
        return await collection.updateOne(filter, update, {
          maxTimeMS: baseTimeout,
          ...options,
        });
      } catch (err) {
        retries--;
        if (retries === 0) {
          error(
            `Update operation failed on ${collectionName} after 2 attempts`,
            {
              error: err.message,
              collection: collectionName,
              timeout: baseTimeout,
              complexQuery: options.complexQuery || false,
            }
          );
          throw err;
        }
        dev(`Retrying update on ${collectionName}. Retries left: ${retries}`);
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    // This should never be reached, but adding as a safety net
    throw new Error(
      `Update operation failed on ${collectionName} - retry loop exited unexpectedly`
    );
  }

  // 🚀 HELPER: Insert with retry
  async insertWithRetry(collectionName, document, options = {}) {
    let retries = 2;
    // Variable timeout based on operation complexity
    const baseTimeout = options.complexQuery ? 45000 : 30000; // 45s for complex queries

    while (retries > 0) {
      try {
        const collection = this.db.collection(collectionName);

        // Filter out mock sessions or null sessions
        const cleanOptions = { ...options };
        if (
          cleanOptions.session &&
          (!cleanOptions.session.inTransaction ||
            cleanOptions.session.inTransaction() === false)
        ) {
          delete cleanOptions.session;
        }

        return await collection.insertOne(document, {
          maxTimeMS: baseTimeout,
          ...cleanOptions,
        });
      } catch (err) {
        retries--;
        if (retries === 0) {
          error(
            `Insert operation failed on ${collectionName} after 2 attempts`,
            {
              error: err.message,
              collection: collectionName,
              timeout: baseTimeout,
              complexQuery: options.complexQuery || false,
            }
          );
          throw err;
        }
        dev(`Retrying insert on ${collectionName}. Retries left: ${retries}`);
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    // This should never be reached, but adding as a safety net
    throw new Error(
      `Insert operation failed on ${collectionName} - retry loop exited unexpectedly`
    );
  }

  // 🚀 HELPER: Delete with retry
  async deleteWithRetry(collectionName, filter, options = {}) {
    let retries = 2;
    while (retries > 0) {
      try {
        const collection = this.db.collection(collectionName);

        // Filter out mock sessions or null sessions
        const cleanOptions = { ...options };
        if (
          cleanOptions.session &&
          (!cleanOptions.session.inTransaction ||
            cleanOptions.session.inTransaction() === false)
        ) {
          delete cleanOptions.session;
        }

        return await collection.deleteOne(filter, {
          maxTimeMS: 30000,
          ...cleanOptions,
        });
      } catch (err) {
        retries--;
        if (retries === 0) throw err;
        dev(`Retrying delete on ${collectionName}. Retries left: ${retries}`);
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    // This should never be reached, but adding as a safety net
    throw new Error(
      `Delete operation failed on ${collectionName} - retry loop exited unexpectedly`
    );
  }

  // 🚀 HELPER: Insert many with retry
  async insertManyWithRetry(collectionName, documents, options = {}) {
    let retries = 2;
    // Variable timeout based on operation complexity
    const baseTimeout = options.complexQuery ? 45000 : 30000; // 45s for complex queries

    while (retries > 0) {
      try {
        const collection = this.db.collection(collectionName);

        // Filter out mock sessions or null sessions
        const cleanOptions = { ...options };
        if (
          cleanOptions.session &&
          (!cleanOptions.session.inTransaction ||
            cleanOptions.session.inTransaction() === false)
        ) {
          delete cleanOptions.session;
        }

        return await collection.insertMany(documents, {
          maxTimeMS: baseTimeout,
          ordered: false, // Allow partial success
          ...cleanOptions,
        });
      } catch (err) {
        retries--;
        if (retries === 0) {
          error(`Insert many failed on ${collectionName} after 2 attempts`, {
            error: err.message,
            collection: collectionName,
            documentCount: documents.length,
            timeout: baseTimeout,
            complexQuery: options.complexQuery || false,
          });
          throw err;
        }
        dev(
          `Retrying insertMany on ${collectionName}. Retries left: ${retries}`
        );
        await new Promise((resolve) => setTimeout(resolve, 500));
      }
    }
    // This should never be reached, but adding as a safety net
    throw new Error(
      `Insert many operation failed on ${collectionName} - retry loop exited unexpectedly`
    );
  }
}

// Connection event handlers
const setupConnectionHandlers = (client) => {
  client.on("connectionPoolCreated", () => {
    dev("MongoDB connection pool created");
  });

  client.on("connectionPoolReady", () => {
    system("MongoDB connection pool ready");
    isConnected = true;
  });

  client.on("connectionPoolClosed", () => {
    system("MongoDB connection pool closed");
    isConnected = false;
  });

  client.on("connectionCreated", (event) => {
    dev(`New MongoDB connection created (ID: ${event.connectionId})`);
  });

  client.on("connectionClosed", (event) => {
    dev(`MongoDB connection closed (ID: ${event.connectionId})`);
  });

  client.on("connectionCheckOutStarted", () => {
    dev("Connection checkout started");
  });

  client.on("connectionCheckedOut", () => {
    dev("Connection checked out from pool");
  });

  client.on("connectionCheckedIn", () => {
    dev("Connection checked back into pool");
  });

  // Error handling
  client.on("error", (err) => {
    error("MongoDB client error", { error: err.message });
    isConnected = false;
  });

  client.on("serverHeartbeatFailed", (event) => {
    error("MongoDB heartbeat failed", { error: event.failure?.message });
  });
};

const connectNativeMongoDB = async () => {
  try {
    // Prevent multiple connections
    if (client && isConnected) {
      dev("Using existing MongoDB connection");
      return nativeDb;
    }

    system("Attempting native MongoDB connection with optimized pooling...");

    const mongoURI = process.env.MONGODB_URI;
    const databaseName = process.env.DB_NAME;
    dev(`Connecting to: ${mongoURI}`);

    // Basic connection options
    const connectionOptions = {
      maxPoolSize: parseInt(process.env.MONGODB_MAX_POOL_SIZE) || 50,
      minPoolSize: parseInt(process.env.MONGODB_MIN_POOL_SIZE) || 5,
      maxIdleTimeMS: 300000, // 5 minutes
      serverSelectionTimeoutMS: 5000,
      socketTimeoutMS: 45000,
      connectTimeoutMS: 10000,
      retryWrites: true,
      retryReads: true,
    };

    client = new MongoClient(mongoURI, connectionOptions);

    // Setup connection monitoring
    setupConnectionHandlers(client);

    await client.connect();

    system(`Native MongoDB connected to database: ${databaseName}`);
    dev("Connection Pool Settings", {
      maxPoolSize: connectionOptions.maxPoolSize,
      minPoolSize: connectionOptions.minPoolSize,
      connectTimeout: `${connectionOptions.connectTimeoutMS}ms`,
      socketTimeout: `${connectionOptions.socketTimeoutMS}ms`,
      maxIdleTime: `${connectionOptions.maxIdleTimeMS}ms`,
    });

    nativeDb = client.db(databaseName);
    isConnected = true;

    // Start connection health monitoring
    monitorConnectionHealth();

    return nativeDb;
  } catch (err) {
    error("Failed to connect to native MongoDB", {
      error: err.message,
    });
    isConnected = false;
    throw err;
  }
};

const getNativeDB = () => {
  if (!nativeDb || !isConnected) {
    throw new Error(
      "Native MongoDB not initialized or disconnected. Call connectNativeMongoDB() first."
    );
  }
  return {
    db: nativeDb,
    helper: new MongoDBHelper(nativeDb),
    // Direct access for complex operations
    collection: (name) => nativeDb.collection(name),
    client: client,
  };
};

// 🛑 GRACEFUL SHUTDOWN FUNCTION
const closeConnection = async () => {
  try {
    if (client) {
      system("Closing MongoDB connection...");
      // Stop connection health monitoring
      stopConnectionMonitoring();
      await client.close();
      system("MongoDB connection closed gracefully");
      client = null;
      nativeDb = null;
      isConnected = false;
    }
  } catch (err) {
    error("Error closing MongoDB connection", { error: err.message });
    throw err;
  }
};

// 📊 CONNECTION STATUS CHECKER
const getConnectionStatus = () => {
  return {
    isConnected,
    hasClient: !!client,
    hasDatabase: !!nativeDb,
    connectionPoolStats: client
      ? {
          maxPoolSize: client.options.maxPoolSize,
          minPoolSize: client.options.minPoolSize,
        }
      : null,
  };
};

// 🔄 RECONNECTION FUNCTION
const reconnect = async () => {
  try {
    system("Attempting to reconnect to MongoDB...");
    await closeConnection();
    await connectNativeMongoDB();
    system("MongoDB reconnection successful");
  } catch (err) {
    error("MongoDB reconnection failed", { error: err.message });
    throw err;
  }
};

// 🔍 HEALTH CHECK FUNCTION
const healthCheck = async () => {
  try {
    if (!client || !isConnected) {
      return { status: "disconnected", message: "No connection available" };
    }

    const adminDb = client.db().admin();
    const result = await adminDb.ping();

    return {
      status: "healthy",
      message: "MongoDB connection is healthy",
      ping: result,
      connectionStatus: getConnectionStatus(),
    };
  } catch (err) {
    return {
      status: "unhealthy",
      message: err.message,
      connectionStatus: getConnectionStatus(),
    };
  }
};

// 🚀 CONNECTION HEALTH MONITORING
let healthMonitoringInterval = null;

const monitorConnectionHealth = () => {
  if (healthMonitoringInterval) {
    clearInterval(healthMonitoringInterval);
  }

  healthMonitoringInterval = setInterval(async () => {
    if (client && isConnected) {
      try {
        const adminDb = client.db().admin();
        const serverStatus = await adminDb.serverStatus();
        const connections = serverStatus.connections;

        // Check connection pool utilization
        if (connections.current > connections.available * 0.8) {
          warn("Connection pool utilization high", {
            current: connections.current,
            available: connections.available,
            utilization: `${(
              (connections.current / connections.available) *
              100
            ).toFixed(2)}%`,
            maxPoolSize: client.options.maxPoolSize,
          });
        }

        // Log connection stats for monitoring
        dev("Connection pool stats", {
          current: connections.current,
          available: connections.available,
          totalCreated: connections.totalCreated,
          utilization: `${(
            (connections.current / connections.available) *
            100
          ).toFixed(2)}%`,
        });
      } catch (err) {
        error("Connection health check failed", { error: err.message });
      }
    }
  }, 30000); // Check every 30 seconds
};

const stopConnectionMonitoring = () => {
  if (healthMonitoringInterval) {
    clearInterval(healthMonitoringInterval);
    healthMonitoringInterval = null;
  }
};

// Handle process termination
process.on("SIGINT", async () => {
  try {
    await closeConnection();
    system("MongoDB connection closed through app termination (SIGINT)");
    process.exit(0);
  } catch (err) {
    error("Error during MongoDB disconnection", {
      signal: "SIGINT",
      error: err.message,
    });
    process.exit(1);
  }
});

process.on("SIGTERM", async () => {
  try {
    await closeConnection();
    system("MongoDB connection closed through app termination (SIGTERM)");
    process.exit(0);
  } catch (err) {
    error("Error during MongoDB disconnection", {
      signal: "SIGTERM",
      error: err.message,
    });
    process.exit(1);
  }
});

module.exports = {
  connectNativeMongoDB,
  getNativeDB,
  closeConnection,
  getConnectionStatus,
  reconnect,
  healthCheck,
  monitorConnectionHealth,
  stopConnectionMonitoring,
};
