require("dotenv").config();
const AWS = require("aws-sdk");
const { ObjectId } = require("mongodb");
const { getNativeDB } = require("../loaders/nativeMongoDB");
const { v4: uuidv4 } = require("uuid");
const s3PathResolver = require("./s3PathResolver");

const signedUrlExpireSeconds = 60 * 60 * 24;

class FileService {
  constructor() {
    if (!process.env.S3_ACCESS_KEY_ID || !process.env.S3_SECRET_ACCESS_KEY) {
      throw new Error("S3 credentials are not set in environment variables.");
    }
    if (!process.env.S3_BUCKET_NAME) {
      throw new Error("S3 bucket name is not set in environment variables.");
    }
    if (!process.env.S3_REGION) {
      throw new Error("S3 region is not set in environment variables.");
    }
    this.s3 = new AWS.S3({
      accessKeyId: process.env.S3_ACCESS_KEY_ID,
      secretAccessKey: process.env.S3_SECRET_ACCESS_KEY,
      region: process.env.S3_REGION,
      signatureVersion: "v4",
    });
    this.bucketParams = {
      Bucket: process.env.S3_BUCKET_NAME,
    };
    this.fileConfig = {
      preSignedUrlExpiry: signedUrlExpireSeconds,
    };
  }

  /**
   * Service to get presigned URL from requirement
   * @param {Object} options
   * @param {Array} options.requirement - Array of file requirements
   * @param {string} options.module - Module name
   * @param {string} options.userId - User ID
   * @param {string} [options.bucket] - Optional bucket name
   * @param {Object} [options.context] - Optional context for path resolution (clientId, jobId, etc.)
   * @returns {Promise<Array>} Array of file records with presigned URLs
   */
  request({ requirement, module, userId, bucket, context = {} }) {
    return new Promise(async (resolve, reject) => {
      try {
        if (requirement.length === 0) {
          return resolve([]);
        }

        // Resolve S3 path using resolver
        let resolvedPath;
        try {
          // If context is provided, use it; otherwise try to parse from legacy module string
          if (context.clientId) {
            // Determine moduleType from context or infer from module string
            const moduleType =
              context.moduleType || s3PathResolver.inferModuleType(module);
            resolvedPath = s3PathResolver.resolveS3Path({
              ...context,
              moduleType,
              legacyModule: module,
            });
          } else {
            // Fallback: use legacy module string as-is (backward compatibility)
            resolvedPath = module.endsWith("/") ? module : `${module}/`;
            console.warn(
              `S3 path resolution: clientId not provided, using legacy module: ${module}`,
            );
          }
        } catch (error) {
          // If path resolution fails, fallback to legacy behavior
          console.warn(
            `S3 path resolution failed: ${error.message}, falling back to legacy module: ${module}`,
          );
          resolvedPath = module.endsWith("/") ? module : `${module}/`;
        }

        const response = [];
        const keyPrefix = uuidv4();

        await Promise.all(
          requirement.map(async (r, index) => {
            try {
              const key = `${resolvedPath}${keyPrefix}_${index + 1}.${r.extension}`;
              const preSignedPUTURL = this.s3.getSignedUrl("putObject", {
                Bucket: bucket || this.bucketParams.Bucket,
                Key: key,
                ...(!bucket ? { ACL: "public-read" } : {}),
                ContentType: r.mimetype,
                Expires: this.fileConfig.preSignedUrlExpiry,
              });

              const record = await this.store({
                key,
                order: r.order || 0,
                extension: r.extension,
                module: resolvedPath, // Store resolved path as module
                name: r.name,
                userId,
              });

              response.push({
                id: record._id,
                url: preSignedPUTURL,
                key,
                order: r.order || 0,
                name: r.name,
                extension: r.extension || "png",
              });
            } catch (error) {
              console.error("Error processing requirement:", error.message);
            }
          }),
        );

        return resolve(response);
      } catch (error) {
        return reject(error);
      }
    });
  }

  /**
   * Fetch file data from MongoDB and optionally generate a signed URL
   * @param {Object} options
   * @param {string} options.fileId - The file ID to fetch
   * @param {boolean} options.generateURL - Whether to generate a signed URL
   * @param {number} [options.time] - Expiry time in seconds for the URL
   * @returns {Promise<string|null>} - The file URL or null if not found
   */
  async getUrlById({
    fileId,
    generateURL = false,
    time = signedUrlExpireSeconds,
  }) {
    try {
      const { helper } = await getNativeDB();

      // 🚀 OPTIMIZED FIND - Use helper with retry logic and timeout
      const file = await helper.findWithRetry("files", {
        _id: new ObjectId(fileId),
      });

      if (!file) {
        throw new Error("File not found");
      }

      if (generateURL) {
        return this.generateSignedUrl(file.key, time, file.extension);
      }

      return file;
    } catch (error) {
      console.error("Error fetching file or generating URL:", error);
      throw error;
    }
  }

  /**
   * Generate a signed URL for a given S3 key
   * @param {string} key - The S3 key of the file
   * @param {number} time - Expiry time in seconds
   * @param {string} extension - The file extension
   * @returns {string} - The signed URL
   */
  generateSignedUrl(key, time = signedUrlExpireSeconds, extension = "") {
    const params = {
      Bucket: process.env.S3_BUCKET_NAME,
      Key: key,
      Expires: time,
    };

    if (extension) {
      const ext = extension.toLowerCase();
      const extToMime = {
        pdf: "application/pdf",
        png: "image/png",
        jpg: "image/jpeg",
        jpeg: "image/jpeg",
        gif: "image/gif",
        svg: "image/svg+xml",
        webp: "image/webp",
      };
      const contentType = extToMime[ext];
      if (contentType) {
        params.ResponseContentType = contentType;
        params.ResponseContentDisposition = "inline";
      }
    }

    return this.s3.getSignedUrl("getObject", params);
  }

  /**
   * Store file record in MongoDB
   * @param {Object} options
   * @param {string} options.key - S3 key
   * @param {number} options.order - File order
   * @param {string} options.extension - File extension
   * @param {string} options.module - Module name
   * @param {string} options.name - File name
   * @param {string} options.userId - User ID
   * @returns {Promise<Object>} Stored file record
   */
  async store({ key, order, extension, module, name, userId }) {
    try {
      const { helper } = await getNativeDB();

      const fileRecord = {
        key,
        order,
        extension,
        module,
        name,
        userId: new ObjectId(userId),
        createdAt: new Date(),
        updatedAt: new Date(),
      };

      // 🚀 OPTIMIZED INSERT - Use helper with retry logic and timeout
      const result = await helper.insertWithRetry("files", fileRecord);
      return { ...fileRecord, _id: result.insertedId };
    } catch (error) {
      console.error("Error storing file record:", error);
      throw error;
    }
  }
}

module.exports = FileService;
