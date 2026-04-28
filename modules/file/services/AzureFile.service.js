const {
  BlobServiceClient,
  BlobSASPermissions,
  StorageSharedKeyCredential,
} = require("@azure/storage-blob");
const { getNativeDB } = require("../../../loaders/nativeMongoDB");
const { ObjectId } = require("mongodb");
const fs = require("fs");

class AzureFileService {
  constructor() {
    const accountName = process.env.AZURE_STORAGE_ACCOUNT_NAME;
    const accountKey = process.env.AZURE_STORAGE_ACCOUNT_KEY;

    if (!accountName || !accountKey) {
      console.warn(
        "⚠️  AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables are not set. " +
        "Azure Storage functionality will be disabled. Please configure your Azure Storage credentials to enable file uploads."
      );
      this.blobServiceClient = null;
      return;
    }

    if (
      typeof accountName !== "string" ||
      accountName.trim() === "" ||
      typeof accountKey !== "string" ||
      accountKey.trim() === ""
    ) {
      console.warn(
        "⚠️  AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY must be valid non-empty strings. " +
        "Azure Storage functionality will be disabled."
      );
      this.blobServiceClient = null;
      return;
    }

    try {
      const sharedKeyCredential = new StorageSharedKeyCredential(
        accountName,
        accountKey
      );
      this.blobServiceClient = new BlobServiceClient(
        `https://${accountName}.blob.core.windows.net`,
        sharedKeyCredential
      );
      console.log("✅ Azure Storage client initialized successfully");
    } catch (error) {
      console.error(
        `❌ Failed to initialize Azure Storage client: ${error.message}. ` +
        "Please check your AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY format. Azure Storage functionality will be disabled."
      );
      this.blobServiceClient = null;
    }
  }

  async upload({ key, file }) {
    if (!this.blobServiceClient) {
      throw new Error(
        "Azure Storage is not configured. Please set AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables."
      );
    }

    const uploadTimeout = 120000;
    const startTime = Date.now();

    try {
      console.log("Starting optimized Azure upload:", {
        key,
        size: file.length || "unknown (stream)",
        timestamp: new Date().toISOString(),
      });

      const containerClient =
        this.blobServiceClient.getContainerClient("candidate-answers");
      const blockBlobClient = containerClient.getBlockBlobClient(key);

      await Promise.race([
        blockBlobClient.uploadData(file, {
          blockSize: 8 * 1024 * 1024,
          concurrency: 10,
          onProgress: (progress) => {
            const totalSize = file.length || progress.loadedBytes;
            const percentage =
              totalSize > 0
                ? Math.round((progress.loadedBytes / totalSize) * 100)
                : 0;
            if (percentage % 25 === 0) {
              console.log(`Upload progress for ${key}: ${percentage}%`);
            }
          },
        }),
        new Promise((_, reject) => {
          setTimeout(
            () => reject(new Error("Azure blob upload timeout")),
            uploadTimeout
          );
        }),
      ]);

      const { helper } = await getNativeDB();
      const newFile = {
        key,
        name: key,
        extension: key.split(".").pop(),
        size: file.length,
        status: "uploaded",
        createdAt: new Date(),
        updatedAt: new Date(),
      };

      const result = await helper.insertWithRetry("files", newFile);

      const uploadTime = Date.now() - startTime;
      console.log("Azure upload completed successfully:", {
        key,
        fileId: result.insertedId,
        uploadTime: `${uploadTime}ms`,
        size: file.length,
      });

      return result.insertedId;
    } catch (error) {
      const uploadTime = Date.now() - startTime;
      console.error("Error uploading file to Azure:", {
        error: error.message,
        key,
        size: file.length,
        uploadTime: `${uploadTime}ms`,
        stack: error.stack,
      });

      if (error.message.includes("timeout")) {
        throw new Error(
          "Azure upload timeout. Please try again with a smaller file."
        );
      }

      if (
        error.message.includes("network") ||
        error.message.includes("connection")
      ) {
        throw new Error(
          "Network error during Azure upload. Please check your connection."
        );
      }

      if (
        error.message.includes("authentication") ||
        error.message.includes("authorization")
      ) {
        throw new Error(
          "Azure authentication error. Please check your credentials."
        );
      }

      throw new Error(`Azure upload failed: ${error.message}`);
    }
  }

  async uploadFromBuffer({ key, buffer, metadata }) {
    if (!this.blobServiceClient) {
      throw new Error(
        "Azure Storage is not configured. Please set AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables."
      );
    }

    const startTime = Date.now();

    try {
      console.log("Starting buffer-based Azure upload:", {
        key,
        size: buffer.length,
        timestamp: new Date().toISOString(),
      });

      const containerClient =
        this.blobServiceClient.getContainerClient("candidate-answers");
      const blockBlobClient = containerClient.getBlockBlobClient(key);

      await blockBlobClient.uploadData(buffer, {
        blockSize: 8 * 1024 * 1024,
        concurrency: 10,
      });

      const uploadTime = Date.now() - startTime;
      console.log("Buffer upload completed successfully:", {
        key,
        uploadTime: `${uploadTime}ms`,
        size: buffer.length,
      });

      return key;
    } catch (error) {
      const uploadTime = Date.now() - startTime;
      console.error("Error in buffer upload:", {
        error: error.message,
        key,
        size: buffer.length,
        uploadTime: `${uploadTime}ms`,
      });
      throw error;
    }
  }

  async uploadFromPath({ key, filePath, originalSize }) {
    if (!this.blobServiceClient) {
      throw new Error(
        "Azure Storage is not configured. Please set AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables."
      );
    }

    const uploadTimeout = 120000;
    const startTime = Date.now();

    try {
      const stats = fs.statSync(filePath);
      const fileSize = originalSize || stats.size;

      console.log("Starting memory-efficient Azure upload from file:", {
        key,
        filePath,
        size: fileSize,
        timestamp: new Date().toISOString(),
      });

      const containerClient =
        this.blobServiceClient.getContainerClient("candidate-answers");
      const blockBlobClient = containerClient.getBlockBlobClient(key);

      const fileStream = fs.createReadStream(filePath);

      await Promise.race([
        blockBlobClient.uploadStream(fileStream, {
          bufferSize: 4 * 1024 * 1024,
          maxBuffers: 5,
          onProgress: (progress) => {
            const percentage = Math.round(
              (progress.loadedBytes / fileSize) * 100
            );
            if (percentage % 25 === 0) {
              console.log(`Upload progress for ${key}: ${percentage}%`);
            }
          },
        }),
        new Promise((_, reject) => {
          setTimeout(
            () => reject(new Error("Azure blob upload timeout")),
            uploadTimeout
          );
        }),
      ]);

      const { helper } = await getNativeDB();
      const newFile = {
        key,
        name: key,
        extension: key.split(".").pop(),
        size: fileSize,
        status: "uploaded",
        createdAt: new Date(),
        updatedAt: new Date(),
      };

      const result = await helper.insertWithRetry("files", newFile);

      const uploadTime = Date.now() - startTime;
      console.log("Memory-efficient Azure upload completed successfully:", {
        key,
        fileId: result.insertedId,
        uploadTime: `${uploadTime}ms`,
        size: fileSize,
      });

      return result.insertedId;
    } catch (error) {
      const uploadTime = Date.now() - startTime;
      console.error("Error uploading file from path to Azure:", {
        error: error.message,
        key,
        filePath,
        uploadTime: `${uploadTime}ms`,
        stack: error.stack,
      });

      if (error.message.includes("timeout")) {
        throw new Error(
          "Azure upload timeout. Please try again with a smaller file."
        );
      }

      if (
        error.message.includes("network") ||
        error.message.includes("connection")
      ) {
        throw new Error(
          "Network error during Azure upload. Please check your connection."
        );
      }

      throw new Error("Failed to upload file to Azure Storage.");
    }
  }

  async generateURL({ key, time = 3600 }) {
    if (!this.blobServiceClient) {
      throw new Error(
        "Azure Storage is not configured. Please set AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables."
      );
    }

    try {
      const containerClient =
        this.blobServiceClient.getContainerClient("videos");
      const blockBlobClient = containerClient.getBlockBlobClient(key);

      const expiresOn = new Date(Date.now() + time * 1000);
      const url = await blockBlobClient.generateSasUrl({
        permissions: BlobSASPermissions.parse("r"),
        expiresOn,
      });

      return url;
    } catch (error) {
      console.error("Error generating URL:", error.message);
      throw new Error("Error generating URL");
    }
  }

  async generateUploadUrl({
    key,
    time = 3600,
    containerName = "candidate-answers",
    context = null,
  }) {
    if (!this.blobServiceClient) {
      throw new Error(
        "Azure Storage is not configured. Please set AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables."
      );
    }

    try {
      // Key should already be structured if context was provided in service layer
      // This method accepts context for potential future use but key is expected to be final
      const finalKey = key;

      const containerClient =
        this.blobServiceClient.getContainerClient(containerName);
      const blockBlobClient = containerClient.getBlockBlobClient(finalKey);

      const expiresOn = new Date(Date.now() + time * 1000);
      const uploadUrl = await blockBlobClient.generateSasUrl({
        permissions: BlobSASPermissions.parse("racw"),
        expiresOn,
      });

      return {
        uploadUrl,
        blobUrl: blockBlobClient.url,
        containerName,
        blobName: finalKey,
        expiresAt: expiresOn.toISOString(),
      };
    } catch (error) {
      console.error("Error generating upload URL:", error.message);
      throw new Error("Error generating upload URL");
    }
  }

  async generateAuthenticatedReadUrl({
    key,
    time = 3600,
    containerName = "candidate-answers",
  }) {
    if (!this.blobServiceClient) {
      throw new Error(
        "Azure Storage is not configured. Please set AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables."
      );
    }

    try {
      const containerClient =
        this.blobServiceClient.getContainerClient(containerName);
      const blockBlobClient = containerClient.getBlockBlobClient(key);

      const exists = await blockBlobClient.exists();
      if (!exists) {
        throw new Error(`File not found in Azure storage: ${key}`);
      }

      const expiresOn = new Date(Date.now() + time * 1000);
      const authenticatedUrl = await blockBlobClient.generateSasUrl({
        permissions: BlobSASPermissions.parse("r"),
        expiresOn,
      });

      return {
        authenticatedUrl,
        blobUrl: blockBlobClient.url,
        containerName,
        blobName: key,
        expiresAt: expiresOn.toISOString(),
        validFor: time,
      };
    } catch (error) {
      console.error("Error generating authenticated read URL:", error.message);
      throw new Error(
        `Error generating authenticated read URL: ${error.message}`
      );
    }
  }

  async verifyFileUpload({ key }) {
    if (!this.blobServiceClient) {
      throw new Error(
        "Azure Storage is not configured. Please set AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables."
      );
    }

    try {
      const containerClient =
        this.blobServiceClient.getContainerClient("candidate-answers");
      const blockBlobClient = containerClient.getBlockBlobClient(key);

      const exists = await blockBlobClient.exists();
      if (!exists) {
        return { exists: false, size: 0 };
      }

      const properties = await blockBlobClient.getProperties();
      return {
        exists: true,
        size: properties.contentLength,
        lastModified: properties.lastModified,
        contentType: properties.contentType,
        etag: properties.etag,
      };
    } catch (error) {
      console.error("Error verifying file upload:", error.message);
      return { exists: false, size: 0, error: error.message };
    }
  }

  async deleteFile({ key }) {
    if (!this.blobServiceClient) {
      throw new Error(
        "Azure Storage is not configured. Please set AZURE_STORAGE_ACCOUNT_NAME and AZURE_STORAGE_ACCOUNT_KEY environment variables."
      );
    }

    try {
      const { helper } = await getNativeDB();

      return await helper.withTransaction(async (session) => {
        const containerClient =
          this.blobServiceClient.getContainerClient("candidate-answers");
        const blockBlobClient = containerClient.getBlockBlobClient(key);

        await blockBlobClient.delete();

        const result = await helper.deleteWithRetry(
          "files",
          { key },
          { session }
        );

        return result.deletedCount > 0;
      });
    } catch (error) {
      console.error("Error deleting file:", error.message);
      throw new Error("Error deleting file");
    }
  }

  async getById({ fileId, generateURL = false, time = 3600 }) {
    try {
      const { helper } = await getNativeDB();

      const file = await helper.findWithRetry("files", {
        _id: new ObjectId(fileId),
      });

      if (!file) throw new Error("File not found");

      if (generateURL) {
        file.url = await this.generateURL({ key: file.key, time });
      }
      return file;
    } catch (error) {
      console.error("Error fetching file:", error.message);
      throw new Error(`Error fetching file`);
    }
  }
}

let azureFileServiceInstance = null;

function getAzureFileService() {
  if (!azureFileServiceInstance) {
    azureFileServiceInstance = new AzureFileService();
  }
  return azureFileServiceInstance;
}

module.exports = { AzureFileService, getAzureFileService };
