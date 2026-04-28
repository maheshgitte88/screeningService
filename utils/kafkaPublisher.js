/**
 * Kafka Publisher for Screening Service
 * Publishes analysis requests to Kafka for processing by response-analysis-service
 *
 * @module KafkaPublisher
 * @version 2.0.0 - Kafka-only (BullMQ removed)
 */

const { system } = require("./logger");

// Kafka producer (lazy loaded)
let kafkaProducer = null;

/**
 * Initialize Kafka producer
 */
const initializeKafkaPublisher = async () => {
  system("Kafka Publisher: Initializing");
  const { initializeKafka } = require("./kafkaClient");
  await initializeKafka();
  kafkaProducer = require("./kafkaProducer");
  system("Kafka Publisher: Ready");
};

/**
 * Ensure Kafka producer is ready
 */
const ensureKafkaReady = async () => {
  if (!kafkaProducer) {
    await initializeKafkaPublisher();
  }
};

/**
 * Add media analysis job (video/audio from URL)
 */
const addMediaAnalysisJob = async (data) => {
  await ensureKafkaReady();
  return kafkaProducer.publishMediaAnalysisRequest(data);
};

/**
 * Add subjective analysis job
 */
const addSubjectiveAnalysisJob = async (data) => {
  await ensureKafkaReady();
  return kafkaProducer.publishSubjectiveAnalysisRequest(data);
};

/**
 * Add programming analysis job
 */
const addProgrammingAnalysisJob = async (data) => {
  await ensureKafkaReady();
  return kafkaProducer.publishProgrammingAnalysisRequest(data);
};

/**
 * Add screening summary job
 */
const addScreeningSummaryJob = async (data) => {
  await ensureKafkaReady();
  return kafkaProducer.publishSummaryRequest(data);
};

module.exports = {
  initializeKafkaPublisher,
  addMediaAnalysisJob,
  addSubjectiveAnalysisJob,
  addProgrammingAnalysisJob,
  addScreeningSummaryJob,
};
