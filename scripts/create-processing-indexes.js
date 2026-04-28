#!/usr/bin/env node

/**
 * MongoDB Index Creation Script for Question Processing Tracking
 *
 * This script creates the necessary indexes for efficient completion checking
 * in the question processing tracking system.
 *
 * Run with: node scripts/create-processing-indexes.js
 */

const { MongoClient } = require("mongodb");

async function createIndexes() {
  const client = new MongoClient(
    process.env.MONGODB_URI || "mongodb://localhost:27017/hirecorrecto"
  );

  try {
    await client.connect();
    console.log("Connected to MongoDB");

    const db = client.db();
    const collection = db.collection("candidatescreeningresults");

    console.log("Creating indexes for question processing tracking...");

    // Index 1: Primary candidate lookup
    await collection.createIndex(
      { candidateScreeningId: 1 },
      {
        name: "candidateScreeningId_1",
        background: true,
      }
    );
    console.log("✓ Created index: candidateScreeningId_1");

    // Index 2: Timeout safety net queries
    await collection.createIndex(
      { submittedOn: 1, summaryTriggered: 1 },
      {
        name: "submittedOn_summaryTriggered_1",
        background: true,
      }
    );
    console.log("✓ Created index: submittedOn_summaryTriggered_1");

    // Index 3: Reverse lookup for safety net
    await collection.createIndex(
      { summaryTriggered: 1, submittedOn: 1 },
      {
        name: "summaryTriggered_submittedOn_1",
        background: true,
      }
    );
    console.log("✓ Created index: summaryTriggered_submittedOn_1");

    // Index 4: Processing completion queries
    await collection.createIndex(
      {
        summaryTriggered: 1,
        totalQuestionsToProcess: 1,
      },
      {
        name: "summaryTriggered_totalQuestions_1",
        background: true,
      }
    );
    console.log("✓ Created index: summaryTriggered_totalQuestions_1");

    // Index 5: Processing status monitoring
    await collection.createIndex(
      {
        processingStartedAt: 1,
        summaryTriggered: 1,
      },
      {
        name: "processingStarted_summaryTriggered_1",
        background: true,
      }
    );
    console.log("✓ Created index: processingStarted_summaryTriggered_1");

    console.log("\n🎉 All indexes created successfully!");
    console.log("\nIndex Summary:");
    console.log("- candidateScreeningId_1: Fast candidate lookups");
    console.log("- submittedOn_summaryTriggered_1: Timeout safety net queries");
    console.log("- summaryTriggered_submittedOn_1: Reverse safety net lookups");
    console.log(
      "- summaryTriggered_totalQuestions_1: Completion status queries"
    );
    console.log(
      "- processingStarted_summaryTriggered_1: Processing monitoring"
    );

    // Show current indexes
    const indexes = await collection.indexes();
    console.log("\nCurrent indexes:");
    indexes.forEach((index) => {
      console.log(`- ${index.name}: ${JSON.stringify(index.key)}`);
    });
  } catch (error) {
    console.error("Error creating indexes:", error);
    process.exit(1);
  } finally {
    await client.close();
    console.log("\nDisconnected from MongoDB");
  }
}

// Run if called directly
if (require.main === module) {
  createIndexes().catch(console.error);
}

module.exports = { createIndexes };
