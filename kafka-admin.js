// kafka-admin.js
import kafka from "./kafka-client.js";

const admin = kafka.admin();

// --- Topic Configuration ---
// Define the topics we need for our application
const topicsToCreate = [
  {
    topic: "raw_stock_prices",
    numPartitions: 3, // More partitions allow for more consumers in parallel
    replicationFactor: 1, // For a local setup, this MUST be 1. In production (multi-broker), it would be 3.
  },
  {
    topic: "1_min_avg_prices",
    numPartitions: 1,
    replicationFactor: 1,
  },
  {
    topic: "price_alerts",
    numPartitions: 1,
    replicationFactor: 1,
  },
];

async function setupTopics() {
  // Connect to Kafka server
  console.log("Connecting Kafka admin...");
  await admin.connect();
  console.log("Admin connected.");

  // Getting all existing Topics
  console.log("Fetching existing topics...");
  const existingTopics = await admin.listTopics();
  console.log("Existing topics:", existingTopics);

  // Filtering out the topics which were not created into an Array
  const topicsToActuallyCreate = topicsToCreate.filter(
    (topicConfig) => !existingTopics.includes(topicConfig.topic)
  );

  if (topicsToActuallyCreate.length === 0) {
    console.log("All topics already exist. Nothing to do.");
  } else {
    console.log(
      "Creating the following topics:",
      topicsToActuallyCreate.map((t) => t.topic)
    );
    try {
      await admin.createTopics({
        validateOnly: false,
        waitForLeaders: true,
        timeout: 5000,
        topics: topicsToActuallyCreate,
      });
      console.log("Topics created successfully!");
    } catch (error) {
      console.error("Error creating topics:", error);
    }
  }

  console.log("Disconnecting admin...");
  await admin.disconnect();
}

setupTopics().catch((error) => {
  console.error("An error occurred during topic setup:", error);
  process.exit(1);
});
