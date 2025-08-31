import { KafkaProcessor } from "./processor.js";
import dotenv from "dotenv";

dotenv.config();

async function main() {
  const processor = new KafkaProcessor();
  try {
    await processor.connect();
    console.info(
      `Processing: ${processor.getInputTopic()} -> ${processor.getOutputTopic()}`
    );

    process.on("SIGINT", async () => {
      console.info("Shutting down gracefully...");
      await processor.disconnect();
      process.exit(0);
    });

    await processor.startProcessing();
  } catch (error) {
    console.error("Application error:", error);
    await processor.disconnect();
    process.exit(1);
  }
}

main();
