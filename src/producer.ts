import { Kafka, type Producer } from "kafkajs";
import "dotenv/config";

export class TestProducer {
  private kafka: Kafka;
  private kafkaProducer: Producer;

  constructor(
    private readonly TOPIC: string = process.env.INPUT_TOPIC || "test-topic",
    private readonly CLIENT_ID: string = "test-producer",
    private readonly BROKERS: string[] = (
      process.env.BROKERS || "localhost:9092"
    ).split(",")
  ) {
    this.kafka = new Kafka({
      clientId: this.CLIENT_ID,
      brokers: this.BROKERS,
    });

    this.kafkaProducer = this.kafka.producer();
  }

  async connect(): Promise<void> {
    await this.kafkaProducer.connect();
    console.info("Test Producer connected");
  }

  async disconnect(): Promise<void> {
    await this.kafkaProducer.disconnect();
    console.info("Test Producer disconnected");
  }

  async sendTestData(count: number = 5): Promise<void> {
    console.log(`Sending ${count} test messages to ${this.TOPIC}...`);

    for (let i = 1; i <= count; i++) {
      const testData = {
        id: i,
        name: `User ${i}`,
        email: `user${i}@gmail.com`,
        timestamp: new Date().toISOString(),
      };

      await this.kafkaProducer.send({
        topic: this.TOPIC,
        messages: [
          {
            key: `user-${i}`,
            value: JSON.stringify(testData),
          },
        ],
      });

      console.info(`Sent message ${i}:`, testData);
    }

    console.log("All test messages sent");
  }
}

async function runProducer() {
  const testProducer = new TestProducer();
  try {
    await testProducer.connect();
    await testProducer.sendTestData(3);
  } catch (error) {
    console.error("Test producer error:", error);
  } finally {
    await testProducer.disconnect();
  }
}

runProducer();
