import {
  Kafka,
  type Consumer,
  type EachMessagePayload,
  type Producer,
} from "kafkajs";

export class KafkaProcessor {
  private kafkaClient: Kafka;
  private kafkaConsumer: Consumer;
  private kafkaProducer: Producer;

  constructor(
    private INPUT_TOPIC: string = process.env.INPUT_TOPIC || "test-topic",
    private OUTPUT_TOPIC: string = process.env.OUTPUT_TOPIC || "test-topic-2",
    private CLIENT_ID: string = process.env.CLIENT_ID || "testing-nodejs-kafka",
    private readonly BROKERS: string[] = (
      process.env.KAFKA_BROKERS || "localhost:9092"
    ).split(",")
  ) {
    this.kafkaClient = new Kafka({
      clientId: this.CLIENT_ID,
      brokers: this.BROKERS,
    });

    this.kafkaConsumer = this.kafkaClient.consumer({
      groupId: process.env.GROUP_ID || "nodejs-consumer",
    });

    this.kafkaProducer = this.kafkaClient.producer();
  }

  async connect(): Promise<void> {
    try {
      console.info(`Connecting to kafka...`);
      Promise.all([this.kafkaConsumer.connect(), this.kafkaProducer.connect()]);
      console.info(`Connected to kafka successfuly...`);
    } catch (error) {
      console.error("Error connect to kafka...:", error);
      throw error;
    }
  }
  async disconnect(): Promise<void> {
    try {
      console.info(`Disconneting from kafka...`);
      await Promise.all([
        this.kafkaConsumer.disconnect(),
        this.kafkaProducer.disconnect(),
      ]);
      console.info(`Disconneted from kafka successfuly...`);
    } catch (error) {
      console.error("Error Disconneting from kafka...:", error);
      throw error;
    }
  }
  async startProcessing(): Promise<void> {
    try {
      await this.kafkaConsumer.subscribe({
        topic: this.INPUT_TOPIC,
      });

      console.log(
        `Started processing: ${this.INPUT_TOPIC} -> ${this.OUTPUT_TOPIC}`
      );

      await this.kafkaConsumer.run({
        eachMessage: async (payload: EachMessagePayload) => {
          console.log("PAYLOAD FROM CONSUMER");
          console.log(payload);
          await this.processMessage(payload);
        },
      });
    } catch (error) {
      console.error("Error in processing loop:", error);
      throw error;
    }
  }

  private async processMessage({
    message,
    topic,
    partition,
  }: EachMessagePayload): Promise<void> {
    try {
      const rawData = this.parseMessage(message.value);
      const key = message.key?.toString();

      console.info("KEY MESSAGE : ", key);
      console.info(`Consumed from ${topic}[${partition}]:`, rawData);

      const processedData = await this.processData(rawData);
      if (processedData) await this.sendToOutputTopic(processedData, key);
      console.log(`Produced to ${this.OUTPUT_TOPIC}:`, processedData);
    } catch (error) {
      console.error("Error processing message:", error);
    }
  }

  private parseMessage(value: Buffer | null): any {
    try {
      console.info("VALUE EXAMPLE BEFORE PARSE");
      console.info(value);

      return value ? JSON.parse(value.toString()) : {};
    } catch (error) {
      console.error("Error parsing message:", error);
      return { error: "Invalid JSON", raw: value?.toString() };
    }
  }

  private async processData(data: any): Promise<any> {
    return {
      ...data,
      processedAt: new Date().toISOString(),
      status: "processed",
      processor: this.CLIENT_ID,
    };
  }

  private async sendToOutputTopic(data: any, key?: string): Promise<void> {
    await this.kafkaProducer.send({
      topic: this.OUTPUT_TOPIC,
      messages: [
        {
          key: key ?? null,
          value: JSON.stringify(data),
        },
      ],
    });
  }

  getInputTopic(): string {
    return this.INPUT_TOPIC;
  }

  getOutputTopic(): string {
    return this.OUTPUT_TOPIC;
  }

  getClientId(): string {
    return this.CLIENT_ID;
  }
}
