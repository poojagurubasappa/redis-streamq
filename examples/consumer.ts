/**
 * Consumer example.
 *
 * Run a Redis server, then:
 *   npx tsx examples/consumer.ts
 *
 * Leave it running and use examples/producer.ts to push jobs.
 */
import { Worker } from "../src/index.ts";

interface EmailJob {
  to: string;
  subject: string;
}

async function main(): Promise<void> {
  const worker = new Worker<EmailJob>(
    "emails",
    async (job) => {
      console.log(`Sending "${job.name}" to ${job.data.to}...`);
      // Simulate work; throw to exercise retries/backoff.
      if (job.data.to.includes("dave")) {
        throw new Error("simulated SMTP failure");
      }
      return { messageId: `msg_${job.id}` };
    },
    {
      connection: process.env.REDIS_URL ?? "redis://localhost:6379",
      concurrency: 5,
      attempts: 3,
      backoff: { type: "exponential", delay: 500 },
    },
  );

  worker.on("ready", () => console.log("worker ready"));
  worker.on("completed", (job, result) =>
    console.log("completed", job.id, result),
  );
  worker.on("failed", (job, err) =>
    console.warn("attempt failed", job?.id, err.message),
  );
  worker.on("dead-lettered", (job) =>
    console.error("dead-lettered", job.id, "->", job.data.to),
  );
  worker.on("error", (err) => console.error("worker error", err));

  const shutdown = async (): Promise<void> => {
    console.log("\nshutting down...");
    await worker.close();
    process.exit(0);
  };
  process.on("SIGINT", () => void shutdown());
  process.on("SIGTERM", () => void shutdown());
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
