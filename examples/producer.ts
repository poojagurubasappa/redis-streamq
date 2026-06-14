/**
 * Producer example.
 *
 * Run a Redis server, then:
 *   npx tsx examples/producer.ts
 */
import { Queue } from "../src/index.ts";

interface EmailJob {
  to: string;
  subject: string;
}

async function main(): Promise<void> {
  const queue = new Queue<EmailJob>("emails", {
    connection: process.env.REDIS_URL ?? "redis://localhost:6379",
    defaultJobOptions: {
      attempts: 5,
      backoff: { type: "exponential", delay: 1000, maxDelay: 30_000 },
    },
  });

  // 1. A simple job.
  await queue.add("welcome", {
    to: "alice@example.com",
    subject: "Welcome!",
  });

  // 2. A delayed job (runs in 5 seconds).
  await queue.add(
    "reminder",
    { to: "bob@example.com", subject: "Don't forget" },
    { delay: 5000 },
  );

  // 3. A batch of jobs in a single round-trip.
  await queue.addBulk([
    { name: "digest", data: { to: "carol@example.com", subject: "Daily" } },
    { name: "digest", data: { to: "dave@example.com", subject: "Daily" } },
  ]);

  console.log("Queue counts:", await queue.getCounts());
  await queue.close();
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
