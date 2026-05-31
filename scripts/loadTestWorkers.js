const fs = require("fs");
const path = require("path");
const { v7: uuidv7 } = require("uuid");
const { createRedisClient } = require("../src/redis/client");
const { MailQueue, flattenObject } = require("../src/mail/mailQueue");
const { EmailWorker } = require("../src/worker/emailWorker");
const { config } = require("../src/config");

const quietLogger = {
  log() {},
  error() {}
};

async function main() {
  const options = parseArgs(process.argv.slice(2));
  const runId = `${Date.now()}-${Math.random().toString(16).slice(2, 8)}`;
  const redis = createLoadTestRedisClient();
  const results = [];

  try {
    await redis.ping();

    for (const workerCount of options.workerCounts) {
      const result = await runScenario({ redis, runId, workerCount, options });
      results.push(result);
      printScenario(result);
    }

    const report = {
      runId,
      createdAt: new Date().toISOString(),
      redisUrl: maskRedisUrl(config.redisUrl),
      options,
      results
    };

    if (options.report) {
      fs.mkdirSync(options.reportDir, { recursive: true });
      const reportPath = path.join(options.reportDir, `worker-load-test-${Date.now()}.json`);
      fs.writeFileSync(reportPath, `${JSON.stringify(report, null, 2)}\n`);
      console.log(`\nReport written: ${reportPath}`);
    }

    if (options.json) {
      console.log(JSON.stringify(report, null, 2));
    }
  } finally {
    await closeRedis(redis);
  }
}

async function runScenario({ redis, runId, workerCount, options }) {
  const stream = `${options.streamPrefix}:${runId}:w${workerCount}`;
  const deadLetterStream = `${stream}:dead-letter`;
  const groupName = `${options.groupPrefix}:${runId}:w${workerCount}`;
  const mailQueue = createScopedMailQueue(redis, stream, deadLetterStream);

  if (!options.keepStreams) {
    await redis.del(stream, deadLetterStream);
  }

  const publishStartedAt = process.hrtime.bigint();
  await publishMessages(redis, stream, options.messages, runId, options.pipelineSize);
  const publishEndedAt = process.hrtime.bigint();

  await mailQueue.ensureConsumerGroup(groupName);

  let processed = 0;
  const workers = [];
  const workerRuns = [];
  const workerRedisClients = [];
  const startedAt = process.hrtime.bigint();

  for (let index = 0; index < workerCount; index += 1) {
    const workerRedis = createLoadTestRedisClient();
    workerRedisClients.push(workerRedis);

    const worker = new EmailWorker({
      redis: workerRedis,
      mailQueue: createScopedMailQueue(workerRedis, stream, deadLetterStream),
      mailer: createLoadTestMailer(options.mailDelayMs),
      groupName,
      consumerName: `load-worker-${index + 1}-${process.pid}`,
      batchSize: options.batchSize,
      blockMs: options.blockMs,
      idleClaimMs: options.idleClaimMs,
      maxRetry: 0,
      logger: quietLogger,
      onProcessed: () => {
        processed += 1;
      }
    });

    workers.push(worker);
    workerRuns.push(worker.start());
  }

  await waitUntil(
    () => processed >= options.messages,
    options.timeoutMs,
    () => `processed=${processed}/${options.messages}`
  );

  const endedAt = process.hrtime.bigint();

  for (const worker of workers) {
    worker.stop();
  }

  await Promise.race([Promise.allSettled(workerRuns), sleep(options.blockMs + 500)]);

  for (const client of workerRedisClients) {
    await closeRedis(client);
  }

  await Promise.allSettled(workerRuns);

  const pending = await readPending(redis, stream, groupName);
  const streamLength = await redis.xlen(stream);

  if (!options.keepStreams) {
    await redis.del(stream, deadLetterStream);
  }

  const publishSeconds = Number(publishEndedAt - publishStartedAt) / 1_000_000_000;
  const consumeSeconds = Number(endedAt - startedAt) / 1_000_000_000;

  return {
    workerCount,
    messages: options.messages,
    processed,
    batchSize: options.batchSize,
    mailDelayMs: options.mailDelayMs,
    publishSeconds: round(publishSeconds),
    publishRatePerSecond: round(options.messages / publishSeconds),
    consumeSeconds: round(consumeSeconds),
    consumeRatePerSecond: round(processed / consumeSeconds),
    pending,
    streamLength,
    stream,
    groupName
  };
}

async function publishMessages(redis, stream, total, runId, pipelineSize) {
  let pipeline = redis.pipeline();
  let queued = 0;

  for (let index = 0; index < total; index += 1) {
    pipeline.xadd(stream, "*", ...flattenObject(createMailMessage(index, runId)));
    queued += 1;

    if (queued >= pipelineSize) {
      await pipeline.exec();
      pipeline = redis.pipeline();
      queued = 0;
    }
  }

  if (queued > 0) {
    await pipeline.exec();
  }
}

function createMailMessage(index, runId) {
  return {
    messageId: uuidv7(),
    type: "PRODUCT_STOCK_IN",
    to: JSON.stringify([`load-${index}@example.com`]),
    subject: `Load test product stocked in ${runId}`,
    body: `Load test message ${index}`,
    retry: "0",
    createdAt: new Date().toISOString()
  };
}

function createScopedMailQueue(redis, stream, deadLetterStream) {
  const mailQueue = new MailQueue(redis);
  mailQueue.stream = stream;
  mailQueue.deadLetterStream = deadLetterStream;
  return mailQueue;
}

function createLoadTestMailer(delayMs) {
  return {
    async send() {
      if (delayMs > 0) {
        await sleep(delayMs);
      }
      return { messageId: `load-test-${uuidv7()}` };
    }
  };
}

function createLoadTestRedisClient() {
  const client = createRedisClient({
    retryStrategy: () => null,
    reconnectOnError: () => false
  });
  client.on("error", () => {});
  return client;
}

async function closeRedis(client) {
  try {
    await client.quit();
  } catch (error) {
    client.disconnect();
  }
}

async function readPending(redis, stream, groupName) {
  try {
    const pending = await redis.xpending(stream, groupName);
    return {
      count: Number(pending[0] || 0),
      lowestId: pending[1] || null,
      highestId: pending[2] || null,
      consumers: (pending[3] || []).map(([name, count]) => ({
        name,
        count: Number(count)
      }))
    };
  } catch (error) {
    return {
      count: null,
      error: error.message
    };
  }
}

function waitUntil(predicate, timeoutMs, describeProgress) {
  const startedAt = Date.now();

  return new Promise((resolve, reject) => {
    const timer = setInterval(() => {
      if (predicate()) {
        clearInterval(timer);
        resolve();
        return;
      }

      if (Date.now() - startedAt > timeoutMs) {
        clearInterval(timer);
        reject(new Error(`Timed out waiting for workers: ${describeProgress()}`));
      }
    }, 100);
  });
}

function parseArgs(args) {
  const values = {
    messages: 1000,
    workerCounts: [1, 2, 4],
    batchSize: 50,
    blockMs: 100,
    idleClaimMs: 30000,
    mailDelayMs: 0,
    timeoutMs: 120000,
    pipelineSize: 500,
    streamPrefix: "mail:notifications:load-test",
    groupPrefix: "email-workers:load-test",
    reportDir: "reports",
    report: true,
    json: false,
    keepStreams: false
  };

  for (let index = 0; index < args.length; index += 1) {
    const arg = args[index];
    const next = args[index + 1];

    switch (arg) {
      case "--messages":
        values.messages = toPositiveInteger(next, arg);
        index += 1;
        break;
      case "--workers":
      case "--worker-counts":
        values.workerCounts = parseWorkerCounts(next);
        index += 1;
        break;
      case "--batch-size":
        values.batchSize = toPositiveInteger(next, arg);
        index += 1;
        break;
      case "--block-ms":
        values.blockMs = toNonNegativeInteger(next, arg);
        index += 1;
        break;
      case "--idle-claim-ms":
        values.idleClaimMs = toNonNegativeInteger(next, arg);
        index += 1;
        break;
      case "--mail-delay-ms":
        values.mailDelayMs = toNonNegativeInteger(next, arg);
        index += 1;
        break;
      case "--timeout-ms":
        values.timeoutMs = toPositiveInteger(next, arg);
        index += 1;
        break;
      case "--pipeline-size":
        values.pipelineSize = toPositiveInteger(next, arg);
        index += 1;
        break;
      case "--stream-prefix":
        values.streamPrefix = requireValue(next, arg);
        index += 1;
        break;
      case "--group-prefix":
        values.groupPrefix = requireValue(next, arg);
        index += 1;
        break;
      case "--report-dir":
        values.reportDir = requireValue(next, arg);
        index += 1;
        break;
      case "--no-report":
        values.report = false;
        break;
      case "--json":
        values.json = true;
        break;
      case "--keep-streams":
        values.keepStreams = true;
        break;
      case "--help":
      case "-h":
        printHelp();
        process.exit(0);
        break;
      default:
        throw new Error(`Unknown argument: ${arg}`);
    }
  }

  return values;
}

function parseWorkerCounts(value) {
  return requireValue(value, "--workers")
    .split(",")
    .map((item) => toPositiveInteger(item.trim(), "--workers"))
    .filter((item, index, array) => array.indexOf(item) === index);
}

function toPositiveInteger(value, name) {
  const number = Number(requireValue(value, name));
  if (!Number.isInteger(number) || number <= 0) {
    throw new Error(`${name} must be a positive integer`);
  }
  return number;
}

function toNonNegativeInteger(value, name) {
  const number = Number(requireValue(value, name));
  if (!Number.isInteger(number) || number < 0) {
    throw new Error(`${name} must be a non-negative integer`);
  }
  return number;
}

function requireValue(value, name) {
  if (!value || value.startsWith("--")) {
    throw new Error(`${name} requires a value`);
  }
  return value;
}

function printScenario(result) {
  console.log(
    [
      "",
      `workers=${result.workerCount}`,
      `messages=${result.messages}`,
      `processed=${result.processed}`,
      `consumeSeconds=${result.consumeSeconds}`,
      `consumeRatePerSecond=${result.consumeRatePerSecond}`,
      `publishRatePerSecond=${result.publishRatePerSecond}`,
      `pending=${result.pending.count}`
    ].join(" ")
  );
}

function printHelp() {
  console.log(`Worker load test

Usage:
  npm run load:test -- --messages 5000 --workers 1,2,4,8

Options:
  --messages <n>          Number of mail messages per scenario. Default: 1000
  --workers <list>        Comma-separated worker counts. Default: 1,2,4
  --batch-size <n>        Redis XREADGROUP batch size. Default: 50
  --block-ms <n>          Redis blocking read duration. Default: 100
  --mail-delay-ms <n>     Simulated send latency per message. Default: 0
  --timeout-ms <n>        Scenario timeout. Default: 120000
  --pipeline-size <n>     XADD commands per Redis pipeline. Default: 500
  --keep-streams          Keep load-test Redis streams after the run.
  --no-report             Do not write reports/*.json.
  --json                  Also print the full JSON report.
`);
}

function maskRedisUrl(redisUrl) {
  return redisUrl.replace(/\/\/([^:@]+):([^@]+)@/, "//$1:***@");
}

function round(number) {
  return Math.round(number * 1000) / 1000;
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

main().catch((error) => {
  console.error(error.message);
  process.exit(1);
});
