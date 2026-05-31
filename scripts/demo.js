const fs = require("fs");
const path = require("path");
const autocannon = require("autocannon");
const Redis = require("ioredis");

const connections = Number(process.argv[2]) || 20;
const duration = Number(process.argv[3]) || 30;
const mode = process.argv[4] || "fixed";

const API_URL = process.env.API_URL || "http://localhost:3000/products/stock-in";
const REDIS_URL = process.env.REDIS_URL || "redis://localhost:6379";

const MAIL_STREAM = process.env.MAIL_STREAM || "mail:notifications";
const MAIL_GROUP = process.env.MAIL_GROUP || "email-workers";
const DEAD_LETTER_STREAM = `${MAIL_STREAM}:dead-letter`;

function createRequestBody() {
  if (mode === "random") {
    const n = Math.floor(Math.random() * 100000);

    return JSON.stringify({
      sku: `SKU-LOAD-${n}`,
      name: `Load Product ${n}`,
      quantity: 1,
      notifyEmails: ["test@example.com"]
    });
  }

  return JSON.stringify({
    sku: "SKU-LOAD-001",
    name: "Load Test Product",
    quantity: 1,
    notifyEmails: ["test@example.com"]
  });
}

async function queryRedisStats() {
  const redis = new Redis(REDIS_URL);

  try {
    const streamLength = await redis.xlen(MAIL_STREAM);
    const deadLetterLength = await redis.xlen(DEAD_LETTER_STREAM);

    let pending = null;
    let groupInfo = null;

    try {
      pending = await redis.xpending(MAIL_STREAM, MAIL_GROUP);
    } catch (error) {
      pending = {
        error: error.message
      };
    }

    try {
      groupInfo = await redis.xinfo("GROUPS", MAIL_STREAM);
    } catch (error) {
      groupInfo = {
        error: error.message
      };
    }

    return {
      streamLength,
      deadLetterLength,
      pending,
      groupInfo
    };
  } finally {
    redis.disconnect();
  }
}

async function main() {
  console.log("开始压测");
  console.log(`API_URL=${API_URL}`);
  console.log(`REDIS_URL=${REDIS_URL}`);
  console.log(`connections=${connections}`);
  console.log(`duration=${duration}s`);
  console.log(`mode=${mode}`);

  const startedAt = new Date();

  const instance = autocannon({
    url: API_URL,
    method: "POST",
    connections,
    duration,
    headers: {
      "Content-Type": "application/json"
    },
    requests: [
      {
        setupRequest: (request) => {
          request.body = createRequestBody();
          return request;
        }
      }
    ]
  });

  autocannon.track(instance, {
    renderProgressBar: true
  });

  instance.on("done", async (result) => {
    const finishedAt = new Date();

    console.log("\n压测完成，正在查询 Redis 状态...");

    const redisStats = await queryRedisStats();

    const report = {
      startedAt: startedAt.toISOString(),
      finishedAt: finishedAt.toISOString(),
      config: {
        apiUrl: API_URL,
        redisUrl: REDIS_URL,
        connections,
        duration,
        mode,
        mailStream: MAIL_STREAM,
        mailGroup: MAIL_GROUP,
        deadLetterStream: DEAD_LETTER_STREAM
      },
      autocannon: {
        requests: result.requests,
        latency: result.latency,
        throughput: result.throughput,
        errors: result.errors,
        timeouts: result.timeouts,
        non2xx: result.non2xx,
        duration: result.duration
      },
      redis: redisStats
    };

    const reportsDir = path.join(__dirname, "..", "reports");

    if (!fs.existsSync(reportsDir)) {
      fs.mkdirSync(reportsDir);
    }

    const filename = `load-test-${Date.now()}.json`;
    const reportPath = path.join(reportsDir, filename);

    fs.writeFileSync(reportPath, JSON.stringify(report, null, 2), "utf-8");

    console.log("\nRedis 状态：");
    console.log(`XLEN ${MAIL_STREAM}: ${redisStats.streamLength}`);
    console.log(`XLEN ${DEAD_LETTER_STREAM}: ${redisStats.deadLetterLength}`);
    console.log("XPENDING:", redisStats.pending);
    console.log("XINFO GROUPS:", redisStats.groupInfo);

    console.log(`\n报告已保存到：${reportPath}`);
  });
}

main().catch((error) => {
  console.error("压测脚本执行失败：", error);
  process.exit(1);
});