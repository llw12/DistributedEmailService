require("dotenv").config();

const config = {
  port: Number(process.env.PORT || 3000),
  redisUrl: process.env.REDIS_URL || "redis://localhost:6379",
  mailStream: process.env.MAIL_STREAM || "mail:notifications",
  mailGroup: process.env.MAIL_GROUP || "email-workers",
  workerName:
    process.env.WORKER_NAME ||
    `${require("os").hostname()}-${process.pid}-${Math.random().toString(16).slice(2, 8)}`,
  workerBatchSize: Number(process.env.WORKER_BATCH_SIZE || 10),
  workerBlockMs: Number(process.env.WORKER_BLOCK_MS || 5000),
  workerIdleClaimMs: Number(process.env.WORKER_IDLE_CLAIM_MS || 60000),
  maxRetry: Number(process.env.MAX_RETRY || 3),
  mailFrom: process.env.MAIL_FROM || "no-reply@example.com",
  smtp: {
    host: process.env.SMTP_HOST || "",
    port: Number(process.env.SMTP_PORT || 587),
    secure: String(process.env.SMTP_SECURE || "false").toLowerCase() === "true",
    user: process.env.SMTP_USER || "",
    pass: process.env.SMTP_PASS || ""
  }
};

module.exports = { config };
