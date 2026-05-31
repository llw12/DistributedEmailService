const { createRedisClient } = require("../redis/client");
const { config } = require("../config");
const { MailQueue } = require("../mail/mailQueue");
const { Mailer } = require("../mail/mailer");

class EmailWorker {
  constructor({
    redis = createRedisClient(),
    mailQueue = new MailQueue(redis),
    mailer = new Mailer(),
    groupName = config.mailGroup,
    consumerName = config.workerName,
    batchSize = config.workerBatchSize,
    blockMs = config.workerBlockMs,
    idleClaimMs = config.workerIdleClaimMs,
    maxRetry = config.maxRetry,
    logger = console,
    onProcessed = null
  } = {}) {
    this.redis = redis;
    this.mailQueue = mailQueue;
    this.mailer = mailer;
    this.groupName = groupName;
    this.consumerName = consumerName;
    this.batchSize = batchSize;
    this.blockMs = blockMs;
    this.idleClaimMs = idleClaimMs;
    this.maxRetry = maxRetry;
    this.logger = logger;
    this.onProcessed = onProcessed;
    this.running = false;
  }

  async start() {
    await this.mailQueue.ensureConsumerGroup(this.groupName);
    this.running = true;
    this.logger.log(`Email worker ${this.consumerName} started`);

    while (this.running) {
      await this.claimStaleMessages();
      const messages = await this.readNewMessages();

      for (const message of messages) {
        await this.process(message.id, message.payload);
      }
    }
  }

  stop() {
    this.running = false;
  }

  async readNewMessages() {
    const response = await this.redis.xreadgroup(
      "GROUP",
      this.groupName,
      this.consumerName,
      "COUNT",
      this.batchSize,
      "BLOCK",
      this.blockMs,
      "STREAMS",
      this.mailQueue.stream,
      ">"
    );

    return parseStreamResponse(response);
  }

  async claimStaleMessages() {
    let claimed;
    try {
      claimed = await this.redis.xautoclaim(
        this.mailQueue.stream,
        this.groupName,
        this.consumerName,
        this.idleClaimMs,
        "0-0",
        "COUNT",
        this.batchSize
      );
    } catch (error) {
      if (String(error.message).includes("unknown command")) {
        return;
      }
      throw error;
    }

    const messages = parseClaimedMessages(claimed);
    for (const message of messages) {
      await this.process(message.id, message.payload);
    }
  }

  async process(streamId, message) {
    const idempotencyKey = `mail:sent:${message.messageId}`;
    const lock = await this.redis.set(idempotencyKey, "processing", "NX", "EX", 60 * 10);

    if (!lock) {
      await this.redis.xack(this.mailQueue.stream, this.groupName, streamId);
      this.logger.log(`Skipped duplicate message ${message.messageId}`);
      return;
    }

    try {
      const recipients = JSON.parse(message.to);
      const result = await this.mailer.send({
        to: recipients,
        subject: message.subject,
        body: message.body
      });

      await this.redis.set(idempotencyKey, "sent", "EX", 60 * 60 * 24 * 7);
      await this.redis.xack(this.mailQueue.stream, this.groupName, streamId);
      if (this.onProcessed) {
        this.onProcessed({ streamId, message });
      }
      // this.logger.log(`Sent mail ${message.messageId}`, result.messageId || result.message);
    } catch (error) {
      await this.handleFailure(streamId, message, error);
    }
  }

  async handleFailure(streamId, message, error) {
    const retry = Number(message.retry || 0) + 1;
    await this.redis.del(`mail:sent:${message.messageId}`);

    if (retry > this.maxRetry) {
      await this.mailQueue.moveToDeadLetter(streamId, message, error.message);
      await this.redis.xack(this.mailQueue.stream, this.groupName, streamId);
      this.logger.error(`Moved message ${message.messageId} to dead letter`, error);
      return;
    }

    await this.redis.xadd(
      this.mailQueue.stream,
      "*",
      "messageId",
      message.messageId,
      "type",
      message.type,
      "to",
      message.to,
      "subject",
      message.subject,
      "body",
      message.body,
      "retry",
      String(retry),
      "createdAt",
      message.createdAt,
      "lastError",
      error.message
    );
    await this.redis.xack(this.mailQueue.stream, this.groupName, streamId);
    this.logger.error(`Retrying message ${message.messageId}, attempt ${retry}`, error);
  }
}

function parseStreamResponse(response) {
  if (!response) {
    return [];
  }

  return response.flatMap(([, entries]) =>
    entries.map(([id, fields]) => ({
      id,
      payload: fieldsToObject(fields)
    }))
  );
}

function parseClaimedMessages(response) {
  if (!Array.isArray(response) || !Array.isArray(response[1])) {
    return [];
  }

  return response[1].map(([id, fields]) => ({
    id,
    payload: fieldsToObject(fields)
  }));
}

function fieldsToObject(fields) {
  const object = {};
  for (let index = 0; index < fields.length; index += 2) {
    object[fields[index]] = fields[index + 1];
  }
  return object;
}

if (require.main === module) {
  const worker = new EmailWorker();

  process.on("SIGINT", () => worker.stop());
  process.on("SIGTERM", () => worker.stop());

  worker.start().catch((error) => {
    console.error(error);
    process.exit(1);
  });
}

module.exports = {
  EmailWorker,
  fieldsToObject,
  parseStreamResponse,
  parseClaimedMessages
};
