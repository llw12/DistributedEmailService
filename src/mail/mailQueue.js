const { v7: uuidv7 } = require("uuid");
const { config } = require("../config");

class MailQueue {
  constructor(redis) {
    this.redis = redis;
    this.stream = config.mailStream;
    this.deadLetterStream = `${config.mailStream}:dead-letter`;
  }

  async enqueueStockInEmail({ product, recipients }) {
    const message = {
      messageId: uuidv7(),
      type: "PRODUCT_STOCK_IN",
      to: JSON.stringify(recipients),
      subject: `Product stocked in: ${product.name}`,
      body: [
        `Product ${product.name} (${product.sku}) has been stocked in.`,
        `Added quantity: ${product.addedQuantity}`,
        `Current quantity: ${product.quantity}`,
        `Updated at: ${product.updatedAt}`
      ].join("\n"),
      retry: "0",
      createdAt: new Date().toISOString()
    };

    const streamId = await this.redis.xadd(this.stream, "*", ...flattenObject(message));
    return { streamId, ...message, to: recipients };
  }

  async ensureConsumerGroup(groupName) {
    try {
      await this.redis.xgroup("CREATE", this.stream, groupName, "0", "MKSTREAM");
    } catch (error) {
      if (!String(error.message).includes("BUSYGROUP")) {
        throw error;
      }
    }
  }

  async moveToDeadLetter(streamId, message, reason) {
    await this.redis.xadd(
      this.deadLetterStream,
      "*",
      ...flattenObject({
        ...message,
        originalStreamId: streamId,
        failedReason: reason,
        failedAt: new Date().toISOString()
      })
    );
  }
}

function flattenObject(object) {
  return Object.entries(object).flatMap(([key, value]) => [key, String(value)]);
}

module.exports = { MailQueue, flattenObject };
