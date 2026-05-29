const express = require("express");
const { z } = require("zod");
const { createRedisClient } = require("../redis/client");
const { ProductRepository } = require("../product/productRepository");
const { MailQueue } = require("../mail/mailQueue");
const { config } = require("../config");

const stockInSchema = z.object({
  sku: z.string().trim().min(1),
  name: z.string().trim().min(1),
  quantity: z.number().int().positive(),
  notifyEmails: z.array(z.string().email()).min(1)
});

function createApp({ redis = createRedisClient() } = {}) {
  const app = express();
  const productRepository = new ProductRepository(redis);
  const mailQueue = new MailQueue(redis);

  app.use(express.json());

  app.get("/health", async (req, res, next) => {
    try {
      await redis.ping();
      res.json({ status: "ok", redis: "ok" });
    } catch (error) {
      next(error);
    }
  });

  app.post("/products/stock-in", async (req, res, next) => {
    try {
      const payload = stockInSchema.parse(req.body);
      const product = await productRepository.stockIn(payload);
      const mailMessage = await mailQueue.enqueueStockInEmail({
        product,
        recipients: payload.notifyEmails
      });

      res.status(202).json({
        product,
        notification: {
          streamId: mailMessage.streamId,
          messageId: mailMessage.messageId,
          recipients: payload.notifyEmails
        }
      });
    } catch (error) {
      next(error);
    }
  });

  app.get("/products/:sku", async (req, res, next) => {
    try {
      const product = await productRepository.findBySku(req.params.sku);
      if (!product) {
        res.status(404).json({ error: "Product not found" });
        return;
      }
      res.json(product);
    } catch (error) {
      next(error);
    }
  });

  app.use((error, req, res, next) => {
    if (error instanceof z.ZodError) {
      res.status(400).json({
        error: "Invalid request body",
        details: error.errors
      });
      return;
    }

    console.error(error);
    res.status(500).json({ error: "Internal server error" });
  });

  return { app, redis };
}

if (require.main === module) {
  const { app } = createApp();
  app.listen(config.port, () => {
    console.log(`Product API listening on port ${config.port}`);
  });
}

module.exports = { createApp };
