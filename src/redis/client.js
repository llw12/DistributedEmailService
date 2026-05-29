const Redis = require("ioredis");
const { config } = require("../config");

function createRedisClient(options = {}) {
  return new Redis(config.redisUrl, {
    maxRetriesPerRequest: null,
    enableReadyCheck: true,
    ...options
  });
}

module.exports = { createRedisClient };
