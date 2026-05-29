const { createApp } = require("./api/server");
const { EmailWorker } = require("./worker/emailWorker");
const { config } = require("./config");

const { app } = createApp();

app.listen(config.port, () => {
  console.log(`Product API listening on port ${config.port}`);
});

const worker = new EmailWorker();
worker.start().catch((error) => {
  console.error(error);
  process.exit(1);
});

process.on("SIGINT", () => worker.stop());
process.on("SIGTERM", () => worker.stop());
