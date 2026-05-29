const http = require("http");

const payload = JSON.stringify({
  sku: "SKU-001",
  name: "Mechanical Keyboard",
  quantity: 30,
  notifyEmails: ["ops@example.com"]
});

const request = http.request(
  {
    hostname: "localhost",
    port: process.env.PORT || 3000,
    path: "/products/stock-in",
    method: "POST",
    headers: {
      "Content-Type": "application/json",
      "Content-Length": Buffer.byteLength(payload)
    }
  },
  (response) => {
    let body = "";
    response.on("data", (chunk) => {
      body += chunk;
    });
    response.on("end", () => {
      console.log(response.statusCode);
      console.log(body);
    });
  }
);

request.on("error", (error) => {
  console.error(error);
  process.exitCode = 1;
});

request.write(payload);
request.end();
