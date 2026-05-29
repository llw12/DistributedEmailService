const nodemailer = require("nodemailer");
const { config } = require("../config");

function createTransporter() {
  if (!config.smtp.host) {
    return nodemailer.createTransport({
      jsonTransport: true
    });
  }

  return nodemailer.createTransport({
    host: config.smtp.host,
    port: config.smtp.port,
    secure: config.smtp.secure,
    auth: config.smtp.user
      ? {
          user: config.smtp.user,
          pass: config.smtp.pass
        }
      : undefined
  });
}

class Mailer {
  constructor(transporter = createTransporter()) {
    this.transporter = transporter;
  }

  async send({ to, subject, body }) {
    return this.transporter.sendMail({
      from: config.mailFrom,
      to,
      subject,
      text: body
    });
  }
}

module.exports = { Mailer, createTransporter };
