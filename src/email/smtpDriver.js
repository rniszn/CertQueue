import nodemailer from 'nodemailer';

/**
 * Creates a nodemailer SMTP email driver.
 * Accepts an optional injected transport for unit testing without network calls.
 */
export function createSmtpEmailDriver({
  host,
  port,
  user,
  pass,
  from,
  transport = null,
}) {
  const transporter =
    transport ||
    nodemailer.createTransport({
      host,
      port,
      secure: Number(port) === 465,
      auth: { user, pass },
    });

  async function verify() {
    if (typeof transporter.verify === 'function') {
      await transporter.verify();
    }
  }

  async function send({ to, subject, text, html, attachments, messageId }) {
    return transporter.sendMail({
      from,
      to,
      subject,
      text,
      html,
      attachments,
      messageId,
    });
  }

  function close() {
    if (typeof transporter.close === 'function') {
      transporter.close();
    }
  }

  return {
    verify,
    send,
    close,
  };
}
