function makeSmtpError(message, { code, responseCode, response }) {
  const err = new Error(message);
  err.code = code;
  err.responseCode = responseCode;
  err.response = response;
  return err;
}

/**
 * In-memory email driver for tests and dry-run mode.
 * Throws nodemailer-shaped errors so classifyEmailError() behaves identically to SMTP.
 */
export function createMockEmailDriver() {
  const sentMessages = [];
  const behaviors = new Map();
  const attemptsByRecipient = new Map();

  function setRecipientBehavior(email, mode, times = Infinity) {
    behaviors.set(String(email).toLowerCase(), { mode, times });
  }

  function reset() {
    sentMessages.length = 0;
    behaviors.clear();
    attemptsByRecipient.clear();
  }

  async function send({ to, subject, text, html, attachments, messageId }) {
    const key = String(to).toLowerCase();
    const count = (attemptsByRecipient.get(key) || 0) + 1;
    attemptsByRecipient.set(key, count);

    const entry = behaviors.get(key);
    const mode = typeof entry === 'string' ? entry : entry?.mode;
    const times = typeof entry === 'object' ? (entry.times ?? Infinity) : Infinity;

    if (mode === 'transient' || (mode === 'transient_once' && count === 1)) {
      throw makeSmtpError('Temporary SMTP failure', {
        code: 'ETIMEDOUT',
        responseCode: 421,
        response: '421 4.4.2 Temporary failure, try again later',
      });
    }
    if (mode === 'rate_limit' && count <= times) {
      throw makeSmtpError('SMTP rate limit', {
        code: 'EENVELOPE',
        responseCode: 550,
        response: '550 5.7.0 Too many emails per second',
      });
    }
    if (mode === 'permanent') {
      throw makeSmtpError('Recipient rejected', {
        code: 'EENVELOPE',
        responseCode: 550,
        response: '550 5.1.1 User unknown',
      });
    }

    sentMessages.push({ to, subject, text, html, attachments, messageId });
    return { messageId };
  }

  return {
    send,
    sentMessages,
    setRecipientBehavior,
    reset,
  };
}
