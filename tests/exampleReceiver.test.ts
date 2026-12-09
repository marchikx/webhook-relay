import { describe, expect, it } from 'vitest';
import { handleInbound } from '../examples/express-relay.js';
import { signHmacSha256 } from '../src/hmac.js';

const secret = process.env.WEBHOOK_HMAC_SECRET ?? 'dev-secret';

function signedHeaders(id: string, body: string): Record<string, string> {
  const timestamp = '1700000000';
  return { 'x-webhook-id': id, 'x-nonce': id, 'x-timestamp': timestamp, 'x-signature': signHmacSha256(secret, `${timestamp}.${id}.${body}`) };
}

describe('example receiver', () => {
  it('applies a redelivered message once and still answers 200', () => {
    const body = '{"order":"A-7"}';
    const applied: string[] = [];
    const headers = signedHeaders('msg-redelivered', body);

    expect(handleInbound(headers, body, (b) => applied.push(b))).toBe(200);
    expect(handleInbound(headers, body, (b) => applied.push(b))).toBe(200);
    expect(applied).toEqual([body]);
  });

  it('rejects a body that does not match the signature', () => {
    const headers = signedHeaders('msg-tampered', '{"amount":10}');
    expect(handleInbound(headers, '{"amount":1000}', () => {})).toBe(401);
  });
});
