import { describe, expect, it } from 'vitest';
import { handleInbound } from '../examples/express-relay.js';
import { signHmacSha256 } from '../src/hmac.js';
const secret = process.env.WEBHOOK_HMAC_SECRET ?? 'dev-secret';
function signedHeaders(id, body) {
    const timestamp = String(Math.floor(Date.now() / 1000));
    return { 'x-webhook-id': id, 'x-nonce': id, 'x-timestamp': timestamp, 'x-signature': signHmacSha256(secret, `${timestamp}.${id}.${body}`) };
}
describe('example receiver', () => {
    it('applies a redelivered message once and still answers 200', () => {
        const body = '{"order":"A-7"}';
        const applied = [];
        const headers = signedHeaders('msg-redelivered', body);
        expect(handleInbound(headers, body, (b) => applied.push(b))).toBe(200);
        expect(handleInbound(headers, body, (b) => applied.push(b))).toBe(200);
        expect(applied).toEqual([body]);
    });
    it('refuses a captured request replayed under a new x-webhook-id', () => {
        const body = '{"order":"A-8"}';
        const applied = [];
        const headers = signedHeaders('msg-original', body);
        handleInbound(headers, body, (b) => applied.push(b));
        expect(handleInbound({ ...headers, 'x-webhook-id': 'msg-forged' }, body, (b) => applied.push(b))).toBe(400);
        expect(applied).toHaveLength(1);
    });
    it('refuses a signed request older than five minutes', () => {
        const body = '{"order":"A-9"}';
        const headers = signedHeaders('msg-old', body);
        expect(handleInbound(headers, body, () => { }, Math.floor(Date.now() / 1000) + 301)).toBe(401);
    });
    it('rejects a body that does not match the signature', () => {
        const headers = signedHeaders('msg-tampered', '{"amount":10}');
        expect(handleInbound(headers, '{"amount":1000}', () => { })).toBe(401);
    });
});
