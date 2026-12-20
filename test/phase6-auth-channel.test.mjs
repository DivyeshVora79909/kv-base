import test from 'node:test';
import assert from 'node:assert/strict';
import { createHash, generateKeyPairSync, randomBytes, sign } from 'node:crypto';
import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import {
  openSqliteStore,
  prepareCatalog,
  createEngine,
  createKeyring,
  createIdentity,
  createAuthChannel,
  signExternalPasskeyAttestation,
} from '../src/index.mjs';

const tenant = 'T_AUTH';
const verifierKey = randomBytes(32);

function makeWebAuthnAssertion({ challenge, origin, privateKey }) {
  const clientDataJSON = Buffer.from(
    JSON.stringify({ type: 'webauthn.get', challenge, origin }),
    'utf8',
  ).toString('base64url');
  // 37-byte authenticatorData: 32-byte rpIdHash + flags (0x05 = UP|UV) + 4-byte signCount
  const authData = Buffer.alloc(37);
  authData[32] = 0x05;
  const clientDataHash = createHash('sha256').update(Buffer.from(clientDataJSON, 'base64url')).digest();
  const payload = Buffer.concat([authData, clientDataHash]);
  const signature = sign('sha256', payload, privateKey).toString('base64url');
  return {
    authenticatorData: authData.toString('base64url'),
    clientDataJSON,
    signature,
  };
}

function makeFixture() {
  const dir = mkdtempSync(join(tmpdir(), 'kv-base-phase6-'));
  const store = openSqliteStore(join(dir, 'auth.sqlite'));
  const catalog = prepareCatalog({
    name: 'phase6-app',
    version: '1',
    models: {
      Note: {
        access: true,
        schema: { type: 'object', properties: { text: { type: 'string' } }, required: ['text'], additionalProperties: false },
      },
    },
  });
  const engine = createEngine({ store, catalog, tenant });
  const keyring = createKeyring({ activeKey: 'k1', keys: { k1: randomBytes(32) } });
  let now = 10000;
  const identity = createIdentity({
    engine,
    keyring,
    getRestoreFence: () => 'fence-1',
    clock: () => now,
    passwordPolicy: { N: 1024, maxN: 1024 },
  });
  const validProofs = new Map();
  const auth = createAuthChannel({
    store,
    tenant,
    identity,
    clock: () => now,
    externalVerifierKey: verifierKey,
    expectedOrigin: 'https://app.example.com',
    contactVerifier: ({ kind, identifier, proof }) => validProofs.get(`${kind}:${identifier}`) === proof,
    rateLimits: { tenantWindowMs: 60000, tenantLimit: 100, ownerWindowMs: 60000, ownerLimit: 3 },
  });
  const setNow = t => {
    now = t;
  };
  const cleanup = async () => {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  };
  return { store, engine, identity, auth, validProofs, setNow, cleanup };
}

test('Phase 6: trusted proof verification, external passkey attestations, standard WebAuthn, atomic rate limits and analytics', async () => {
  const { identity, auth, validProofs, setNow, cleanup } = makeFixture();
  try {
    await identity.initialize({
      policy: {
        tenant,
        principals: [
          { id: tenant, kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
          { id: 'alice', kind: 'user', parents: [tenant], active: true, grants: { resources: { Note: ['read', 'create'] }, admin: true } },
        ],
      },
      credentials: [{ actor: 'alice', password: 'correct-horse-battery' }],
    });

    // Public registration ALWAYS starts unverified (even if caller tries to pass extra fields)
    const reg = await auth.registerIdentity({ actor: 'alice', kind: 'email', identifier: 'Alice@Example.com' });
    assert.equal(reg.verified, false);
    await auth.registerIdentity({ actor: 'alice', kind: 'phone', identifier: '+14155552671' });

    // Duplicate email identifier rejects via unique claim
    await assert.rejects(
      auth.registerIdentity({ actor: 'alice', kind: 'email', identifier: 'alice@example.com' }),
      { code: 'DUPLICATE_CLAIM' },
    );

    // Attach both an external-verifier passkey and a standard WebAuthn ECDSA P-256 passkey
    await auth.attachPasskey({ actor: 'alice', credentialId: 'pk-ext-1', algorithm: 'external' });
    const { publicKey, privateKey } = generateKeyPairSync('ec', { namedCurve: 'prime256v1' });
    const publicKeyPem = publicKey.export({ type: 'spki', format: 'pem' }).toString();
    await auth.attachPasskey({ actor: 'alice', credentialId: 'pk-webauthn-1', publicKeyPem, algorithm: 'ecdsa-p256' });

    // Mandatory verified email/phone blocks BOTH password login and passkey login until verified via proof
    await assert.rejects(
      auth.loginWithIdentifier({
        kind: 'email',
        identifier: 'alice@example.com',
        password: 'correct-horse-battery',
        operationId: 'op-1',
      }),
      { code: 'UNAUTHENTICATED' },
    );
    await assert.rejects(auth.beginPasskeyLogin({ credentialId: 'pk-ext-1' }), { code: 'UNAUTHENTICATED' });

    // Invalid proof rejects verification
    validProofs.set('email:alice@example.com', 'otp-987654');
    await assert.rejects(
      auth.verifyIdentityWithProof({ kind: 'email', identifier: 'alice@example.com', proof: 'wrong-code' }),
      { code: 'UNAUTHENTICATED' },
    );

    // Valid proof verifies email identity
    const verified = await auth.verifyIdentityWithProof({
      kind: 'email',
      identifier: 'alice@example.com',
      proof: 'otp-987654',
    });
    assert.equal(verified.verified, true);

    // 1) Password login via indexed email (atomic LoginEvent + session issuance)
    setNow(11000);
    const pwSession = await auth.loginWithIdentifier({
      kind: 'email',
      identifier: 'ALICE@example.com',
      password: 'correct-horse-battery',
      operationId: 'op-2',
    });
    assert.equal(pwSession.actor, 'alice');
    assert.equal(pwSession.method, 'password');
    assert.equal(await identity.read(pwSession.token, (_tx, ctx) => ctx.actor), 'alice');

    // 2) External verifier signed attestation passkey login
    setNow(12000);
    const ch1 = await auth.beginPasskeyLogin({ credentialId: 'pk-ext-1' });
    const attestation = signExternalPasskeyAttestation(verifierKey, {
      tenant,
      actor: 'alice',
      credentialId: 'pk-ext-1',
      challenge: ch1.challenge,
      verified: true,
    });
    const pkExtSession = await auth.finishPasskeyLogin({ challengeId: ch1.challengeId, attestation });
    assert.equal(pkExtSession.actor, 'alice');
    assert.equal(pkExtSession.method, 'passkey');
    assert.equal(await identity.read(pkExtSession.token, (_tx, ctx) => ctx.actor), 'alice');

    // One-time challenge cannot be replayed
    await assert.rejects(auth.finishPasskeyLogin({ challengeId: ch1.challengeId, attestation }), {
      code: 'UNAUTHENTICATED',
    });

    // 3) Standard WebAuthn assertion passkey login (ECDSA P-256 + authenticatorData + clientDataJSON)
    setNow(13000);
    const ch2 = await auth.beginPasskeyLogin({ credentialId: 'pk-webauthn-1' });
    const webauthn = makeWebAuthnAssertion({
      challenge: ch2.challenge,
      origin: 'https://app.example.com',
      privateKey,
    });
    const pkWebSession = await auth.finishPasskeyLogin({ challengeId: ch2.challengeId, webauthn });
    assert.equal(pkWebSession.actor, 'alice');
    assert.equal(await identity.read(pkWebSession.token, (_tx, ctx) => ctx.actor), 'alice');

    // Wrong origin in WebAuthn clientDataJSON rejects and records denied attempt (3rd passkey event)
    setNow(14000);
    const ch3 = await auth.beginPasskeyLogin({ credentialId: 'pk-webauthn-1' });
    const badOrigin = makeWebAuthnAssertion({
      challenge: ch3.challenge,
      origin: 'https://evil.example.com',
      privateKey,
    });
    await assert.rejects(auth.finishPasskeyLogin({ challengeId: ch3.challengeId, webauthn: badOrigin }), {
      code: 'UNAUTHENTICATED',
    });

    // 4th passkey event within 60s window hits RATE_LIMIT atomically -> NO session issued!
    setNow(15000);
    const ch4 = await auth.beginPasskeyLogin({ credentialId: 'pk-ext-1' });
    const att4 = signExternalPasskeyAttestation(verifierKey, {
      tenant,
      actor: 'alice',
      credentialId: 'pk-ext-1',
      challenge: ch4.challenge,
      verified: true,
    });
    await assert.rejects(auth.finishPasskeyLogin({ challengeId: ch4.challengeId, attestation: att4 }), {
      code: 'RATE_LIMIT',
    });

    // Index-based login analytics
    const tenantStats = await auth.loginAnalytics();
    assert.equal(tenantStats.total, 4n); // 1 password + 3 passkey (2 ok, 1 denied)
    assert.equal(tenantStats.counts.password, 1n);
    assert.equal(tenantStats.counts.passkey, 3n);
    assert.equal(tenantStats.mode, 'passkey');

    await auth.check();
  } finally {
    await cleanup();
  }
});
