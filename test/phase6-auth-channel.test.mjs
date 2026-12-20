import test from 'node:test';
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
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

function makeFixture({ maxPendingChallenges = 2, challengeTtlMs = 5000 } = {}) {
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
  let onVerifyHook = null;
  const auth = createAuthChannel({
    store,
    tenant,
    identity,
    clock: () => now,
    challengeTtlMs,
    maxPendingChallenges,
    externalVerifierKey: verifierKey,
    contactVerifier: async ctx => {
      if (onVerifyHook) await onVerifyHook(ctx);
      return validProofs.get(`${ctx.kind}:${ctx.identifier}`) === ctx.proof;
    },
    rateLimits: { tenantWindowMs: 60000, tenantLimit: 100, ownerWindowMs: 60000, ownerLimit: 3 },
  });
  const setNow = t => {
    now = t;
  };
  const setVerifyHook = fn => {
    onVerifyHook = fn;
  };
  const cleanup = async () => {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  };
  return { store, engine, identity, auth, validProofs, setNow, setVerifyHook, cleanup };
}

test('Phase 6: external passkey attestation, proof-gated contact recheck, bounded challenges, atomic rate limits and analytics', async () => {
  const { identity, auth, validProofs, setNow, setVerifyHook, cleanup } = makeFixture({
    maxPendingChallenges: 2,
    challengeTtlMs: 5000,
  });
  try {
    await identity.initialize({
      policy: {
        tenant,
        principals: [
          { id: tenant, kind: 'tenant', parents: [], active: true, grants: { resources: {}, admin: false } },
          { id: 'alice', kind: 'user', parents: [tenant], active: true, grants: { resources: { Note: ['read', 'create'] }, admin: true } },
          { id: 'bob', kind: 'user', parents: [tenant], active: true, grants: { resources: { Note: ['read'] }, admin: false } },
        ],
      },
      credentials: [
        { actor: 'alice', password: 'correct-horse-battery' },
        { actor: 'bob', password: 'another-strong-password' },
      ],
    });

    // Public registration ALWAYS starts unverified
    const reg = await auth.registerIdentity({ actor: 'alice', kind: 'email', identifier: 'Alice@Example.com' });
    assert.equal(reg.verified, false);
    const phoneReg = await auth.registerIdentity({ actor: 'alice', kind: 'phone', identifier: '+14155552671' });

    // Duplicate email identifier rejects via unique claim
    await assert.rejects(
      auth.registerIdentity({ actor: 'alice', kind: 'email', identifier: 'alice@example.com' }),
      { code: 'DUPLICATE_CLAIM' },
    );

    // Attach externally provisioned passkey (WebAuthn ceremony stays external)
    await auth.attachPasskey({ actor: 'alice', credentialId: 'pk-ext-1' });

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

    // Transactional actor recheck: if contact ownership changes during proof verification, commit rejects!
    validProofs.set('phone:+14155552671', 'sms-111');
    setVerifyHook(async () => {
      // Simulate concurrent reassignment of phone to bob before verifyIdentityWithProof commits
      await auth.authEngine.mutate([
        {
          type: 'put',
          record: {
            id: phoneReg.id,
            tenant: `@auth/${tenant}`,
            owner: 'bob',
            model: 'AuthIdentity',
            createdAt: '10000',
            data: { actor: 'bob', kind: 'phone', identifier: '+14155552671', verified: false },
          },
        },
      ]);
    });
    await assert.rejects(
      auth.verifyIdentityWithProof({ kind: 'phone', identifier: '+14155552671', proof: 'sms-111' }),
      { code: 'AUTH_CHANGED' },
    );
    setVerifyHook(null);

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

    // Bounded passkey challenges: maxPendingChallenges = 2 -> 3rd rejects with WORK_LIMIT until expiry
    setNow(11000);
    const chA = await auth.beginPasskeyLogin({ credentialId: 'pk-ext-1' });
    await auth.beginPasskeyLogin({ credentialId: 'pk-ext-1' });
    assert.equal(auth.pendingChallenges(), 2);
    await assert.rejects(auth.beginPasskeyLogin({ credentialId: 'pk-ext-1' }), { code: 'WORK_LIMIT' });

    // Advance clock past TTL (5000ms) -> expired challenges are evicted automatically
    setNow(17000);
    assert.equal(auth.pendingChallenges(), 0);
    // Expired challenge cannot be completed
    const expiredAtt = signExternalPasskeyAttestation(verifierKey, {
      tenant,
      actor: 'alice',
      credentialId: 'pk-ext-1',
      challenge: chA.challenge,
      verified: true,
    });
    await assert.rejects(auth.finishPasskeyLogin({ challengeId: chA.challengeId, attestation: expiredAtt }), {
      code: 'UNAUTHENTICATED',
    });

    // 1) Password login via indexed email (atomic LoginEvent + session issuance)
    setNow(18000);
    const pwSession = await auth.loginWithIdentifier({
      kind: 'email',
      identifier: 'ALICE@example.com',
      password: 'correct-horse-battery',
      operationId: 'op-2',
    });
    assert.equal(pwSession.actor, 'alice');
    assert.equal(pwSession.method, 'password');
    assert.equal(await identity.read(pwSession.token, (_tx, ctx) => ctx.actor), 'alice');

    // 2) External verifier signed attestation passkey login (atomic LoginEvent + session issuance)
    setNow(19000);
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

    // Forged attestation rejects and records denied event (2nd passkey event)
    setNow(20000);
    const ch2 = await auth.beginPasskeyLogin({ credentialId: 'pk-ext-1' });
    const forged = signExternalPasskeyAttestation(randomBytes(32), {
      tenant,
      actor: 'alice',
      credentialId: 'pk-ext-1',
      challenge: ch2.challenge,
      verified: true,
    });
    await assert.rejects(auth.finishPasskeyLogin({ challengeId: ch2.challengeId, attestation: forged }), {
      code: 'UNAUTHENTICATED',
    });

    // 3rd passkey event succeeds; 4th within 60s hits RATE_LIMIT atomically (no session issued!)
    setNow(21000);
    const ch3 = await auth.beginPasskeyLogin({ credentialId: 'pk-ext-1' });
    const att3 = signExternalPasskeyAttestation(verifierKey, {
      tenant,
      actor: 'alice',
      credentialId: 'pk-ext-1',
      challenge: ch3.challenge,
      verified: true,
    });
    await auth.finishPasskeyLogin({ challengeId: ch3.challengeId, attestation: att3 });

    setNow(22000);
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
