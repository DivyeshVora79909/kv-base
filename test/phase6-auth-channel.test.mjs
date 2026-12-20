import test from 'node:test';
import assert from 'node:assert/strict';
import { generateKeyPairSync, randomBytes, sign } from 'node:crypto';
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
} from '../src/index.mjs';

const tenant = 'T_AUTH';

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
  const keyring = createKeyring({
    activeKey: 'k1',
    keys: {
      k1: randomBytes(32),
    },
  });
  let now = 10000;
  const identity = createIdentity({
    engine,
    keyring,
    getRestoreFence: () => 'fence-1',
    clock: () => now,
    passwordPolicy: { N: 1024, maxN: 1024 },
  });
  const auth = createAuthChannel({
    store,
    tenant,
    identity,
    clock: () => now,
    rateLimits: { tenantWindowMs: 60000, tenantLimit: 100, ownerWindowMs: 60000, ownerLimit: 3 },
  });
  const setNow = t => {
    now = t;
  };
  const cleanup = async () => {
    await store.close();
    rmSync(dir, { recursive: true, force: true });
  };
  return { store, engine, identity, auth, setNow, cleanup };
}

test('Phase 6: indexed email/phone identities, mandatory verification, passkey login, rate limits and login analytics', async () => {
  const { identity, auth, setNow, cleanup } = makeFixture();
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

    // Register unverified email + externally provisioned Ed25519 passkey
    await auth.registerIdentity({ actor: 'alice', kind: 'email', identifier: 'Alice@Example.com', verified: false });
    await auth.registerIdentity({ actor: 'alice', kind: 'phone', identifier: '+14155552671', verified: false });

    // Duplicate email identifier rejects via unique claim
    await assert.rejects(
      auth.registerIdentity({ actor: 'alice', kind: 'email', identifier: 'alice@example.com', verified: true }),
      { code: 'DUPLICATE_CLAIM' },
    );

    const { publicKey, privateKey } = generateKeyPairSync('ed25519');
    const publicKeyPem = publicKey.export({ type: 'spki', format: 'pem' }).toString();
    await auth.attachPasskey({ actor: 'alice', credentialId: 'pk-alice-1', publicKeyPem, algorithm: 'ed25519' });

    // Mandatory verified email/phone blocks BOTH password login and passkey login until verified
    await assert.rejects(
      auth.loginWithIdentifier({
        kind: 'email',
        identifier: 'alice@example.com',
        password: 'correct-horse-battery',
        operationId: 'op-1',
      }),
      { code: 'UNAUTHENTICATED' },
    );
    await assert.rejects(auth.beginPasskeyLogin({ credentialId: 'pk-alice-1' }), { code: 'UNAUTHENTICATED' });

    // Verify email identity -> now both email+password and passkey logins succeed
    await auth.verifyIdentity({ kind: 'email', identifier: 'alice@example.com' });

    setNow(11000);
    const pwSession = await auth.loginWithIdentifier({
      kind: 'email',
      identifier: 'ALICE@example.com',
      password: 'correct-horse-battery',
      operationId: 'op-2',
    });
    assert.equal(pwSession.actor, 'alice');
    assert.equal(pwSession.method, 'password');
    // Issued session is accepted by identity.read
    const actor = await identity.read(pwSession.token, (_tx, ctx) => ctx.actor);
    assert.equal(actor, 'alice');

    // Passkey challenge-response login
    setNow(12000);
    const { challengeId, challenge } = await auth.beginPasskeyLogin({ credentialId: 'pk-alice-1' });
    const sig = sign(null, Buffer.from(challenge, 'utf8'), privateKey).toString('base64url');
    const pkSession = await auth.finishPasskeyLogin({ challengeId, signature: sig });
    assert.equal(pkSession.actor, 'alice');
    assert.equal(pkSession.method, 'passkey');
    assert.equal(await identity.read(pkSession.token, (_tx, ctx) => ctx.actor), 'alice');

    // One-time challenge cannot be replayed
    await assert.rejects(auth.finishPasskeyLogin({ challengeId, signature: sig }), { code: 'UNAUTHENTICATED' });

    // Invalid passkey signature is rejected and recorded
    setNow(13000);
    const ch2 = await auth.beginPasskeyLogin({ credentialId: 'pk-alice-1' });
    const badSig = randomBytes(64).toString('base64url');
    await assert.rejects(auth.finishPasskeyLogin({ challengeId: ch2.challengeId, signature: badSig }), {
      code: 'UNAUTHENTICATED',
    });

    // Owner rate limit (3 events per 60s per channel): 2 passkey events so far (1 ok + 1 denied),
    // 3rd succeeds, 4th within same 60s window hits RATE_LIMIT!
    setNow(14000);
    const ch3 = await auth.beginPasskeyLogin({ credentialId: 'pk-alice-1' });
    const sig3 = sign(null, Buffer.from(ch3.challenge, 'utf8'), privateKey).toString('base64url');
    await auth.finishPasskeyLogin({ challengeId: ch3.challengeId, signature: sig3 });

    setNow(15000);
    const ch4 = await auth.beginPasskeyLogin({ credentialId: 'pk-alice-1' });
    const sig4 = sign(null, Buffer.from(ch4.challenge, 'utf8'), privateKey).toString('base64url');
    await assert.rejects(auth.finishPasskeyLogin({ challengeId: ch4.challengeId, signature: sig4 }), {
      code: 'RATE_LIMIT',
    });

    // Index-based login analytics
    const tenantStats = await auth.loginAnalytics();
    assert.equal(tenantStats.total, 4n); // 1 password + 3 passkey (2 ok, 1 denied)
    assert.equal(tenantStats.counts.password, 1n);
    assert.equal(tenantStats.counts.passkey, 3n);
    assert.equal(tenantStats.mode, 'passkey');

    const userStats = await auth.loginAnalytics({ actor: 'alice' });
    assert.equal(userStats.total, 4n);

    const methodStats = await auth.loginAnalytics({ method: 'passkey' });
    assert.equal(methodStats.total, 3n);

    await auth.check();
  } finally {
    await cleanup();
  }
});
