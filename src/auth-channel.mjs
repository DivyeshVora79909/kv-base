import { createHash, createHmac, createPublicKey, randomBytes, timingSafeEqual, verify } from 'node:crypto';
import { prepareCatalog } from './catalog.mjs';
import { createEngine } from './lifecycle.mjs';
import { defineWindow } from './constraints.mjs';
import { standardMonoids, createFrequencyMonoid } from './monoids.mjs';
import { mutateInTransaction } from './mutate.mjs';
import { readRoot, treeAggregate } from './tree.mjs';
import { sourceKey } from './keys.mjs';
import { canonical, cloneData, decodeDomain, fail, freezeDeep } from './values.mjs';

const invalid = msg => fail('INVALID_AUTH', msg);
const denied = msg => fail('UNAUTHENTICATED', msg ?? 'Authentication failed');
const idField = { type: 'string', minLength: 1 };
const intField = { type: 'string', pattern: '^(0|-?[1-9][0-9]*)$' };

export const AUTH_IDENTIFIERS_INDEX = ['AuthIdentity', ['kind', 'identifier'], ['createdAt']];
export const AUTH_USER_VERIFIED_INDEX = ['AuthIdentity', ['actor', 'verified'], ['createdAt']];
export const AUTH_PASSKEY_INDEX = ['AuthPasskey', ['credentialId'], ['createdAt']];
export const AUTH_LOGIN_TENANT_INDEX = ['AuthLoginEvent', [], ['at']];
export const AUTH_LOGIN_USER_INDEX = ['AuthLoginEvent', ['actor'], ['at']];
export const AUTH_LOGIN_METHOD_INDEX = ['AuthLoginEvent', ['method'], ['at']];

const authMethods = ['password', 'email_otp', 'phone_otp', 'passkey'];
const authMethodFreq = createFrequencyMonoid(authMethods);

const tenantRateWindow = defineWindow({
  model: 'AuthLoginEvent',
  slot: 'tenantRate',
  partition: [{ field: 'channel' }],
  time: { field: 'at' },
  duration: { field: 'tenantWindowMs' },
  max: { field: 'tenantLimit' },
  optional: true,
});

const ownerRateWindow = defineWindow({
  model: 'AuthLoginEvent',
  slot: 'ownerRate',
  partition: [{ field: 'actor' }, { field: 'channel' }],
  time: { field: 'at' },
  duration: { field: 'ownerWindowMs' },
  max: { field: 'ownerLimit' },
  optional: true,
});

export const AUTH_TENANT_RATE_INDEX = tenantRateWindow.index;
export const AUTH_OWNER_RATE_INDEX = ownerRateWindow.index;

/** Ordinary private models for decoupled authentication identities, externally
 * provisioned passkey credentials, and indexed login/abuse analytics.
 */
export function authChannelModels() {
  return {
    AuthIdentity: {
      schema: {
        type: 'object',
        properties: {
          actor: idField,
          kind: { type: 'string', enum: ['email', 'phone'] },
          identifier: idField,
          verified: { type: 'boolean' },
          verifiedAt: intField,
        },
        required: ['actor', 'kind', 'identifier', 'verified'],
        additionalProperties: false,
      },
      uniqueness: [{ slot: 'unique_identifier', fields: [{ field: 'kind' }, { field: 'identifier' }] }],
      indexes: [
        {
          version: '1',
          partitionFields: ['kind', 'identifier'],
          orderFields: ['createdAt'],
          roles: { kind: 'string', identifier: 'string', createdAt: 'integer' },
          inputs: { one: 'integer' },
          aggregates: { count: { monoid: 'sum', input: 'one' } },
        },
        {
          version: '1',
          partitionFields: ['actor', 'verified'],
          orderFields: ['createdAt'],
          roles: { actor: 'id', verified: 'boolean', createdAt: 'integer' },
          inputs: { one: 'integer' },
          aggregates: { count: { monoid: 'sum', input: 'one' } },
        },
      ],
      memberships: [
        {
          slot: 'byIdentifier',
          index: AUTH_IDENTIFIERS_INDEX,
          partition: [{ field: 'kind' }, { field: 'identifier' }],
          order: [{ header: 'createdAt' }],
          inputs: { one: { constant: '1' } },
          onMissing: 'reject',
        },
        {
          slot: 'byActorVerified',
          index: AUTH_USER_VERIFIED_INDEX,
          partition: [{ field: 'actor' }, { field: 'verified' }],
          order: [{ header: 'createdAt' }],
          inputs: { one: { constant: '1' } },
          onMissing: 'reject',
        },
      ],
    },
    AuthPasskey: {
      schema: {
        type: 'object',
        properties: {
          actor: idField,
          credentialId: idField,
          publicKeyPem: idField,
          algorithm: { type: 'string', enum: ['ed25519', 'ecdsa-p256', 'external'] },
          active: { type: 'boolean' },
        },
        required: ['actor', 'credentialId', 'algorithm', 'active'],
        additionalProperties: false,
      },
      uniqueness: [{ slot: 'unique_passkey', fields: [{ field: 'credentialId' }] }],
      indexes: [
        {
          version: '1',
          partitionFields: ['credentialId'],
          orderFields: ['createdAt'],
          roles: { credentialId: 'id', createdAt: 'integer' },
          inputs: { one: 'integer' },
          aggregates: { count: { monoid: 'sum', input: 'one' } },
        },
      ],
      memberships: [
        {
          slot: 'byCredentialId',
          index: AUTH_PASSKEY_INDEX,
          partition: [{ field: 'credentialId' }],
          order: [{ header: 'createdAt' }],
          inputs: { one: { constant: '1' } },
          onMissing: 'reject',
        },
      ],
    },
    AuthLoginEvent: {
      schema: {
        type: 'object',
        properties: {
          actor: idField,
          method: { type: 'string', enum: authMethods },
          channel: idField,
          outcome: { type: 'string', enum: ['ok', 'denied'] },
          at: intField,
          tenantWindowMs: intField,
          tenantLimit: intField,
          ownerWindowMs: intField,
          ownerLimit: intField,
        },
        required: ['actor', 'method', 'channel', 'outcome', 'at', 'tenantWindowMs', 'ownerWindowMs'],
        additionalProperties: false,
      },
      indexes: [
        {
          version: '1',
          partitionFields: [],
          orderFields: ['at'],
          roles: { at: 'integer' },
          inputs: { one: 'integer', method: 'string' },
          aggregates: {
            total: { monoid: 'sum', input: 'one' },
            methods: { monoid: 'authMethodFreq', input: 'method' },
          },
        },
        {
          version: '1',
          partitionFields: ['actor'],
          orderFields: ['at'],
          roles: { actor: 'id', at: 'integer' },
          inputs: { one: 'integer', method: 'string' },
          aggregates: {
            total: { monoid: 'sum', input: 'one' },
            methods: { monoid: 'authMethodFreq', input: 'method' },
          },
        },
        {
          version: '1',
          partitionFields: ['method'],
          orderFields: ['at'],
          roles: { method: 'string', at: 'integer' },
          inputs: { one: 'integer' },
          aggregates: { total: { monoid: 'sum', input: 'one' } },
        },
        ...tenantRateWindow.declaration.indexes,
        ...ownerRateWindow.declaration.indexes,
      ],
      memberships: [
        {
          slot: 'byTenantTime',
          index: AUTH_LOGIN_TENANT_INDEX,
          partition: [],
          order: [{ field: 'at' }],
          inputs: { one: { constant: '1' }, method: { field: 'method' } },
          onMissing: 'reject',
        },
        {
          slot: 'byActorTime',
          index: AUTH_LOGIN_USER_INDEX,
          partition: [{ field: 'actor' }],
          order: [{ field: 'at' }],
          inputs: { one: { constant: '1' }, method: { field: 'method' } },
          onMissing: 'reject',
        },
        {
          slot: 'byMethodTime',
          index: AUTH_LOGIN_METHOD_INDEX,
          partition: [{ field: 'method' }],
          order: [{ field: 'at' }],
          inputs: { one: { constant: '1' } },
          onMissing: 'reject',
        },
        ...tenantRateWindow.declaration.memberships,
        ...ownerRateWindow.declaration.memberships,
      ],
    },
  };
}

export function authChannelMonoids() {
  return freezeDeep({ ...standardMonoids, authMethodFreq });
}

function normalizeIdentifier(kind, value) {
  if (typeof value !== 'string' || !value.trim().length) invalid('Identifier must be a nonempty string');
  if (kind === 'email') return value.trim().toLowerCase();
  if (kind === 'phone') {
    const trimmed = value.trim();
    if (!/^\+[1-9][0-9]{7,14}$/.test(trimmed)) invalid('Phone identifier must be E.164');
    return trimmed;
  }
  invalid(`Unsupported identifier kind ${kind}`);
}

/** Verify standard WebAuthn assertion payload ({ authenticatorData, clientDataJSON, signature })
 * against expected challenge, origin, UP flag and stored public key.
 */
function verifyWebAuthnAssertion({ assertion, expectedChallenge, expectedOrigin, publicKeyPem, algorithm }) {
  if (
    !assertion ||
    typeof assertion !== 'object' ||
    typeof assertion.authenticatorData !== 'string' ||
    typeof assertion.clientDataJSON !== 'string' ||
    typeof assertion.signature !== 'string'
  )
    return false;
  let clientData;
  try {
    const rawClientData = Buffer.from(assertion.clientDataJSON, 'base64url');
    clientData = JSON.parse(rawClientData.toString('utf8'));
  } catch {
    return false;
  }
  if (clientData.type !== 'webauthn.get' || clientData.challenge !== expectedChallenge) return false;
  if (expectedOrigin && clientData.origin !== expectedOrigin) return false;

  const authData = Buffer.from(assertion.authenticatorData, 'base64url');
  // Minimum WebAuthn authenticatorData length is 37 bytes; bit 0 of byte 32 is User Present (UP)
  if (authData.length < 37 || (authData[32] & 0x01) === 0) return false;

  const clientDataHash = createHash('sha256').update(Buffer.from(assertion.clientDataJSON, 'base64url')).digest();
  const signedPayload = Buffer.concat([authData, clientDataHash]);
  const sigBytes = Buffer.from(assertion.signature, 'base64url');
  const pubKey = createPublicKey(publicKeyPem);
  const alg = algorithm === 'ed25519' ? null : 'sha256';
  return verify(alg, signedPayload, pubKey, sigBytes);
}

/** Verify an HMAC-signed attestation from a trusted external passkey/WebAuthn service. */
export function signExternalPasskeyAttestation(secretKey, payload) {
  const mac = createHmac('sha256', secretKey).update(canonical(payload)).digest('base64url');
  return { payload, mac };
}

function verifyExternalAttestation(secretKey, attestation, expected) {
  if (!attestation?.payload || typeof attestation.mac !== 'string') return false;
  const p = attestation.payload;
  if (
    p.tenant !== expected.tenant ||
    p.actor !== expected.actor ||
    p.credentialId !== expected.credentialId ||
    p.challenge !== expected.challenge ||
    p.verified !== true
  )
    return false;
  const want = createHmac('sha256', secretKey).update(canonical(p)).digest();
  const got = Buffer.from(attestation.mac, 'base64url');
  return got.length === want.length && timingSafeEqual(got, want);
}

/** Independent authentication channel layered cleanly above createIdentity.
 * - Contacts always start unverified unless explicitly bootstrapped by an operator;
 *   verification requires a trusted proof/OTP callback.
 * - Passkey login supports both signed attestations from an external verifier
 *   (or custom `passkeyVerifier`) and standard WebAuthn assertions.
 * - LoginEvent recording (with rolling rate limits) and session issuance commit
 *   atomically inside one single transaction.
 */
export function createAuthChannel({
  store,
  tenant,
  identity,
  contactVerifier,
  passkeyVerifier,
  externalVerifierKey,
  expectedOrigin,
  clock = Date.now,
  challengeTtlMs = 120000,
  rateLimits = {
    tenantWindowMs: 60000,
    tenantLimit: 1000,
    ownerWindowMs: 60000,
    ownerLimit: 20,
  },
} = {}) {
  if (!store || typeof store.read !== 'function' || typeof store.transact !== 'function')
    invalid('Store is required');
  decodeDomain('id', tenant);
  if (!identity || typeof identity.issueSessionInTransaction !== 'function')
    invalid('Identity instance is required');
  if (contactVerifier !== undefined && typeof contactVerifier !== 'function')
    invalid('contactVerifier must be a function');
  if (passkeyVerifier !== undefined && typeof passkeyVerifier !== 'function')
    invalid('passkeyVerifier must be a function');

  const authTenant = `@auth/${tenant}`;
  const catalog = prepareCatalog(
    { name: 'kv-base-auth-channel', version: '1', models: authChannelModels() },
    { monoids: authChannelMonoids() },
  );
  const authEngine = createEngine({ store, catalog, tenant: authTenant });
  const challenges = new Map();
  const now = () => {
    const t = clock();
    return typeof t === 'bigint' ? Number(t) : t;
  };
  let seq = 0;
  const nextId = prefix => `${prefix}_${now()}_${++seq}_${randomBytes(6).toString('hex')}`;

  /** Register a decoupled email or phone identity. Always starts unverified
   * unless `trustedBootstrap: true` is explicitly passed by an operator.
   */
  async function registerIdentity({ actor, kind, identifier, trustedBootstrap = false }) {
    decodeDomain('id', actor);
    const norm = normalizeIdentifier(kind, identifier);
    const ts = String(now());
    const id = nextId('ident');
    const verified = trustedBootstrap === true;
    await authEngine.mutate([
      {
        type: 'put',
        record: {
          id,
          tenant: authTenant,
          owner: actor,
          model: 'AuthIdentity',
          createdAt: ts,
          data: {
            actor,
            kind,
            identifier: norm,
            verified,
            ...(verified ? { verifiedAt: ts } : {}),
          },
        },
      },
    ]);
    return { id, actor, kind, identifier: norm, verified };
  }

  /** Verify an email or phone identity through the configured trusted proof/OTP
   * verifier before flipping `verified: true` transactionally.
   */
  async function verifyIdentityWithProof({ kind, identifier, proof }) {
    if (!contactVerifier) invalid('A trusted contactVerifier is required to verify identities');
    const norm = normalizeIdentifier(kind, identifier);
    const existing = await resolveIdentifier({ kind, identifier: norm });
    if (!existing) fail('NOT_FOUND', 'Unknown authentication identifier');
    const ok = await contactVerifier({ tenant, actor: existing.actor, kind, identifier: norm, proof });
    if (ok !== true) denied('Contact verification proof rejected');
    const ts = String(now());
    return authEngine.transact(async tx => {
      const root = await readRoot(tx, catalog, {
        tenant: authTenant,
        index: AUTH_IDENTIFIERS_INDEX,
        partition: [kind, norm],
      });
      if (!root) fail('NOT_FOUND', 'Unknown authentication identifier');
      const rec = await tx.get(sourceKey(authTenant, root.sourceId));
      const updated = { ...rec, data: { ...rec.data, verified: true, verifiedAt: ts } };
      await mutateInTransaction(tx, catalog, authTenant, [{ type: 'put', record: updated }]);
      return { id: updated.id, actor: updated.data.actor, kind, identifier: norm, verified: true };
    });
  }

  /** Register an externally provisioned passkey credential (enrollment stays external). */
  async function attachPasskey({ actor, credentialId, publicKeyPem, algorithm = 'external' }) {
    decodeDomain('id', actor);
    decodeDomain('id', credentialId);
    if (algorithm !== 'external') {
      if (typeof publicKeyPem !== 'string') invalid('publicKeyPem is required for local WebAuthn verification');
      createPublicKey(publicKeyPem);
    }
    const ts = String(now());
    const id = nextId('pk');
    await authEngine.mutate([
      {
        type: 'put',
        record: {
          id,
          tenant: authTenant,
          owner: actor,
          model: 'AuthPasskey',
          createdAt: ts,
          data: {
            actor,
            credentialId,
            ...(publicKeyPem ? { publicKeyPem } : {}),
            algorithm,
            active: true,
          },
        },
      },
    ]);
    return { id, actor, credentialId, algorithm };
  }

  async function resolveIdentifier({ kind, identifier }) {
    const norm = normalizeIdentifier(kind, identifier);
    return authEngine.read(async tx => {
      const root = await readRoot(tx, catalog, {
        tenant: authTenant,
        index: AUTH_IDENTIFIERS_INDEX,
        partition: [kind, norm],
      });
      if (!root) return null;
      const rec = await tx.get(sourceKey(authTenant, root.sourceId));
      return rec ? cloneData(rec.data) : null;
    });
  }

  async function hasVerifiedContactInTx(tx, actor) {
    const agg = await treeAggregate(tx, catalog, {
      tenant: authTenant,
      index: AUTH_USER_VERIFIED_INDEX,
      partition: [actor, true],
    });
    return (agg.count ?? 0n) > 0n;
  }

  async function recordLoginEventInTx(tx, { actor, method, channel, outcome, at }) {
    const id = nextId('login');
    const data = {
      actor,
      method,
      channel,
      outcome,
      at: String(at),
      tenantWindowMs: String(rateLimits.tenantWindowMs),
      ownerWindowMs: String(rateLimits.ownerWindowMs),
      ...(rateLimits.tenantLimit !== undefined ? { tenantLimit: String(rateLimits.tenantLimit) } : {}),
      ...(rateLimits.ownerLimit !== undefined ? { ownerLimit: String(rateLimits.ownerLimit) } : {}),
    };
    await mutateInTransaction(tx, catalog, authTenant, [
      {
        type: 'put',
        record: { id, tenant: authTenant, owner: actor, model: 'AuthLoginEvent', createdAt: String(at), data },
      },
    ]);
  }

  /** Login by indexed email/phone + password.
   * Re-verifies mandatory contact and records rate-limited AuthLoginEvent
   * atomically inside the exact same transaction as session issuance.
   */
  async function loginWithIdentifier({ kind, identifier, password, operationId }) {
    const resolved = await resolveIdentifier({ kind, identifier });
    if (!resolved) denied('Unknown authentication identifier');
    const verified = await authEngine.read(tx => hasVerifiedContactInTx(tx, resolved.actor));
    if (!verified) denied('A verified email or phone identity is required before login');

    const at = now();
    try {
      const session = await identity.login(
        { actor: resolved.actor, password, operationId },
        {
          onSessionInTransaction: async (tx, actor, time) => {
            if (!(await hasVerifiedContactInTx(tx, actor)))
              denied('A verified email or phone identity is required');
            await recordLoginEventInTx(tx, { actor, method: 'password', channel: kind, outcome: 'ok', at: time });
          },
        },
      );
      return { ...session, actor: resolved.actor, method: 'password' };
    } catch (error) {
      if (error.code === 'UNAUTHENTICATED') {
        try {
          await authEngine.transact(tx =>
            recordLoginEventInTx(tx, {
              actor: resolved.actor,
              method: 'password',
              channel: kind,
              outcome: 'denied',
              at,
            }),
          );
        } catch (rateErr) {
          if (rateErr.code === 'RATE_LIMIT') throw rateErr;
        }
      }
      throw error;
    }
  }

  /** Issue a one-time cryptographic challenge for passkey login. */
  async function beginPasskeyLogin({ credentialId }) {
    decodeDomain('id', credentialId);
    const pk = await authEngine.read(async tx => {
      const root = await readRoot(tx, catalog, {
        tenant: authTenant,
        index: AUTH_PASSKEY_INDEX,
        partition: [credentialId],
      });
      if (!root) return null;
      const rec = await tx.get(sourceKey(authTenant, root.sourceId));
      return rec?.data?.active ? rec.data : null;
    });
    if (!pk) denied('Unknown or inactive passkey');
    const verified = await authEngine.read(tx => hasVerifiedContactInTx(tx, pk.actor));
    if (!verified) denied('A verified email or phone identity is required even for passkey login');

    const challengeId = nextId('chg');
    const challenge = randomBytes(32).toString('base64url');
    const expiresAt = now() + challengeTtlMs;
    challenges.set(challengeId, {
      challenge,
      credentialId,
      actor: pk.actor,
      publicKeyPem: pk.publicKeyPem,
      algorithm: pk.algorithm,
      expiresAt,
    });
    return { challengeId, challenge, expiresAt };
  }

  /** Verify passkey assertion (via external verifier attestation OR standard
   * WebAuthn assertion), then atomically re-check verified contact, enforce
   * rolling rate limits, record AuthLoginEvent, and issue the session in ONE transaction.
   */
  async function finishPasskeyLogin({ challengeId, attestation, webauthn }) {
    if (typeof challengeId !== 'string') denied('Invalid passkey assertion');
    const entry = challenges.get(challengeId);
    challenges.delete(challengeId); // One-time challenge consumption
    const at = now();
    if (!entry || entry.expiresAt < at) denied('Challenge missing or expired');

    let valid = false;
    if (passkeyVerifier) {
      valid =
        (await passkeyVerifier({
          tenant,
          actor: entry.actor,
          credentialId: entry.credentialId,
          challenge: entry.challenge,
          attestation,
          webauthn,
        })) === true;
    } else if (attestation !== undefined && externalVerifierKey) {
      valid = verifyExternalAttestation(externalVerifierKey, attestation, {
        tenant,
        actor: entry.actor,
        credentialId: entry.credentialId,
        challenge: entry.challenge,
      });
    } else if (webauthn !== undefined && entry.publicKeyPem && entry.algorithm !== 'external') {
      valid = verifyWebAuthnAssertion({
        assertion: webauthn,
        expectedChallenge: entry.challenge,
        expectedOrigin,
        publicKeyPem: entry.publicKeyPem,
        algorithm: entry.algorithm,
      });
    }

    if (!valid) {
      await authEngine.transact(tx =>
        recordLoginEventInTx(tx, {
          actor: entry.actor,
          method: 'passkey',
          channel: 'passkey',
          outcome: 'denied',
          at,
        }),
      );
      denied('Invalid passkey assertion');
    }

    // Single atomic transaction: recheck verified contact + record rate-limited
    // AuthLoginEvent + issue session together or roll back all of them.
    const session = await store.transact(async tx => {
      if (!(await hasVerifiedContactInTx(tx, entry.actor)))
        denied('A verified email or phone identity is required');
      await recordLoginEventInTx(tx, {
        actor: entry.actor,
        method: 'passkey',
        channel: 'passkey',
        outcome: 'ok',
        at,
      });
      return identity.issueSessionInTransaction(tx, entry.actor);
    });
    return { ...session, actor: entry.actor, method: 'passkey' };
  }

  /** Index-based login analytics over Tenant+Time, User+Time, and Method+Time. */
  async function loginAnalytics({ actor, method, range = {} } = {}) {
    return authEngine.read(async tx => {
      if (actor !== undefined) {
        const agg = await treeAggregate(
          tx,
          catalog,
          { tenant: authTenant, index: AUTH_LOGIN_USER_INDEX, partition: [actor] },
          range,
        );
        return { total: agg.total, ...authMethodFreq.finalize(agg.methods) };
      }
      if (method !== undefined) {
        const agg = await treeAggregate(
          tx,
          catalog,
          { tenant: authTenant, index: AUTH_LOGIN_METHOD_INDEX, partition: [method] },
          range,
        );
        return { total: agg.total, method };
      }
      const agg = await treeAggregate(
        tx,
        catalog,
        { tenant: authTenant, index: AUTH_LOGIN_TENANT_INDEX, partition: [] },
        range,
      );
      return { total: agg.total, ...authMethodFreq.finalize(agg.methods) };
    });
  }

  return freezeDeep({
    authEngine,
    registerIdentity,
    verifyIdentityWithProof,
    resolveIdentifier,
    attachPasskey,
    loginWithIdentifier,
    beginPasskeyLogin,
    finishPasskeyLogin,
    loginAnalytics,
    check: () => authEngine.check(),
  });
}
