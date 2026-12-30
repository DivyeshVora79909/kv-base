import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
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
 * verified passkey credentials, and indexed login/abuse analytics.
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
          active: { type: 'boolean' },
        },
        required: ['actor', 'credentialId', 'active'],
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

/** Sign an HMAC attestation produced by an external WebAuthn/passkey verifier service. */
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
 *   verification requires a trusted proof/OTP callback and rechecks actor ownership
 *   inside the committing transaction.
 * - Passkey login consumes signed attestations from an external verifier
 *   (`externalVerifierKey` or custom `passkeyVerifier`); WebAuthn ceremony and
 *   passkey enrollment remain external to the harness.
 * - Pending passkey challenges are bounded by `maxPendingChallenges` with eager
 *   expiry eviction.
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
  clock = Date.now,
  challengeTtlMs = 120000,
  maxPendingChallenges = 1024,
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
  if (identity.tenant !== tenant) invalid('Identity tenant mismatch');
  if (contactVerifier !== undefined && typeof contactVerifier !== 'function')
    invalid('contactVerifier must be a function');
  if (passkeyVerifier !== undefined && typeof passkeyVerifier !== 'function')
    invalid('passkeyVerifier must be a function');
  if (!Number.isSafeInteger(maxPendingChallenges) || maxPendingChallenges < 1)
    invalid('maxPendingChallenges must be a positive integer');
  if (!Number.isSafeInteger(challengeTtlMs) || challengeTtlMs < 1)
    invalid('challengeTtlMs must be a positive integer');

  const authTenant = `@auth/${tenant}`;
  const catalog = prepareCatalog(
    { name: 'kv-base-auth-channel', version: '1', models: authChannelModels() },
    { monoids: authChannelMonoids() },
  );
  const authEngine = createEngine({ store, catalog, tenant: authTenant });
  const challenges = new Map();
  const now = () => {
    const value = clock();
    const t = typeof value === 'bigint' ? Number(value) : value;
    if (!Number.isSafeInteger(t) || t < 0) invalid('Expected a nonnegative millisecond clock');
    return t;
  };
  let seq = 0;
  const nextId = prefix => `${prefix}_${now()}_${++seq}_${randomBytes(6).toString('hex')}`;

  function pruneExpiredChallenges(currentMs) {
    for (const [id, entry] of challenges) {
      if (entry.expiresAt <= currentMs) challenges.delete(id);
    }
  }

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
   * verifier, rechecking inside the committing transaction that the contact still
   * belongs to the same actor for whom the proof was verified.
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
      if (!rec || rec.data.actor !== existing.actor)
        fail('AUTH_CHANGED', 'Contact ownership changed during proof verification');
      const updated = { ...rec, data: { ...rec.data, verified: true, verifiedAt: ts } };
      await mutateInTransaction(tx, catalog, authTenant, [{ type: 'put', record: updated }]);
      return { id: updated.id, actor: updated.data.actor, kind, identifier: norm, verified: true };
    });
  }

  /** Register an externally provisioned passkey credential (enrollment & WebAuthn stay external). */
  async function attachPasskey({ actor, credentialId }) {
    decodeDomain('id', actor);
    decodeDomain('id', credentialId);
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
          data: { actor, credentialId, active: true },
        },
      },
    ]);
    return { id, actor, credentialId };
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

  const txRecordedEvents = new WeakSet();

  async function enforceLoginInTransaction(tx, actor, at, channel = 'password') {
    if (txRecordedEvents.has(tx)) return;
    if (!(await hasVerifiedContactInTx(tx, actor)))
      denied('A verified email or phone identity is required');
    await recordLoginEventInTx(tx, {
      actor,
      method: 'password',
      channel,
      outcome: 'ok',
      at,
    });
    txRecordedEvents.add(tx);
  }

  /** Enforce mandatory verified contact, rolling rate limits and atomic
   * AuthLoginEvent recording for an already-resolved actor (used by /v1/login
   * so legacy username login can never bypass verified-contact enforcement).
   */
  async function loginForActor({ actor, password, operationId, channel = 'password' }) {
    decodeDomain('id', actor);
    const verified = await authEngine.read(tx => hasVerifiedContactInTx(tx, actor));
    if (!verified) denied('A verified email or phone identity is required before login');

    const at = now();
    try {
      const session = await identity.login(
        { actor, password, operationId },
        {
          onSessionInTransaction: (tx, loggedInActor, time) =>
            enforceLoginInTransaction(tx, loggedInActor, time, channel),
        },
      );
      return { ...session, actor, method: 'password' };
    } catch (error) {
      if (error.code === 'UNAUTHENTICATED') {
        try {
          await authEngine.transact(tx =>
            recordLoginEventInTx(tx, {
              actor,
              method: 'password',
              channel,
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

  /** Login by indexed email/phone + password. */
  async function loginWithIdentifier({ kind, identifier, password, operationId }) {
    const resolved = await resolveIdentifier({ kind, identifier });
    if (!resolved) denied('Unknown authentication identifier');
    return loginForActor({ actor: resolved.actor, password, operationId, channel: kind });
  }

  /** Called inside an OTP proof completion transaction to record the rate-limited
   * OTP AuthLoginEvent (and establish/verify matching contact ownership)
   * atomically with session issuance.
   */
  async function recordOtpSessionInTransaction(tx, { actor, channel, contact, at }) {
    const method = channel === 'phone' ? 'phone_otp' : 'email_otp';
    if (contact) {
      const norm = normalizeIdentifier(channel, contact);
      const root = await readRoot(tx, catalog, {
        tenant: authTenant,
        index: AUTH_IDENTIFIERS_INDEX,
        partition: [channel, norm],
      });
      if (root) {
        const rec = await tx.get(sourceKey(authTenant, root.sourceId));
        if (!rec || rec.data.actor !== actor) denied('Contact ownership mismatch during OTP completion');
        if (!rec.data.verified) {
          const updated = { ...rec, data: { ...rec.data, verified: true, verifiedAt: String(at) } };
          await mutateInTransaction(tx, catalog, authTenant, [{ type: 'put', record: updated }]);
        }
      } else {
        const id = nextId('ident');
        await mutateInTransaction(tx, catalog, authTenant, [
          {
            type: 'put',
            record: {
              id,
              tenant: authTenant,
              owner: actor,
              model: 'AuthIdentity',
              createdAt: String(at),
              data: {
                actor,
                kind: channel,
                identifier: norm,
                verified: true,
                verifiedAt: String(at),
              },
            },
          },
        ]);
      }
    } else if (!(await hasVerifiedContactInTx(tx, actor))) {
      denied('A verified email or phone identity is required');
    }
    await recordLoginEventInTx(tx, { actor, method, channel, outcome: 'ok', at });
  }

  /** Record a failed OTP verification attempt inside the committing transaction
   * so OTP brute-force attempts count against AuthLoginEvent rate limits and analytics.
   */
  async function recordOtpFailureInTransaction(tx, { actor, channel, at }) {
    const method = channel === 'phone' ? 'phone_otp' : 'email_otp';
    await recordLoginEventInTx(tx, { actor, method, channel, outcome: 'denied', at });
  }

  /** Issue a bounded, expiring one-time cryptographic challenge for external passkey verification. */
  async function beginPasskeyLogin({ credentialId }) {
    decodeDomain('id', credentialId);
    const currentMs = now();
    pruneExpiredChallenges(currentMs);
    if (challenges.size >= maxPendingChallenges)
      fail('WORK_LIMIT', 'Passkey challenge admission budget exceeded');

    const pk = await authEngine.read(async tx => {
      const root = await readRoot(tx, catalog, {
        tenant: authTenant,
        index: AUTH_PASSKEY_INDEX,
        partition: [credentialId],
      });
      if (!root) denied('Unknown or inactive passkey');
      const rec = await tx.get(sourceKey(authTenant, root.sourceId));
      if (rec?.model !== 'AuthPasskey' || !rec.data.active || rec.data.credentialId !== credentialId)
        denied('Unknown or inactive passkey');
      if (!(await hasVerifiedContactInTx(tx, rec.data.actor)))
        denied('A verified email or phone identity is required even for passkey login');
      return { recordId: rec.id, actor: rec.data.actor };
    });

    // Concurrent starts may have filled the channel during the awaited reads.
    // Check and publish in one synchronous turn, with a fresh expiry clock.
    const issuedAt = now();
    pruneExpiredChallenges(issuedAt);
    if (challenges.size >= maxPendingChallenges)
      fail('WORK_LIMIT', 'Passkey challenge admission budget exceeded');
    const challengeId = nextId('chg');
    const challenge = randomBytes(32).toString('base64url');
    const expiresAt = issuedAt + challengeTtlMs;
    if (!Number.isSafeInteger(expiresAt)) invalid('Challenge deadline overflow');
    challenges.set(challengeId, {
      challenge,
      credentialId,
      recordId: pk.recordId,
      actor: pk.actor,
      expiresAt,
    });
    return { challengeId, challenge, expiresAt };
  }

  /** Verify signed attestation from the external passkey verifier, then atomically
   * re-check verified contact, enforce rolling rate limits, record AuthLoginEvent,
   * and issue the session in ONE transaction.
   */
  async function finishPasskeyLogin({ challengeId, attestation }) {
    if (typeof challengeId !== 'string') denied('Invalid passkey attestation');
    const at = now();
    const entry = challenges.get(challengeId);
    challenges.delete(challengeId); // One-time challenge consumption
    pruneExpiredChallenges(at);
    if (!entry || entry.expiresAt <= at) denied('Challenge missing or expired');
    function liveTime() {
      const time = now();
      if (time >= entry.expiresAt) denied('Challenge expired');
      return time;
    }

    let valid = false;
    if (passkeyVerifier) {
      valid =
        (await passkeyVerifier({
          tenant,
          actor: entry.actor,
          credentialId: entry.credentialId,
          challenge: entry.challenge,
          attestation,
        })) === true;
    } else if (attestation !== undefined && externalVerifierKey) {
      valid = verifyExternalAttestation(externalVerifierKey, attestation, {
        tenant,
        actor: entry.actor,
        credentialId: entry.credentialId,
        challenge: entry.challenge,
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
      denied('Invalid passkey attestation');
    }

    // The verifier ran outside the transaction. Protect the original
    // credential record against retirement, reassignment or replacement
    // while rechecking the contact and publishing the event and session.
    const acceptedAt = liveTime();
    const session = await store.transact(async tx => {
      const credential = await tx.get(sourceKey(authTenant, entry.recordId));
      if (credential?.model !== 'AuthPasskey' || !credential.data.active ||
          credential.data.actor !== entry.actor || credential.data.credentialId !== entry.credentialId)
        denied('Passkey changed during verification');
      if (!(await hasVerifiedContactInTx(tx, entry.actor)))
        denied('A verified email or phone identity is required');
      await recordLoginEventInTx(tx, {
        actor: entry.actor,
        method: 'passkey',
        channel: 'passkey',
        outcome: 'ok',
        at: acceptedAt,
      });
      return identity.issueSessionInTransaction(tx, entry.actor);
    }, { beforeCommit: liveTime });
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
    tenant,
    authEngine,
    registerIdentity,
    verifyIdentityWithProof,
    resolveIdentifier,
    attachPasskey,
    loginForActor,
    loginWithIdentifier,
    enforceLoginInTransaction,
    recordOtpSessionInTransaction,
    recordOtpFailureInTransaction,
    beginPasskeyLogin,
    finishPasskeyLogin,
    loginAnalytics,
    pendingChallenges: () => {
      pruneExpiredChallenges(now());
      return challenges.size;
    },
    check: () => authEngine.check(),
  });
}
