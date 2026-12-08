/**
 * The Lua ports in `src/lua/rate.ts` against their JavaScript originals from
 * `@workflow/world`, evaluated in Redis: a table of boundary inputs and
 * seeded random ones. Results must be equal, to the microsecond.
 */
import {
  decideRateLimit,
  decideRateWake,
  MAX_RATE_PERIOD_MS,
  MAX_RATE_WAIT_MS,
  RATE_MAX_LATE_WAKES,
  rateGraceMs,
  rateLateAdmitMaxMs,
} from '@workflow/world';
import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { LUA_RATE } from '../src/lua/rate.js';
import { RATE_SCRIPT_CONSTANTS } from '../src/storage/rate.js';
import { createTestRedis } from './helpers.js';

type LimitCase = {
  fn: 'limit';
  tatUs: number | null;
  intervalUs: number;
  toleranceUs: number | null;
  nowUs: number;
  deadlineUs: number;
};
type GraceCase = { fn: 'grace'; periodMs: number; lateWakes: number | null };
type AdmitCase = { fn: 'admit'; periodMs: number };
type WakeCase = {
  fn: 'wake';
  acquireAt: number;
  nowMs: number;
  periodMs: number;
  lateWakes: number;
  expiresAt: number;
};
type IsoCase = { fn: 'iso'; ms: number };
type Case = LimitCase | GraceCase | AdmitCase | WakeCase | IsoCase;

// Each case's result as tokens: a status or string, then numbers as '%.17g'
// (exact for any double).
const PARITY_BODY = `
local input = cjson.decode(ARGV[1])
local c = input.c
local function opt(v) if v == cjson.null then return nil end return v end
local function f(n) return string.format('%.17g', n) end
local out = {}
for i, k in ipairs(input.cases) do
  local r
  if k.fn == 'limit' then
    local d = R.decide_rate_limit(opt(k.tatUs), k.intervalUs, opt(k.toleranceUs), k.nowUs,
      k.deadlineUs, c.maxSafeInteger)
    if d.status == 'reserved' then
      r = 'reserved ' .. f(d.acquireAtUs) .. ' ' .. f(d.tatUs)
    else
      r = 'deadline_exceeded ' .. f(d.wouldAcquireAtUs)
    end
  elseif k.fn == 'grace' then
    r = f(R.rate_grace_ms(k.periodMs, opt(k.lateWakes), c))
  elseif k.fn == 'admit' then
    r = f(R.rate_late_admit_max_ms(k.periodMs, c))
  elseif k.fn == 'wake' then
    r = R.decide_rate_wake(k.acquireAt, k.nowMs, k.periodMs, k.lateWakes, k.expiresAt, c)
  else
    r = R.iso(k.ms)
  end
  out[i] = r
end
return out
`;

function jsResult(k: Case): string {
  switch (k.fn) {
    case 'limit': {
      const d = decideRateLimit({
        tatUs: k.tatUs ?? undefined,
        intervalUs: k.intervalUs,
        ...(k.toleranceUs !== null && { toleranceUs: k.toleranceUs }),
        nowUs: k.nowUs,
        deadlineUs: k.deadlineUs,
      });
      return d.status === 'reserved'
        ? `reserved ${d.acquireAtUs} ${d.tatUs}`
        : `deadline_exceeded ${d.wouldAcquireAtUs}`;
    }
    case 'grace':
      return String(
        k.lateWakes === null
          ? rateGraceMs(k.periodMs)
          : rateGraceMs(k.periodMs, k.lateWakes)
      );
    case 'admit':
      return String(rateLateAdmitMaxMs(k.periodMs));
    case 'wake':
      return decideRateWake({
        acquireAt: new Date(k.acquireAt),
        nowMs: k.nowMs,
        periodMs: k.periodMs,
        lateWakes: k.lateWakes,
        expiresAt: new Date(k.expiresAt),
      });
    case 'iso':
      return new Date(k.ms).toISOString();
  }
}

/** Tokens compared as numbers where they are numbers, exactly otherwise. */
function normalize(result: string): (string | number)[] {
  return result
    .split(' ')
    .map((token) =>
      /^-?[\d.]+(e[+-]?\d+)?$/.test(token) ? Number(token) : token
    );
}

function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

const NOW_MS = 1_765_000_000_123;
const NOW_US = NOW_MS * 1000;
const DAY_MS = 86_400_000;

function boundaryCases(): Case[] {
  const cases: Case[] = [];
  const limit = (
    tatUs: number | null,
    intervalUs: number,
    toleranceUs: number | null,
    deadlineUs: number,
    nowUs = NOW_US
  ) =>
    cases.push({
      fn: 'limit',
      tatUs,
      intervalUs,
      toleranceUs,
      nowUs,
      deadlineUs,
    });
  const T = 60_000_000;
  const tau = 2 * T;
  // Idle key, with and without a tolerance (absent and 0).
  limit(null, T, null, NOW_US + T);
  limit(null, T, 0, NOW_US + T);
  limit(null, T, tau, NOW_US);
  // An elapsed tat decides as an absent one.
  limit(NOW_US - 1, T, tau, NOW_US + T);
  // tat exactly τ ahead of now, one µs either side.
  limit(NOW_US + tau, T, tau, NOW_US + 10 * T);
  limit(NOW_US + tau + 1, T, tau, NOW_US + 10 * T);
  limit(NOW_US + tau - 1, T, tau, NOW_US + 10 * T);
  // Deadline equal to the slot, one µs before it.
  limit(NOW_US + T, T, 0, NOW_US + T);
  limit(NOW_US + T, T, 0, NOW_US + T - 1);
  limit(NOW_US, T, 0, NOW_US);
  limit(NOW_US, T, 0, NOW_US - 1);
  // Far deadlines, narrowed below MAX_SAFE_INTEGER.
  limit(NOW_US, T, tau, 8.64e18);
  limit(Number.MAX_SAFE_INTEGER - T - tau, T, tau, 8.64e18);
  limit(Number.MAX_SAFE_INTEGER - T - tau + 1, T, tau, 8.64e18);
  limit(Number.MAX_SAFE_INTEGER - 5, 1, 0, Number.MAX_SAFE_INTEGER);
  // Interval of 1 µs and of a whole day; a fractional-ms interval.
  limit(NOW_US + 3, 1, 0, NOW_US + 10);
  limit(NOW_US, DAY_MS * 1000, DAY_MS * 1000, NOW_US + MAX_RATE_WAIT_MS * 1000);
  limit(NOW_US + 2_500, 2_500, 0, NOW_US + 1_000_000);
  // The 30-day cap as the deadline.
  limit(
    NOW_US + MAX_RATE_WAIT_MS * 1000,
    T,
    0,
    (NOW_MS + MAX_RATE_WAIT_MS) * 1000
  );

  const periods = [
    1,
    999,
    1_000,
    49_999,
    50_000,
    50_001,
    60_000,
    123_457,
    600_000,
    600_001,
    MAX_RATE_PERIOD_MS,
  ];
  for (const periodMs of periods) {
    cases.push({ fn: 'admit', periodMs });
    cases.push({ fn: 'grace', periodMs, lateWakes: null });
    for (let lateWakes = 0; lateWakes <= RATE_MAX_LATE_WAKES + 2; lateWakes++) {
      cases.push({ fn: 'grace', periodMs, lateWakes });
    }
    // A wake at and 1 ms past each grace edge and the late-admit ceiling,
    // for each lateWakes, with the deadline before, at and after the wake.
    for (let lateWakes = 0; lateWakes <= RATE_MAX_LATE_WAKES; lateWakes++) {
      const acquireAt = NOW_MS;
      const edges = [
        0,
        rateGraceMs(periodMs, lateWakes),
        rateLateAdmitMaxMs(periodMs),
      ];
      for (const edge of edges) {
        for (const offset of [-1, 0, 1]) {
          const nowMs = acquireAt + Math.ceil(edge) + offset;
          for (const expiresAt of [nowMs - 1, nowMs, nowMs + 1]) {
            cases.push({
              fn: 'wake',
              acquireAt,
              nowMs,
              periodMs,
              lateWakes,
              expiresAt,
            });
          }
        }
        // The edge itself, unrounded (a fractional grace).
        cases.push({
          fn: 'wake',
          acquireAt,
          nowMs: acquireAt + edge,
          periodMs,
          lateWakes,
          expiresAt: acquireAt,
        });
      }
    }
  }
  for (const ms of [
    0,
    1,
    999,
    1_000,
    951_782_400_000,
    951_868_799_999,
    4_107_542_399_999,
    253_402_300_799_999,
    NOW_MS,
  ]) {
    cases.push({ fn: 'iso', ms });
  }
  return cases;
}

function randomCases(seed: number, count: number): Case[] {
  const random = mulberry32(seed);
  const int = (lo: number, hi: number) =>
    lo + Math.floor(random() * (hi - lo + 1));
  const pick = <T>(values: T[]) => values[int(0, values.length - 1)] as T;
  const cases: Case[] = [];
  for (let i = 0; i < count; i++) {
    const nowMs = int(1_600_000_000_000, 2_000_000_000_000);
    const nowUs = nowMs * 1000;
    const periodMs = pick([
      int(1, 1_000),
      int(1, 120_000),
      int(1, MAX_RATE_PERIOD_MS),
    ]);
    const intervalUs = Math.max(
      1,
      Math.ceil((periodMs * 1000) / int(1, 1_000_000))
    );
    const toleranceUs = pick([
      null,
      0,
      int(0, 10) * intervalUs,
      int(0, DAY_MS * 1000),
    ]);
    const tatUs = pick([
      null,
      nowUs + int(-DAY_MS * 1000, DAY_MS * 1000),
      nowUs + int(0, 40 * DAY_MS) * 1000 + int(0, 999),
    ]);
    const deadlineUs = pick([
      nowUs + int(-60_000_000, MAX_RATE_WAIT_MS * 1000),
      (tatUs ?? nowUs) - (toleranceUs ?? 0) + int(-2, 2),
      8.64e18,
    ]);
    cases.push({
      fn: 'limit',
      tatUs,
      intervalUs,
      toleranceUs,
      nowUs,
      deadlineUs,
    });

    const lateWakes = int(0, RATE_MAX_LATE_WAKES);
    cases.push({
      fn: 'grace',
      periodMs,
      lateWakes: pick([null, lateWakes, int(0, 6)]),
    });
    cases.push({ fn: 'admit', periodMs });
    const acquireAt = nowMs + int(-DAY_MS, DAY_MS);
    cases.push({
      fn: 'wake',
      acquireAt,
      nowMs:
        acquireAt +
        int(-1_000, Math.ceil(rateLateAdmitMaxMs(periodMs)) + 1_000),
      periodMs,
      lateWakes,
      expiresAt: acquireAt + int(-DAY_MS, MAX_RATE_WAIT_MS),
    });
    cases.push({ fn: 'iso', ms: int(0, 253_402_300_799_999) });
  }
  return cases;
}

describe('rate limit Lua ports', () => {
  const redis = createTestRedis();
  let sha: string;

  beforeAll(async () => {
    await redis.connect();
    sha = (await redis.script('LOAD', LUA_RATE + PARITY_BODY)) as string;
  });

  afterAll(async () => {
    await redis.quit();
  });

  async function inLua(cases: Case[]): Promise<string[]> {
    const results: string[] = [];
    // Batches keep each script call short.
    for (let i = 0; i < cases.length; i += 500) {
      const batch = cases.slice(i, i + 500);
      results.push(
        ...((await redis.evalsha(
          sha,
          0,
          JSON.stringify({ c: RATE_SCRIPT_CONSTANTS, cases: batch })
        )) as string[])
      );
    }
    return results;
  }

  async function expectParity(cases: Case[]): Promise<void> {
    const lua = await inLua(cases);
    expect(lua).toHaveLength(cases.length);
    cases.forEach((k, i) => {
      expect(normalize(lua[i] as string), JSON.stringify(k)).toEqual(
        normalize(jsResult(k))
      );
    });
  }

  it('match their originals on the boundary table', async () => {
    const cases = boundaryCases();
    expect(cases.length).toBeGreaterThan(400);
    // Every outcome of each function shows up in the table.
    const outcomes = new Set(cases.map((k) => jsResult(k).split(' ')[0]));
    for (const outcome of [
      'reserved',
      'deadline_exceeded',
      'acquire',
      'acquire_late',
      'reserve_again',
      'fail',
    ]) {
      expect(outcomes).toContain(outcome);
    }
    await expectParity(cases);
  });

  it('match their originals on seeded random inputs', async () => {
    // 5 functions x 1000 draws per seed.
    for (const seed of [1, 42, 20261206]) {
      await expectParity(randomCases(seed, 1000));
    }
  });

  it('take every constant from @workflow/world', () => {
    expect(RATE_SCRIPT_CONSTANTS).toMatchObject({
      maxWaitMs: MAX_RATE_WAIT_MS,
      maxLateWakes: RATE_MAX_LATE_WAKES,
    });
    // No number the algorithm uses is written in the Lua source.
    expect(LUA_RATE).not.toMatch(/5000|60000|0\.1\b|2592000000/);
  });
});
