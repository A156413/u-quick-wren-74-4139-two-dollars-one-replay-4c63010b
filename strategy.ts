// Two-leg bot for agent-fun/replay/v2 (pump.fun bonding curves).
//
// What the dev window shows:
//  - A fresh curve spikes in its first 1-2 slots (median fill lands ~1.14x its create
//    price) and then decays back toward its create price; it essentially never trades
//    below it. The spike is one or two slots wide, and fills land 2 slots after the
//    decision, so a fast scalp can only catch the spike's tail: its edge is ~zero
//    after the ~3% round-trip fees. The scalp leg below therefore runs small, only
//    to keep the run's coin count up, with a tight stop and a short hold.
//  - The real money is the slow grind: ~3% of curves complete, paying ~14.7x their
//    create price, and the ones that take >200 slots to complete grind up on a
//    fixed ladder (real SOL 20 -> ~3x, 40 -> ~5.5x, 60 -> ~9x, 85 -> 14.7x).
//    A coin whose real SOL has crossed 15-20 while still young is a candidate
//    rider: buy it, let it run with a wide trailing stop, and either it completes
//    or the trail takes you out on the way down. Only ~100 such coins appear per
//    day on the dev window, so the ride leg is the profit engine and the scalp leg
//    is the filler.
//  - Decayed coins almost never pump a second time (33 of 290 reach 1.1x again),
//    so there is no dip-buying leg.
//
// Deterministic by construction: no clock, no randomness, no I/O; iteration only over
// insertion-ordered maps fed by the batch stream.

import type { Batch, Bot, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

export interface Params {
  // --- scalp leg: first slots, small stake, quick exit ---
  /** Oldest age (slots since CreateEvent) at which a scalp buy may still be decided. */
  scalpAgeMax: number;
  /** Smallest real-SOL reserve (lamports) at decision time for a scalp buy. */
  scalpMinRealLamports: number;
  /** Lamports to put into one scalp coin. */
  scalpStakeLamports: number;
  /** Smallest single buy worth paying the tx fee for. */
  minBuyLamports: number;
  /** Price now over create price, at most, at scalp entry (skip spent pumps). */
  scalpMaxRunupBps: number;
  /** Scalp stop loss (bps under basis) and time limit (slots). */
  scalpSlBps: number;
  scalpMaxHold: number;
  // --- ride leg: strong coins grinding toward completion ---
  /** Youngest age (slots) at which a ride buy may be decided. */
  rideMinAge: number;
  /** Real-SOL reserve (lamports) a coin must have reached for a ride buy. */
  rideEntryRealLamports: number;
  /** Price now over create price, at least, at ride entry (confirming strength). */
  rideMinRunupBps: number;
  /** Price now over create price, at most, at ride entry. */
  rideMaxRunupBps: number;
  /** Lamports to put into one ride coin. */
  rideStakeLamports: number;
  /** Ride first take-profit: sell rideTp1PartBps once up rideTp1Bps over basis. */
  rideTp1Bps: number;
  rideTp1PartBps: number;
  /** Ride stop loss (bps under basis) and trailing stop (bps under best, armed at +10%). */
  rideSlBps: number;
  rideTrailArmBps: number;
  rideTrailBps: number;
  /** Ride time limit (slots); waived while real SOL is at least rideRealLamports. */
  rideMaxHold: number;
  rideRealLamports: number;
  // --- shared ---
  /** Skip a coin whose creator has sold before entry. */
  skipDevSold: boolean;
  /** Exit when the creator sells while held. */
  exitOnDevSell: boolean;
  /** Slippage allowed on buys (bps). */
  buySlipBps: number;
}

export const DEFAULT_PARAMS: Params = {
  scalpAgeMax: 6,
  scalpMinRealLamports: 50_000_000,
  scalpStakeLamports: 20_000_000,
  minBuyLamports: 10_000_000,
  scalpMaxRunupBps: 12_000,
  scalpSlBps: 1_000,
  scalpMaxHold: 20,
  rideMinAge: 3,
  rideEntryRealLamports: 40_000_000_000,
  rideMinRunupBps: 40_000,
  rideMaxRunupBps: 75_000,
  rideStakeLamports: 50_000_000,
  rideTp1Bps: 1_000_000,
  rideTp1PartBps: 5_000,
  rideSlBps: 4_000,
  rideTrailArmBps: 2_000,
  rideTrailBps: 4_000,
  rideMaxHold: 2_000,
  rideRealLamports: 60_000_000_000,
  skipDevSold: true,
  exitOnDevSell: true,
  buySlipBps: 10_000,
};

const BPS = 10_000n;
const FEE_BPS = 125n; // protocol 95 + creator 30 bps on curve trades.

/** What selling `tokens` against (vq, vt) pays after curve fees. */
function sellValue(tokens: bigint, vq: bigint, vt: bigint): bigint {
  if (tokens <= 0n || vt <= 0n) return 0n;
  const q = (tokens * vq) / (vt + tokens);
  return q - (q * FEE_BPS + BPS - 1n) / BPS;
}

interface Coin {
  mint: Pubkey;
  createSlot: number;
  creator: Pubkey;
  vq0: bigint;
  vt0: bigint;
  /** Creator sold at least once. */
  devSold: boolean;
  /** Already entered, exited, or ruled out for good (scalp). */
  scalpDone: boolean;
  /** Already entered or ruled out for good (ride). */
  rideDone: boolean;
  complete: boolean;
}

type Leg = 'scalp' | 'ride';

interface Held {
  leg: Leg;
  openedSlot: number;
  /** Tx fees paid on this position's orders so far. */
  txPaid: bigint;
  /** Best close value seen (lamports, fees deducted). */
  best: bigint;
  /** First take-profit already taken. */
  tookTp1: boolean;
  /** Creator had already sold when the position opened. */
  devSoldAtOpen: boolean;
}

export function createStrategy(p: Params = DEFAULT_PARAMS): Bot {
  const coins = new Map<Pubkey, Coin>();
  const held = new Map<Pubkey, Held>();
  /** Mints with a sell in flight. */
  const selling = new Set<Pubkey>();
  /** Which leg a sent buy belongs to, until its fill lands. */
  const pendingLeg = new Map<Pubkey, Leg>();

  const readEvents = (batch: Batch): void => {
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        coins.set(e.mint, {
          mint: e.mint,
          createSlot: e.slot,
          creator: e.creator,
          vq0: BigInt(e.virtual_quote_reserves),
          vt0: BigInt(e.virtual_token_reserves),
          devSold: false,
          scalpDone: false,
          rideDone: false,
          complete: false,
        });
      } else if (e.event === 'TradeEvent') {
        const c = coins.get(e.mint);
        if (c === undefined) continue;
        if (!e.is_buy && e.user === c.creator) c.devSold = true;
      } else {
        const c = coins.get(e.mint);
        if (c !== undefined) {
          c.complete = true;
          c.scalpDone = true;
          c.rideDone = true;
        }
      }
    }
  };

  const hasPending = (state: BotState, mint: Pubkey, side: 'buy' | 'sell'): boolean => {
    for (const po of state.pending.values()) {
      if (po.order.mint === mint && po.order.side === side) return true;
    }
    return false;
  };

  const onBatch = (state: BotState, batch: Batch): OrderInput[] => {
    readEvents(batch);
    const orders: OrderInput[] = [];
    const cap = state.hello.caps.max_orders_per_batch;
    const tx = state.txFeeLamports();
    const marks = new Map<Pubkey, { vq: bigint; vt: bigint; rq: bigint }>();
    for (const m of batch.marks) {
      marks.set(m.mint, {
        vq: BigInt(m.virtual_quote_reserves),
        vt: BigInt(m.virtual_token_reserves),
        rq: BigInt(m.real_quote_reserves),
      });
    }
    const reservesOf = (mint: Pubkey): { vq: bigint; vt: bigint; rq: bigint } | undefined => {
      const mk = marks.get(mint);
      if (mk !== undefined) return mk;
      const cv = state.curves.get(mint);
      if (cv === undefined) return undefined;
      return { vq: cv.virtual_quote_reserves, vt: cv.virtual_token_reserves, rq: cv.real_quote_reserves };
    };

    // Fold this batch's fills into the held book.
    for (const f of batch.fills) {
      if (f.client_id.startsWith('_')) {
        held.delete(f.mint);
        selling.delete(f.mint);
        continue;
      }
      if (f.status === 'filled') {
        const h = held.get(f.mint);
        if (h !== undefined) h.txPaid += BigInt(f.tx_fee_lamports);
        if (f.side === 'buy' && h === undefined) {
          held.set(f.mint, {
            leg: pendingLeg.get(f.mint) ?? 'scalp',
            openedSlot: f.slot,
            txPaid: BigInt(f.tx_fee_lamports),
            best: 0n,
            tookTp1: false,
            devSoldAtOpen: coins.get(f.mint)?.devSold ?? false,
          });
          pendingLeg.delete(f.mint);
        }
      }
    }
    for (const mint of [...selling]) if (!hasPending(state, mint, 'sell')) selling.delete(mint);
    for (const mint of [...held.keys()]) {
      if (!state.positions.has(mint) && !selling.has(mint) && !hasPending(state, mint, 'buy')) held.delete(mint);
    }

    // Exits first, one rule set per leg.
    for (const [mint, pos] of state.positions) {
      if (orders.length >= cap) break;
      if (selling.has(mint)) continue;
      const c = coins.get(mint);
      let h = held.get(mint);
      if (h === undefined) {
        h = { leg: 'scalp', openedSlot: state.slot, txPaid: tx, best: 0n, tookTp1: false, devSoldAtOpen: c?.devSold ?? false };
        held.set(mint, h);
      }
      const res = reservesOf(mint);
      if (res === undefined) continue;
      const value = sellValue(pos.token_amount, res.vq, res.vt) - tx;
      const basis = BigInt(pos.cost_lamports) + h.txPaid;
      if (basis <= 0n) continue;
      if (value > h.best) h.best = value;
      let exit = false;
      if (h.leg === 'ride') {
        const riding = res.rq >= BigInt(p.rideRealLamports);
        if (!h.tookTp1 && value * BPS >= basis * (BPS + BigInt(p.rideTp1Bps))) {
          const part = (pos.token_amount * BigInt(p.rideTp1PartBps)) / BPS;
          if (part > 0n) {
            const sell = part < pos.token_amount ? part : pos.token_amount;
            orders.push({ side: 'sell', mint, token_amount: sell, max_slippage_bps: 10_000 });
            selling.add(mint);
            h.tookTp1 = true;
            h.best = 0n;
            continue;
          }
        }
        if (!riding && value * BPS <= basis * (BPS - BigInt(p.rideSlBps))) exit = true;
        if (h.best * BPS >= basis * (BPS + BigInt(p.rideTrailArmBps)) && value * BPS <= h.best * (BPS - BigInt(p.rideTrailBps))) exit = true;
        if (!riding && state.slot - h.openedSlot >= p.rideMaxHold) exit = true;
      } else {
        if (value * BPS <= basis * (BPS - BigInt(p.scalpSlBps))) exit = true;
        if (state.slot - h.openedSlot >= p.scalpMaxHold) exit = true;
      }
      if (c !== undefined && p.exitOnDevSell && c.devSold && !h.devSoldAtOpen) exit = true;
      if (!exit) continue;
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 10_000 });
      selling.add(mint);
      if (c !== undefined) {
        c.scalpDone = true;
        c.rideDone = true;
      }
    }

    // Entries: ride leg first (rare, valuable), then scalp leg (filler).
    let free = state.freeCashLamports() - tx * BigInt(orders.length);
    let open = state.committedPositionCount();
    const minBuy = BigInt(p.minBuyLamports);
    const buy = (mint: Pubkey, leg: Leg, amount: bigint): void => {
      orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: p.buySlipBps });
      pendingLeg.set(mint, leg);
      free -= amount + tx;
      open += 1;
    };
    for (const c of coins.values()) {
      if (orders.length >= cap) break;
      if (c.rideDone || c.complete) continue;
      const age = state.slot - c.createSlot;
      if (age < p.rideMinAge) continue;
      if (open >= state.hello.caps.max_open_positions) continue;
      if (hasPending(state, c.mint, 'buy') || selling.has(c.mint)) continue;
      if (p.skipDevSold && c.devSold) {
        c.rideDone = true;
        continue;
      }
      const curve = state.curves.get(c.mint);
      if (curve === undefined || curve.complete) continue;
      if (curve.real_quote_reserves < BigInt(p.rideEntryRealLamports)) continue;
      const runup = (curve.virtual_quote_reserves * c.vt0 * BPS) / (curve.virtual_token_reserves * c.vq0);
      if (runup < BigInt(p.rideMinRunupBps) || runup > BigInt(p.rideMaxRunupBps)) continue;
      const maxBuy = state.maxBuyLamports(c.mint);
      const amount = BigInt(p.rideStakeLamports) < maxBuy ? BigInt(p.rideStakeLamports) : maxBuy;
      if (amount < minBuy) continue;
      if (free < amount + tx) continue;
      buy(c.mint, 'ride', amount);
      c.rideDone = true;
    }
    const scalpStake = BigInt(p.scalpStakeLamports);
    for (const c of coins.values()) {
      if (orders.length >= cap) break;
      if (c.scalpDone || c.complete) continue;
      const age = state.slot - c.createSlot;
      if (age > p.scalpAgeMax) {
        c.scalpDone = true;
        continue;
      }
      if (open >= state.hello.caps.max_open_positions) continue;
      if (hasPending(state, c.mint, 'buy') || selling.has(c.mint)) continue;
      if (p.skipDevSold && c.devSold) {
        c.scalpDone = true;
        continue;
      }
      const curve = state.curves.get(c.mint);
      if (curve === undefined || curve.complete) continue;
      if (curve.real_quote_reserves < BigInt(p.scalpMinRealLamports)) continue;
      const runup = (curve.virtual_quote_reserves * c.vt0 * BPS) / (curve.virtual_token_reserves * c.vq0);
      if (runup > BigInt(p.scalpMaxRunupBps)) {
        c.scalpDone = true;
        continue;
      }
      const maxBuy = state.maxBuyLamports(c.mint);
      const amount = scalpStake < maxBuy ? scalpStake : maxBuy;
      if (amount < minBuy) continue;
      if (free < amount + tx) continue;
      buy(c.mint, 'scalp', amount);
      c.scalpDone = true;
    }
    return orders;
  };

  return { onBatch };
}
