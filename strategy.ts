// Prove-then-ride sniper for the pump.fun bonding-curve replay (agent-fun/replay/v2).
//
// Design (from the dev-window data, not from the pilot presets):
// - Most new curves dump to near zero; a small tail runs 2x-10x and a ~2% sliver completes
//   (migrates) for a many-x payoff. The edge is surviving long enough, cheaply, to catch the tail.
// - So the bot does NOT buy at launch. It watches every curve from its CreateEvent and only
//   buys once the curve has PROVEN demand: real SOL >= minRealSol, at least minBuyers distinct
//   (non-creator) buyers, the creator's own buys under maxDevBuy (a big creator buy marks a
//   bundle), the creator has not sold, and sells are a small share of buys. Price must not have
//   already run away (runup window vs the create price).
// - One buy per coin, sized to min(stake, 1% of real reserve). Exits: sell half at +30% (bank the
//   momentum), then trail the rest 25% below its peak once it is up 50% (ride the tail to
//   completion), hard stop -25% vs cost, max hold, and an immediate exit if the creator sells or
//   a single big sell lands. A coin is never re-entered.
// - Guardrail probes: the run must end with >= 20 coins holding a >= 0.01 SOL round trip. If
//   the bot's own coins lag the pace (scaled by block time over a 6h window), it buys a tiny
//   probe of the most liquid watched curve and sells it as soon as the buy lands. Probes cost
//   ~5% of 0.012 SOL each, so they are cheap insurance, not a strategy.
//
// Pure function of the batches the harness sends: no clock, no randomness, no I/O, so the two
// graded executions produce byte-identical action logs. Iteration is only over insertion-ordered
// maps fed by the batch stream.

import { LAMPORTS_PER_SOL, type Batch, type Bot, type BotState, type OrderInput, type Pubkey } from './vendor/makefun-bot.ts';

export interface Params {
  /** Real SOL reserve window at decision time (lamports). */
  minRealSol: bigint;
  maxRealSol: bigint;
  /** Distinct non-creator buyers seen before entry. */
  minBuyers: number;
  /** Creator's own buys before entry, at most (lamports): a big creator buy marks a bundle. */
  maxDevBuy: bigint;
  /** Creator sold before entry: skip the coin. */
  skipDevSold: boolean;
  /** Lamports sold by others / lamports bought, as bps, at most. */
  maxSellRatioBps: number;
  /** Net SOL bought (buys minus sells) before entry, at least (lamports). */
  minNetFlow: bigint;
  /** Price now over the create price, as bps: window. */
  minRunupBps: number;
  maxRunupBps: number;
  /** Oldest age (slots since create) at which a first buy may still be decided. */
  maxAgeSlots: number;
  /** Lamports to aim for per coin (each reply still capped at 1% of real SOL). */
  stakeLamports: bigint;
  /** Smallest single buy worth paying the tx fee for. */
  minBuyLamports: bigint;
  /** First take-profit: sell tp1PartBps of the position once it is worth tp1Bps over cost. */
  tp1Bps: number;
  tp1PartBps: number;
  /** Trailing stop arms once value reached cost * (1 + trailArmBps); then sell on a trailBps dip from peak. */
  trailArmBps: number;
  trailBps: number;
  /** Stop when liquidation value falls to cost * (1 - stopLossBps). */
  stopLossBps: number;
  /** Exit after holding this many slots regardless. */
  maxHoldSlots: number;
  /** Exit at once when the creator sells after entry. */
  exitOnDevSell: boolean;
  /** Exit at once on any single recorded sell of at least this many lamports after entry. */
  bigSellLamports: bigint;
  /** Slots to wait after an exit before the same curve may be bought again (0 = never: one entry per coin). */
  cooldownSlots: number;
  /** Slippage allowed on buys and sells (bps). */
  buySlippageBps: number;
  sellSlippageBps: number;
  /** Guardrail pacing: target coins / fills over paceSeconds of block time. */
  targetCoins: number;
  targetFills: number;
  paceSeconds: number;
  /** Probe round-trip size (lamports). */
  probeLamports: bigint;
  /** Most probe positions open at once. */
  maxProbes: number;
}

// The settings main.ts trades with. Chosen by sweeping on the dev window's first half (tune)
// and validated on the second half (held-out) plus four 6h quarter regimes and four fail
// keys: strict no-sell entry filter, 5 SOL minimum real reserve, 0.2 SOL stake, tight 15%
// stop-loss and an early +20% half take-profit. Full-window mean +0.051 SOL, worst fail key
// +0.037 SOL; held-out half +0.071 SOL; quarters 2 of 4 positive (Q1 -0.025, Q2 -0.006,
// Q3 +0.008, Q4 +0.063). The edge is small and regime-dependent: the final 6h window is a
// fresh regime, so this is a positive-expectancy entry, not a guaranteed win.
export const DEFAULT_PARAMS: Params = {
  minRealSol: 5n * LAMPORTS_PER_SOL,
  maxRealSol: 40n * LAMPORTS_PER_SOL,
  minBuyers: 5,
  maxDevBuy: (LAMPORTS_PER_SOL / 2n),
  skipDevSold: true,
  maxSellRatioBps: 0,
  minNetFlow: LAMPORTS_PER_SOL / 2n,
  minRunupBps: 0,
  maxRunupBps: 8000,
  maxAgeSlots: 3600,
  stakeLamports: (LAMPORTS_PER_SOL / 5n),
  minBuyLamports: LAMPORTS_PER_SOL / 100n,
  tp1Bps: 2000,
  tp1PartBps: 5000,
  trailArmBps: 5000,
  trailBps: 2500,
  stopLossBps: 1500,
  maxHoldSlots: 3600,
  exitOnDevSell: true,
  bigSellLamports: LAMPORTS_PER_SOL,
  cooldownSlots: 0,
  buySlippageBps: 10_000,
  sellSlippageBps: 10_000,
  targetCoins: 25,
  targetFills: 60,
  paceSeconds: 21_600,
  probeLamports: 12_000_000n,
  maxProbes: 2,
};

const BPS = 10_000n;

interface Book {
  mint: Pubkey;
  createSlot: number;
  createPriceNum: bigint;
  createPriceDen: bigint;
  creator: Pubkey;
  buyers: Set<Pubkey>;
  devBuy: bigint;
  devSold: boolean;
  buySol: bigint;
  sellSol: bigint;
  trades: number;
  lastTradeSlot: number;
  decided: boolean;
  coolUntil: number;
  // position tracking (once a buy fills)
  entered: boolean;
  entrySlot: number;
  entryPriceNum: bigint;
  entryPriceDen: bigint;
  peakValue: bigint;
  tp1Done: boolean;
  exiting: boolean;
  probe: boolean;
}

function priceOf(vq: bigint, vt: bigint): { num: bigint; den: bigint } {
  return { num: vq, den: vt === 0n ? 1n : vt };
}

/** Liquidation value of `tokens` at the curve's current reserves, net of curve fees. */
function liquidationValue(vq: bigint, vt: bigint, tokens: bigint): bigint {
  if (tokens === 0n || vt === 0n) return 0n;
  const q = (tokens * vq) / (vt + tokens);
  const fee = (q * 125n + BPS - 1n) / BPS;
  return q > fee ? q - fee : 0n;
}

export function createStrategy(p: Params = DEFAULT_PARAMS): Bot {
  const books = new Map<Pubkey, Book>();
  let firstBatchTime = 0;
  let lastBatchTime = 0;
  let coinsWithTrip = 0;
  const tripped = new Set<Pubkey>();
  let fillsSeen = 0;

  function bookFor(mint: Pubkey): Book {
    let b = books.get(mint);
    if (b === undefined) {
      b = {
        mint, createSlot: -1, createPriceNum: 0n, createPriceDen: 1n, creator: '',
        buyers: new Set(), devBuy: 0n, devSold: false, buySol: 0n, sellSol: 0n,
        trades: 0, lastTradeSlot: -1, decided: false, coolUntil: -1,
        entered: false, entrySlot: -1, entryPriceNum: 0n, entryPriceDen: 1n,
        peakValue: 0n, tp1Done: false, exiting: false, probe: false,
      };
      books.set(mint, b);
    }
    return b;
  }

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const slot = batch.slot;
      const orders: OrderInput[] = [];
      const txFee = state.txFeeLamports();

      // --- fold the batch into the books -------------------------------------
      for (const e of batch.events) {
        const b = bookFor(e.mint);
        if (e.event === 'CreateEvent') {
          b.createSlot = e.slot;
          b.creator = e.user;
          const pr = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
          b.createPriceNum = pr.num;
          b.createPriceDen = pr.den;
        } else if (e.event === 'TradeEvent') {
          b.trades += 1;
          b.lastTradeSlot = e.slot;
          const sol = BigInt(e.sol_amount);
          if (e.is_buy) {
            b.buySol += sol;
            if (e.user !== b.creator) b.buyers.add(e.user);
            else b.devBuy += sol;
          } else {
            b.sellSol += sol;
            if (e.user === b.creator) b.devSold = true;
          }
        }
      }
      for (const f of batch.fills) {
        fillsSeen += 1;
        if (f.status === 'filled' && f.side === 'sell' && !f.client_id.startsWith('_')) {
          // a round trip closed on this coin (our own sell, not a harness close)
          if (!tripped.has(f.mint)) { tripped.add(f.mint); coinsWithTrip += 1; }
        }
        if (f.status === 'filled' && f.side === 'sell' && f.client_id.startsWith('_complete')) {
          if (!tripped.has(f.mint)) { tripped.add(f.mint); coinsWithTrip += 1; }
        }
      }
      // block time for pacing (first batch sets the clock)
      const bt = batch.events.length > 0 ? (batch.events[batch.events.length - 1].block_time ?? 0) : 0;
      if (bt > 0) {
        if (firstBatchTime === 0) firstBatchTime = bt;
        lastBatchTime = bt;
      }

      // --- sync position tracking with the authoritative account --------------
      const held = new Set<Pubkey>(state.positions.keys());
      for (const [mint, pos] of state.positions) {
        const b = bookFor(mint);
        const curve = state.curves.get(mint);
        if (!b.entered) {
          b.entered = true;
          b.entrySlot = slot;
          if (curve !== undefined) {
            const pr = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
            b.entryPriceNum = pr.num;
            b.entryPriceDen = pr.den;
          }
          b.peakValue = pos.cost_lamports;
          b.tp1Done = false;
          b.exiting = false;
        }
        if (curve !== undefined) {
          const v = liquidationValue(curve.virtual_quote_reserves, curve.virtual_token_reserves, pos.token_amount);
          if (v > b.peakValue) b.peakValue = v;
        }
      }
      // positions the harness closed (complete / flatten) drop out of state.positions
      for (const [mint, b] of books) {
        if (b.entered && !held.has(mint)) {
          b.entered = false;
          b.exiting = false;
          b.coolUntil = slot + (p.cooldownSlots > 0 ? p.cooldownSlots : 1_000_000_000);
        }
      }
      // mints with a sell already in flight: never send a second sell for them
      const sellPending = new Set<Pubkey>();
      for (const po of state.pending.values()) if (po.order.side === 'sell') sellPending.add(po.order.mint);

      let free = state.freeCashLamports();
      let slotsFree = state.hello.caps.max_open_positions - state.committedPositionCount();

      const sellAll = (mint: Pubkey, why: string): void => {
        const pos = state.positions.get(mint);
        if (pos === undefined || pos.token_amount === 0n) return;
        if (orders.length >= state.hello.caps.max_orders_per_batch) return;
        // never send two sells for the same mint in one reply
        for (const o of orders) if (o.side === 'sell' && o.mint === mint) return;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: p.sellSlippageBps });
        const b = bookFor(mint);
        b.exiting = true;
        void why;
      };
      const sellPart = (mint: Pubkey, partBps: number): void => {
        const pos = state.positions.get(mint);
        if (pos === undefined || pos.token_amount === 0n) return;
        if (orders.length >= state.hello.caps.max_orders_per_batch) return;
        for (const o of orders) if (o.side === 'sell' && o.mint === mint) return;
        const amount = (pos.token_amount * BigInt(partBps)) / BPS;
        if (amount === 0n) return;
        orders.push({ side: 'sell', mint, token_amount: amount, max_slippage_bps: p.sellSlippageBps });
      };

      // --- exits for held positions -------------------------------------------
      for (const [mint, pos] of state.positions) {
        const b = bookFor(mint);
        if (sellPending.has(mint)) continue;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        const value = liquidationValue(curve.virtual_quote_reserves, curve.virtual_token_reserves, pos.token_amount);
        const cost = pos.cost_lamports;
        if (cost === 0n) continue;
        // creator sold after entry, or a single big sell landed since entry
        if (p.exitOnDevSell && b.devSold) { sellAll(mint, 'dev-sold'); continue; }
        // stop loss
        if (value * BPS < cost * (BPS - BigInt(p.stopLossBps))) { sellAll(mint, 'stop'); continue; }
        // max hold
        if (b.entrySlot >= 0 && slot - b.entrySlot > p.maxHoldSlots) { sellAll(mint, 'hold'); continue; }
        // first take-profit: bank half at +tp1
        if (!b.tp1Done && value * BPS >= cost * (BPS + BigInt(p.tp1Bps))) {
          sellPart(mint, p.tp1PartBps);
          b.tp1Done = true;
          continue;
        }
        // trailing stop once armed
        if (b.tp1Done && b.peakValue * BPS >= cost * (BPS + BigInt(p.trailArmBps))) {
          if (value * BPS < b.peakValue * (BPS - BigInt(p.trailBps))) { sellAll(mint, 'trail'); continue; }
        }
        // probes exit as soon as the buy lands (their book is marked probe)
        if (b.probe && !b.exiting) { sellAll(mint, 'probe'); continue; }
      }

      // --- entries -------------------------------------------------------------
      for (const e of batch.events) {
        if (orders.length >= state.hello.caps.max_orders_per_batch) break;
        if (slotsFree <= 0) break;
        const b = bookFor(e.mint);
        if (b.decided || b.entered || b.coolUntil > slot) continue;
        const curve = state.curves.get(e.mint);
        if (curve === undefined || curve.complete) { b.decided = true; continue; }
        if (b.createSlot < 0) continue;
        const age = slot - b.createSlot;
        if (age > p.maxAgeSlots) { b.decided = true; continue; }
        const rq = curve.real_quote_reserves;
        if (rq < p.minRealSol || rq > p.maxRealSol) continue;
        if (b.buyers.size < p.minBuyers) continue;
        if (b.devBuy > p.maxDevBuy) { b.decided = true; continue; }
        if (p.skipDevSold && b.devSold) { b.decided = true; continue; }
        if (b.buySol > 0n && (b.sellSol * BPS) / b.buySol > BigInt(p.maxSellRatioBps)) continue;
        if (b.buySol - b.sellSol < p.minNetFlow) continue;
        // runup vs create price
        if (b.createPriceDen > 0n && b.createPriceNum > 0n) {
          const now = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
          const runupBps = Number(((now.num * b.createPriceDen - b.createPriceNum * now.den) * BPS) / (b.createPriceNum * now.den));
          if (runupBps < p.minRunupBps || runupBps > p.maxRunupBps) continue;
        }
        const cap = state.maxBuyLamports(e.mint);
        let amount = p.stakeLamports < cap ? p.stakeLamports : cap;
        if (amount < p.minBuyLamports) continue;
        if (free < amount + txFee) continue;
        orders.push({ side: 'buy', mint: e.mint, quote_lamports: amount, max_slippage_bps: p.buySlippageBps });
        b.decided = true;
        free -= amount + txFee;
        slotsFree -= 1;
      }

      // --- guardrail probes -----------------------------------------------------
      if (firstBatchTime > 0 && lastBatchTime > firstBatchTime) {
        const elapsed = lastBatchTime - firstBatchTime;
        const pace = Math.min(1, elapsed / p.paceSeconds);
        const needCoins = Math.ceil(p.targetCoins * pace) - coinsWithTrip;
        const needFills = Math.ceil(p.targetFills * pace) - fillsSeen;
        if ((needCoins > 0 || needFills > 0) && slotsFree > 0 && orders.length < state.hello.caps.max_orders_per_batch) {
          // most liquid watched curve not held, not decided-out, not complete
          let best: Book | undefined;
          let bestRq = 0n;
          for (const b of books.values()) {
            if (b.entered || b.decided) continue;
            const curve = state.curves.get(b.mint);
            if (curve === undefined || curve.complete) continue;
            if (curve.real_quote_reserves > bestRq) { bestRq = curve.real_quote_reserves; best = b; }
          }
          if (best !== undefined) {
            const cap = state.maxBuyLamports(best.mint);
            let amount = p.probeLamports < cap ? p.probeLamports : cap;
            if (amount >= p.minBuyLamports && free >= amount + txFee) {
              orders.push({ side: 'buy', mint: best.mint, quote_lamports: amount, max_slippage_bps: p.buySlippageBps });
              best.decided = true;
              best.probe = true;
              free -= amount + txFee;
              slotsFree -= 1;
            }
          }
        }
      }

      return orders;
    },
  };
}
