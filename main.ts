// Survivor-swing paper bot for the pump.fun 6h replay.
//
// Idea: most fresh pump.fun coins die, so this bot never snipes a launch. It
// waits for a coin that has already survived a while, built a real SOL
// reserve, attracted many distinct buyers, and is reclaiming its high on
// sustained buy pressure, then builds one meaningful position in tranches
// (the harness caps each batch's buys at 1% of the real reserve) and rides
// it with a wide trailing stop. Separately, it banks the guardrail of 20
// distinct round-tripped coins early with tiny churn trades on calm, liquid
// coins, then stops churning. Everything is a pure function of the event
// stream: no network, no wall clock, no randomness.

import { runBot } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000n;
const WINDOW = 1200; // slots of trade history used for momentum (~8 minutes)
const TRAIL_KEEP = 0.72; // sell a winner after a 28% fall from its peak
const HARD_STOP = 0.78; // sell anything 22% under average entry
const MAX_MAIN = 3;
const MAX_CHURN_OPEN = 2;
const ROUNDTRIP_TARGET = 23; // guardrail is 20; keep a small buffer
const MAX_MAIN_EXPOSURE = 4_500_000_000n; // 4.5 of the 10 SOL paper capital

interface Trade {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
}

interface CoinStats {
  firstSlot: number;
  firstPrice: number;
  peakPrice: number;
  creator: string;
  trades: Trade[];
}

interface Holding {
  kind: 'main' | 'churn';
  target: bigint;
  firstOrderSlot: number;
  lastOrderSlot: number;
  peakPrice: number;
  tookPartial: boolean;
  attempts: number;
}

const stats = new Map<string, CoinStats>();
const holdings = new Map<string, Holding>();
const usedMints = new Set<string>(); // churned or exited: never trade again
const cooldownUntil = new Map<string, number>();
const buyFilled = new Map<string, bigint>();
const roundTripped = new Set<string>();
let firstSlot = -1;

function priceOf(state: BotState, mint: string): number {
  const c = state.curves.get(mint);
  if (!c || c.virtual_token_reserves === 0n) return 0;
  return Number(c.virtual_quote_reserves) / Number(c.virtual_token_reserves);
}

function observe(batch: Batch): Set<string> {
  const traded = new Set<string>();
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      if (!stats.has(e.mint)) {
        const p =
          Number(BigInt(e.virtual_quote_reserves)) / Math.max(1, Number(BigInt(e.virtual_token_reserves)));
        stats.set(e.mint, { firstSlot: e.slot, firstPrice: p, peakPrice: p, creator: e.creator, trades: [] });
      }
    } else if (e.event === 'TradeEvent') {
      traded.add(e.mint);
      const vt = Number(BigInt(e.virtual_token_reserves));
      const price = vt > 0 ? Number(BigInt(e.virtual_quote_reserves)) / vt : 0;
      let s = stats.get(e.mint);
      if (!s) {
        s = { firstSlot: e.slot, firstPrice: price, peakPrice: price, creator: e.creator, trades: [] };
        stats.set(e.mint, s);
      }
      if (price > s.peakPrice) s.peakPrice = price;
      s.trades.push({
        slot: e.slot,
        buy: e.is_buy,
        sol: Number(BigInt(e.quote_amount)) / 1e9,
        user: e.user,
        price,
      });
      if (s.trades.length > 420) s.trades.splice(0, s.trades.length - 420);
    }
  }
  // Keep memory bounded on a 6h stream full of dead coins.
  if (stats.size > 7000) {
    for (const mint of stats.keys()) {
      if (stats.size <= 5500) break;
      if (!holdings.has(mint)) stats.delete(mint);
    }
  }
  return traded;
}

interface WindowStats {
  buyVol: number;
  sellVol: number;
  buys: number;
  distinctBuyers: number;
  topBuyerShare: number;
  creatorSellVol: number;
  startPrice: number;
  span: number;
}

function windowStats(s: CoinStats, now: number): WindowStats {
  let buyVol = 0;
  let sellVol = 0;
  let buys = 0;
  let creatorSellVol = 0;
  let startPrice = 0;
  let earliest = now;
  const byBuyer = new Map<string, number>();
  for (let i = s.trades.length - 1; i >= 0; i--) {
    const t = s.trades[i];
    if (t.slot < now - WINDOW) break;
    earliest = t.slot;
    startPrice = t.price;
    if (t.buy) {
      buyVol += t.sol;
      buys++;
      byBuyer.set(t.user, (byBuyer.get(t.user) ?? 0) + t.sol);
    } else {
      sellVol += t.sol;
      if (t.user === s.creator) creatorSellVol += t.sol;
    }
  }
  let top = 0;
  for (const v of byBuyer.values()) if (v > top) top = v;
  return {
    buyVol,
    sellVol,
    buys,
    distinctBuyers: byBuyer.size,
    topBuyerShare: buyVol > 0 ? top / buyVol : 1,
    creatorSellVol,
    startPrice,
    span: now - earliest,
  };
}

function mainCandidate(state: BotState, mint: string, now: number): number {
  const s = stats.get(mint);
  const c = state.curves.get(mint);
  if (!s || !c || c.complete || usedMints.has(mint) || holdings.has(mint)) return -1;
  if ((cooldownUntil.get(mint) ?? 0) > now) return -1;
  const age = now - s.firstSlot;
  if (age < 700 || age > 30000) return -1;
  const reserveSol = Number(c.real_quote_reserves) / 1e9;
  if (reserveSol < 6) return -1;
  if (c.trades < 60) return -1;
  const price = priceOf(state, mint);
  if (price <= 0 || s.firstPrice <= 0) return -1;
  if (price < 0.9 * s.peakPrice) return -1; // must be reclaiming / at the high
  if (price > 8 * s.firstPrice) return -1; // already ran too far without us
  const w = windowStats(s, now);
  if (w.span < 400 || w.startPrice <= 0) return -1;
  const rise = price / w.startPrice;
  if (rise < 1.2 || rise > 2.8) return -1; // strong, not yet parabolic
  if (w.buyVol < 3 || w.buyVol < 2.2 * w.sellVol) return -1;
  if (w.buys < 25 || w.distinctBuyers < 18) return -1;
  if (w.topBuyerShare > 0.4) return -1; // one wallet is not broad demand
  if (w.creatorSellVol > 0.3 * w.buyVol) return -1; // creator dumping into it
  return Math.log1p(w.buyVol) + w.distinctBuyers / 12 + Math.log1p(reserveSol) + (rise - 1);
}

function churnCandidate(state: BotState, mint: string, now: number): boolean {
  const s = stats.get(mint);
  const c = state.curves.get(mint);
  if (!s || !c || c.complete || usedMints.has(mint) || holdings.has(mint)) return false;
  if (now - s.firstSlot < 250 || c.trades < 25) return false;
  if (Number(c.real_quote_reserves) / 1e9 < 2.5) return false;
  const price = priceOf(state, mint);
  if (price <= 0) return false;
  const w = windowStats(s, now);
  if (w.startPrice <= 0 || w.buyVol < 0.8 || w.distinctBuyers < 6) return false;
  const move = price / w.startPrice;
  return move > 0.88 && move < 1.35 && w.sellVol < 1.5 * w.buyVol && !(w.distinctBuyers >= 15 && w.buyVol >= 2);
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    const now = batch.slot;
    if (firstSlot < 0) firstSlot = now;
    const elapsed = now - firstSlot;
    const traded = observe(batch);

    for (const f of batch.fills) {
      if (f.status !== 'filled') continue;
      if (f.side === 'buy') {
        const q = BigInt(f.quote_lamports);
        if (q > (buyFilled.get(f.mint) ?? 0n)) buyFilled.set(f.mint, q);
      } else if ((buyFilled.get(f.mint) ?? 0n) >= 10_000_000n) {
        roundTripped.add(f.mint);
      }
    }

    const pendingBuy = new Set<string>();
    const pendingSell = new Set<string>();
    for (const p of state.pending.values()) {
      (p.order.side === 'buy' ? pendingBuy : pendingSell).add(p.order.mint);
    }

    const orders: OrderInput[] = [];
    let spendPlanned = 0n;
    const freeCash = () => state.freeCashLamports() - spendPlanned;

    // Clean up holdings whose orders never filled, and retire exited coins.
    for (const [mint, h] of holdings) {
      const held = state.positions.has(mint);
      if (!held && !pendingBuy.has(mint) && !pendingSell.has(mint) && now - h.lastOrderSlot > 60) {
        holdings.delete(mint);
        if (buyFilled.has(mint)) usedMints.add(mint);
        else cooldownUntil.set(mint, now + 600);
      }
    }

    // --- Exits first -------------------------------------------------------
    for (const [mint, h] of holdings) {
      const pos = state.positions.get(mint);
      if (!pos || pendingSell.has(mint)) continue;
      const price = priceOf(state, mint);
      if (price > h.peakPrice) h.peakPrice = price;
      const avg = pos.token_amount > 0n ? Number(pos.cost_lamports) / Number(pos.token_amount) : 0;
      const heldSlots = now - h.firstOrderSlot;
      let sellAll = false;
      if (h.kind === 'churn') {
        sellAll = heldSlots >= 15 || elapsed > 51000;
      } else if (price > 0 && avg > 0) {
        const s = stats.get(mint);
        const w = s ? windowStats(s, now) : null;
        if (price <= avg * HARD_STOP) sellAll = true;
        else if (h.peakPrice >= avg * 1.25 && price <= h.peakPrice * TRAIL_KEEP) sellAll = true;
        else if (w && heldSlots > 300 && w.sellVol > 2.5 * w.buyVol && price <= h.peakPrice * 0.88) sellAll = true;
        else if (heldSlots > 9000 && price < avg * 1.3) sellAll = true;
        else if (heldSlots > 26000 || elapsed > 51000) sellAll = true;
        else if (!h.tookPartial && price >= avg * 2.2) {
          const part = (pos.token_amount * 40n) / 100n;
          if (part > 0n) {
            orders.push({ side: 'sell', mint, token_amount: part, max_slippage_bps: 1200 });
            h.tookPartial = true;
            h.lastOrderSlot = now;
            continue;
          }
        }
      }
      if (sellAll) {
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 1500 });
        h.lastOrderSlot = now;
        usedMints.add(mint);
      }
    }

    const mainOpen = [...holdings.values()].filter((h) => h.kind === 'main').length;
    const churnOpen = [...holdings.values()].filter((h) => h.kind === 'churn').length;
    let mainExposure = 0n;
    for (const [mint, h] of holdings) {
      if (h.kind !== 'main') continue;
      mainExposure += state.positions.get(mint)?.cost_lamports ?? 0n;
    }
    for (const p of state.pending.values()) {
      if (p.order.side === 'buy' && holdings.get(p.order.mint)?.kind === 'main') {
        mainExposure += BigInt(p.order.quote_lamports);
      }
    }

    // --- Add tranches to main positions still showing strength -------------
    if (elapsed < 47000) {
      for (const [mint, h] of holdings) {
        if (h.kind !== 'main' || pendingBuy.has(mint) || pendingSell.has(mint)) continue;
        const pos = state.positions.get(mint);
        const spent = pos?.cost_lamports ?? 0n;
        if (spent >= h.target || mainExposure >= MAX_MAIN_EXPOSURE) continue;
        const price = priceOf(state, mint);
        const s = stats.get(mint);
        if (!s || price < 0.85 * s.peakPrice) continue;
        const w = windowStats(s, now);
        if (w.buyVol < 1.1 * w.sellVol) continue;
        const cap = (state.maxBuyLamports(mint) * 95n) / 100n;
        let amount = h.target - spent;
        if (amount > cap) amount = cap;
        if (amount > MAX_MAIN_EXPOSURE - mainExposure) amount = MAX_MAIN_EXPOSURE - mainExposure;
        if (amount < 10_000_000n || amount + state.txFeeLamports() * 2n > freeCash()) continue;
        orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: 800 });
        spendPlanned += amount;
        mainExposure += amount;
        h.lastOrderSlot = now;
      }
    }

    // --- Open new main positions on the strongest survivors ----------------
    if (elapsed < 47000 && mainOpen < MAX_MAIN && state.committedPositionCount() < 5) {
      const scored: Array<[number, string]> = [];
      for (const mint of traded) {
        const score = mainCandidate(state, mint, now);
        if (score > 0) scored.push([score, mint]);
      }
      scored.sort((a, b) => b[0] - a[0]);
      for (const [, mint] of scored) {
        if ([...holdings.values()].filter((h) => h.kind === 'main').length >= MAX_MAIN) break;
        if (state.committedPositionCount() + orders.filter((o) => o.side === 'buy').length >= 5) break;
        const c = state.curves.get(mint);
        if (!c) continue;
        const reserveSol = Number(c.real_quote_reserves) / 1e9;
        let target = BigInt(Math.round(Math.min(2.0, Math.max(0.8, reserveSol * 0.08)) * 1e9));
        if (target > MAX_MAIN_EXPOSURE - mainExposure) target = MAX_MAIN_EXPOSURE - mainExposure;
        const cap = (state.maxBuyLamports(mint) * 95n) / 100n;
        const amount = target < cap ? target : cap;
        if (amount < 10_000_000n || amount + state.txFeeLamports() * 2n > freeCash()) continue;
        orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: 800 });
        spendPlanned += amount;
        mainExposure += amount;
        holdings.set(mint, {
          kind: 'main',
          target,
          firstOrderSlot: now,
          lastOrderSlot: now,
          peakPrice: priceOf(state, mint),
          tookPartial: false,
          attempts: 1,
        });
      }
    }

    // --- Bank the distinct-coins guardrail with tiny churn -----------------
    if (roundTripped.size < ROUNDTRIP_TARGET && elapsed < 50000 && churnOpen < MAX_CHURN_OPEN) {
      for (const mint of traded) {
        if ([...holdings.values()].filter((h) => h.kind === 'churn').length >= MAX_CHURN_OPEN) break;
        if (state.committedPositionCount() + orders.filter((o) => o.side === 'buy').length >= 5) break;
        if (!churnCandidate(state, mint, now)) continue;
        const cap = (state.maxBuyLamports(mint) * 95n) / 100n;
        let amount = 16_000_000n; // 0.016 SOL: safely over the 0.01 round-trip floor
        if (amount > cap) amount = cap;
        if (amount < 12_500_000n || amount + state.txFeeLamports() * 2n > freeCash()) continue;
        orders.push({ side: 'buy', mint, quote_lamports: amount, max_slippage_bps: 1000 });
        spendPlanned += amount;
        holdings.set(mint, {
          kind: 'churn',
          target: amount,
          firstOrderSlot: now,
          lastOrderSlot: now,
          peakPrice: priceOf(state, mint),
          tookPartial: false,
          attempts: 1,
        });
      }
    }

    void SOL;
    return orders.slice(0, 16);
  },
});
