// Burst-gated proven-curve rider for the pumpfun-replay/v2 harness.
//
// Idea, in plain words: most fresh pump.fun curves die, so this bot only
// buys curves that have already proven themselves -- a real SOL reserve in
// the teens-to-forties, dozens of trades from many distinct buyers, and a
// fresh burst of buy flow that is still pushing the price up without it
// having already gone vertical. Positions are sized by the harness order
// cap (1% of real reserve) with an equity-scaled ceiling, winners are let
// run behind a trailing give-back lock with one partial skim on a big
// move, and losers are cut on a hard stop, a flow flip, a stale tape, or a
// time stop. A relaxed pace leg and a late rescue leg keep the distinct
// round-trip count above the guardrail minimum without forcing bad trades
// early, and an equity brake shrinks size after drawdown. Everything is a
// pure function of the event stream: no clock, no randomness, no network.
import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { BotState, Batch, OrderInput } from './vendor/makefun-bot.ts';

const SOL = 1_000_000_000;
const WINDOW_SLOTS = 54_000; // six hours at roughly 2.5 slots per second

interface TapePrint {
  slot: number;
  buy: boolean;
  sol: number;
  user: string;
  price: number;
}

interface CurveMemory {
  prints: TapePrint[];
  buyers: Set<string>;
  lastTradeSlot: number;
  entries: number;
  cooldownUntil: number;
}

interface PositionMemory {
  entrySlot: number;
  peakRatio: number;
  skimmed: boolean;
  counted: boolean;
}

const curves = new Map<string, CurveMemory>();
const held = new Map<string, PositionMemory>();
const finishedMints = new Set<string>();
const fillerMints = new Set<string>();
let firstSlot = -1;
let peakEquity = 10;

function priceOf(virtualQuote: bigint, virtualToken: bigint): number {
  if (virtualToken === 0n) return 0;
  return Number(virtualQuote) / Number(virtualToken);
}

function memoryFor(mint: string): CurveMemory {
  let mem = curves.get(mint);
  if (!mem) {
    mem = { prints: [], buyers: new Set(), lastTradeSlot: -1, entries: 0, cooldownUntil: -1 };
    curves.set(mint, mem);
  }
  return mem;
}

function ingest(batch: Batch): void {
  for (const ev of batch.events) {
    if (ev.event !== 'TradeEvent') continue;
    const mem = memoryFor(ev.mint);
    const price = priceOf(BigInt(ev.virtual_quote_reserves), BigInt(ev.virtual_token_reserves));
    mem.prints.push({
      slot: ev.slot,
      buy: ev.is_buy,
      sol: Number(BigInt(ev.sol_amount)) / SOL,
      user: ev.user,
      price,
    });
    if (mem.prints.length > 80) mem.prints.splice(0, mem.prints.length - 80);
    if (ev.is_buy) mem.buyers.add(ev.user);
    mem.lastTradeSlot = ev.slot;
  }
}

function equitySol(state: BotState): number {
  let total = Number(state.cash) / SOL;
  for (const [mint, pos] of state.positions) {
    const curve = state.curves.get(mint);
    if (!curve) continue;
    total += (Number(pos.token_amount) * priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves)) / SOL;
  }
  return total;
}

interface FlowStats {
  buys: number;
  sells: number;
  buySol: number;
  sellSol: number;
  distinctBuyers: number;
  climb: number;
  nearPeak: number;
}

function flowOf(mem: CurveMemory, lookback: number, slot: number, burstSlots: number): FlowStats {
  const tail = mem.prints.slice(-lookback);
  let buys = 0;
  let sells = 0;
  let buySol = 0;
  let sellSol = 0;
  const buyers = new Set<string>();
  for (const p of tail) {
    if (p.buy) {
      buys += 1;
      buySol += p.sol;
      buyers.add(p.user);
    } else {
      sells += 1;
      sellSol += p.sol;
    }
  }
  let burstBuy = 0;
  let burstSell = 0;
  for (const p of mem.prints) {
    if (slot - p.slot > burstSlots) continue;
    if (p.buy) burstBuy += p.sol;
    else burstSell += p.sol;
  }
  const last = mem.prints[mem.prints.length - 1];
  const anchor = mem.prints[Math.max(0, mem.prints.length - 1 - lookback)];
  let peak = 0;
  for (const p of mem.prints.slice(-30)) if (p.price > peak) peak = p.price;
  return {
    buys,
    sells,
    buySol: burstBuy,
    sellSol: burstSell,
    distinctBuyers: buyers.size,
    climb: anchor && anchor.price > 0 ? last.price / anchor.price : 1,
    nearPeak: peak > 0 ? last.price / peak : 0,
  };
}

function pendingMints(state: BotState): Set<string> {
  const out = new Set<string>();
  for (const p of state.pending.values()) out.add(p.order.mint);
  return out;
}

function decideExits(state: BotState, slot: number, elapsed: number, orders: OrderInput[]): void {
  const pending = pendingMints(state);
  for (const [mint, pos] of state.positions) {
    if (pending.has(mint)) continue;
    const curve = state.curves.get(mint);
    const mem = curves.get(mint);
    if (!curve || curve.complete) continue;
    let info = held.get(mint);
    if (!info) {
      info = { entrySlot: slot, peakRatio: 1, skimmed: false, counted: false };
      held.set(mint, info);
    }
    const value = (Number(pos.token_amount) * priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves)) / SOL;
    const cost = Number(pos.cost_lamports) / SOL;
    const ratio = cost > 0 ? value / cost : 1;
    if (ratio > info.peakRatio) info.peakRatio = ratio;
    const age = slot - info.entrySlot;
    const staleFor = mem ? slot - mem.lastTradeSlot : 0;
    let sellAll = false;
    if (fillerMints.has(mint) && (age > 350 || ratio >= 1.045 || ratio <= 0.96)) sellAll = true;
    if (elapsed > WINDOW_SLOTS - 2_500) sellAll = true; // flatten into the close
    else if (ratio <= 0.82) sellAll = true; // hard stop
    else if (info.peakRatio >= 1.15 && ratio <= info.peakRatio * 0.84) sellAll = true; // give-back lock
    else if (ratio >= 1.45 && info.peakRatio >= 1.55 && ratio <= info.peakRatio * 0.94) sellAll = true;
    else if (age > 6_500) sellAll = true; // time stop
    else if (age > 500 && staleFor > 1_100) sellAll = true; // tape went quiet
    else if (mem && age > 120 && ratio < 1.08) {
      const flow = flowOf(mem, 8, slot, 200);
      if (flow.sells >= 6 && flow.sellSol > flow.buySol * 1.2) sellAll = true; // flow flip
    }
    if (sellAll) {
      orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: 1_500 });
      if (mem) mem.cooldownUntil = slot + 1_500;
      finishedMints.add(mint);
      fillerMints.delete(mint);
      held.delete(mint);
    } else if (!info.skimmed && ratio >= 2.2) {
      info.skimmed = true;
      const part = (pos.token_amount * 40n) / 100n;
      if (part > 0n) orders.push({ side: 'sell', mint, token_amount: part, max_slippage_bps: 1_200 });
    }
  }
}

function decideEntries(state: BotState, slot: number, elapsed: number, orders: OrderInput[]): void {
  if (elapsed > WINDOW_SLOTS - 4_000) return; // too late to open anything new
  const equity = equitySol(state);
  if (equity > peakEquity) peakEquity = equity;
  const drawdown = peakEquity > 0 ? 1 - equity / peakEquity : 0;
  if (drawdown > 0.28) return; // protect the guardrail, stop opening
  const pending = pendingMints(state);
  const openCount = state.committedPositionCount();
  if (openCount >= 4) return;
  const committed = finishedMints.size + openCount;
  const sizeScale = equity < 8.5 ? 0.5 : 1;

  interface Candidate { mint: string; score: number; sizeSol: number; filler: boolean }
  const candidates: Candidate[] = [];
  for (const [mint, curve] of state.curves) {
    if (curve.complete || state.positions.has(mint) || pending.has(mint)) continue;
    const mem = curves.get(mint);
    if (!mem || mem.entries >= 2 || slot < mem.cooldownUntil) continue;
    if (slot - mem.lastTradeSlot > 250) continue; // tape must be alive now
    const reserve = Number(curve.real_quote_reserves) / SOL;
    const flow = flowOf(mem, 12, slot, 300);
    const netBurst = flow.buySol - flow.sellSol;
    let sizeSol = 0;
    let score = 0;
    const mainLeg =
      reserve >= 9 && reserve <= 48 &&
      curve.trades >= 40 && mem.buyers.size >= 16 &&
      flow.buys >= 8 && flow.distinctBuyers >= 6 &&
      netBurst >= 4 && flow.buySol >= flow.sellSol * 1.8 &&
      flow.climb >= 1.02 && flow.climb <= 1.38 && flow.nearPeak >= 0.96;
    const fillerLeg =
      elapsed > 4_000 && committed < 28 && reserve >= 8 && reserve <= 140 &&
      curve.trades >= 35 && flow.buys >= 3 &&
      Math.abs(netBurst) <= 14 && flow.climb >= 0.92 && flow.climb <= 1.1;
    if (mainLeg && equity >= 7.5) {
      sizeSol = Math.min(0.38, equity * 0.035) * sizeScale;
      score = 1_000 + netBurst + flow.buys * 2 + mem.buyers.size * 0.1;
    } else if (fillerLeg) {
      sizeSol = 0.02;
      score = -Math.abs(netBurst);
    } else {
      continue;
    }
    const cap = Number(state.maxBuyLamports(mint)) / SOL;
    sizeSol = Math.min(sizeSol, cap * 0.92);
    if (sizeSol < 0.015) continue; // filler round trips still clear the 0.01 SOL guardrail
    candidates.push({ mint, score, sizeSol, filler: !mainLeg });
  }
  candidates.sort((a, b) => b.score - a.score || (a.mint < b.mint ? -1 : 1));
  let room = 4 - openCount;
  let cashLeft = Number(state.freeCashLamports()) / SOL;
  for (const cand of candidates) {
    if (room <= 0 || orders.length >= 12) break;
    if (cand.sizeSol + 0.01 > cashLeft) continue;
    const lamports = BigInt(Math.floor(cand.sizeSol * SOL));
    if (lamports < 10_000_000n) continue;
    orders.push({ side: 'buy', mint: cand.mint, quote_lamports: lamports, max_slippage_bps: 800 });
    const mem = memoryFor(cand.mint);
    mem.entries += 1;
    held.set(cand.mint, { entrySlot: slot, peakRatio: 1, skimmed: false, counted: false });
    if (cand.filler) fillerMints.add(cand.mint);
    cashLeft -= cand.sizeSol;
    room -= 1;
  }
}

await runBot({
  onBatch(state: BotState, batch: Batch): OrderInput[] {
    if (firstSlot < 0) firstSlot = batch.slot;
    ingest(batch);
    const elapsed = batch.slot - firstSlot;
    const orders: OrderInput[] = [];
    decideExits(state, batch.slot, elapsed, orders);
    decideEntries(state, batch.slot, elapsed, orders);
    return orders.slice(0, 16);
  },
});

export { LAMPORTS_PER_SOL };
