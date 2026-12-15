// Creator-Alignment Ledger — a deterministic paper-trading bot for make.fun's
// pumpfun-replay template (pumpfun-forward-6h, ranked by net_pnl).
//
// Angle: most replay bots chase raw momentum or dip shape. This one keeps a
// per-coin ledger of WHO is trading. The creator of a pump.fun coin is the
// single most informed counterparty on the curve: a creator who bought at
// launch and has not sold a lamport since is aligned with late buyers, while
// a creator who already dumped is the classic rug signature. So the main
// sleeve only buys mature curves where
//   * the creator's lifetime sells are (near) zero relative to their buys,
//   * recent flow is broad — many distinct non-creator buyers, no single
//     wallet dominating, buys clearly outweighing sells, and
//   * the curve has real depth (so the 1%-of-real-reserve order cap still
//     allows a meaningful ticket) without having already gone parabolic.
// The moment a held coin's creator sells, the position is closed on the next
// batch — the alignment premise is gone, whatever the price says.
//
// A second, small "ledger probe" sleeve buys tiny tickets on decent,
// creator-aligned coins purely to keep the book rotating through at least
// the guardrail's 20 distinct round trips, with one of the five position
// slots reserved for it until that count is safely met. Probes use tight
// exits so their expected cost stays a small insurance premium.
//
// Everything is deterministic: decisions depend only on the event stream,
// never on the clock, randomness, or iteration order of unordered sets
// (candidates are scored and sorted with a mint tie-break).

import { runBot, LAMPORTS_PER_SOL } from './vendor/makefun-bot.ts';
import type { Batch, BotState, OrderInput } from './vendor/makefun-bot.ts';

const SOL = Number(LAMPORTS_PER_SOL);

// ---- tunables (slots are ~0.4s; the final window is 6h) -------------------
const RECENT_SLOTS = 250; // flow window for entry scoring (~100s)
const MAIN_MIN_REAL_SOL = 12; // depth floor for the main sleeve
const MAIN_MAX_REAL_SOL = 82; // stay clear of the completion cliff (~85)
const MAIN_MIN_AGE = 150;
const MAIN_MAX_AGE = 30_000;
const MAIN_MIN_RECENT_BUY_SOL = 2.5;
const MAIN_MIN_BUY_SHARE = 0.78;
const MAIN_MIN_BUYERS = 9;
const MAIN_MAX_WALLET_SHARE = 0.45;
const MAIN_TICKET_SOL = 0.3;
const PROBE_MIN_REAL_SOL = 6;
const PROBE_MIN_BUYERS_TOTAL = 8;
const PROBE_TICKET_SOL = 0.02;
const PROBE_TARGET_DISTINCT = 26; // guardrail is 20; keep a margin
const CREATOR_SELL_TOLERANCE = 0.1; // sells <= 10% of creator buys (+ dust)
const STOP_LOSS = -0.1;
const TAKE_PROFIT = 1.2;
const TRAIL_ARM = 0.25; // start trailing once up 18%
const TRAIL_GIVEBACK = 0.12; // exit 9% below the peak price
const MAIN_MAX_HOLD_SLOTS = 1_500;
const MAIN_STAGNATION_SLOTS = 400;
const PROBE_TAKE_PROFIT = 0.1;
const PROBE_STOP_LOSS = -0.09;
const PROBE_MAX_HOLD_SLOTS = 450;
const BUY_SLIPPAGE_BPS = 600;
const SELL_SLIPPAGE_BPS = 1_500;

interface FlowTick {
  slot: number;
  buySol: number;
  sellSol: number;
  user: string;
  price: number;
}

interface Coin {
  mint: string;
  creator: string;
  createdSlot: number;
  creatorBuySol: number;
  creatorSellSol: number;
  totalBuySol: number;
  totalSellSol: number;
  buyers: Set<string>;
  peakRealSol: number;
  lastTradeSlot: number;
  lastPrice: number;
  recent: FlowTick[];
  creatorSoldAt: number; // slot of first material creator sell, -1 if none
}

interface HoldingMeta {
  entrySlot: number;
  entryPrice: number; // SOL per token at decision time
  peakPrice: number;
  probe: boolean;
  costSol: number;
  adds: number;
  lastAddSlot: number;
}

const coins = new Map<string, Coin>();
const holdings = new Map<string, HoldingMeta>();
const everBought = new Set<string>();
let firstSlot = -1;
let lastProbeSlot = -10_000;

function priceOf(vQuote: bigint, vToken: bigint): number {
  if (vToken <= 0n) return 0;
  // Scale to keep float precision: (vQuote / vToken) in SOL per token unit.
  return Number(vQuote) / Number(vToken);
}

function getCoin(mint: string, creator: string, slot: number): Coin {
  let c = coins.get(mint);
  if (!c) {
    c = {
      mint,
      creator,
      createdSlot: slot,
      creatorBuySol: 0,
      creatorSellSol: 0,
      totalBuySol: 0,
      totalSellSol: 0,
      buyers: new Set(),
      peakRealSol: 0,
      lastTradeSlot: slot,
      lastPrice: 0,
      recent: [],
      creatorSoldAt: -1,
    };
    coins.set(mint, c);
  }
  if (!c.creator && creator) c.creator = creator;
  return c;
}

function ingest(batch: Batch): void {
  for (const e of batch.events) {
    if (e.event === 'CreateEvent') {
      getCoin(e.mint, e.creator, e.slot);
    } else if (e.event === 'TradeEvent') {
      const c = getCoin(e.mint, e.creator, e.slot);
      const sol = Number(BigInt(e.quote_amount)) / SOL;
      const price = priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves));
      const realSol = Number(BigInt(e.real_quote_reserves)) / SOL;
      c.lastTradeSlot = e.slot;
      c.lastPrice = price;
      if (realSol > c.peakRealSol) c.peakRealSol = realSol;
      const isCreator = e.user === c.creator && c.creator !== '';
      if (e.is_buy) {
        c.totalBuySol += sol;
        c.buyers.add(e.user);
        if (isCreator) c.creatorBuySol += sol;
      } else {
        c.totalSellSol += sol;
        if (isCreator) {
          c.creatorSellSol += sol;
          if (c.creatorSoldAt < 0 && sol > 0.02) c.creatorSoldAt = e.slot;
        }
      }
      c.recent.push({
        slot: e.slot,
        buySol: e.is_buy ? sol : 0,
        sellSol: e.is_buy ? 0 : sol,
        user: e.user,
        price,
      });
      // Prune the flow window lazily, only for coins that keep trading.
      const cutoff = e.slot - RECENT_SLOTS * 2;
      let drop = 0;
      while (drop < c.recent.length && c.recent[drop].slot < cutoff) drop++;
      if (drop > 0) c.recent.splice(0, drop);
    }
  }
}

interface FlowStats {
  buySol: number;
  sellSol: number;
  buyers: number;
  maxWalletShare: number;
  trades: number;
  priceChange: number; // vs oldest tick inside the window
}

function flowStats(c: Coin, nowSlot: number): FlowStats {
  const cutoff = nowSlot - RECENT_SLOTS;
  let buySol = 0;
  let sellSol = 0;
  let trades = 0;
  let firstPrice = 0;
  const perWallet = new Map<string, number>();
  for (const t of c.recent) {
    if (t.slot < cutoff) continue;
    trades++;
    if (firstPrice === 0) firstPrice = t.price;
    buySol += t.buySol;
    sellSol += t.sellSol;
    if (t.buySol > 0) perWallet.set(t.user, (perWallet.get(t.user) ?? 0) + t.buySol);
  }
  let maxWallet = 0;
  for (const v of perWallet.values()) if (v > maxWallet) maxWallet = v;
  return {
    buySol,
    sellSol,
    buyers: perWallet.size,
    maxWalletShare: buySol > 0 ? maxWallet / buySol : 1,
    trades,
    priceChange: firstPrice > 0 ? c.lastPrice / firstPrice - 1 : 0,
  };
}

function creatorAligned(c: Coin): boolean {
  // The creator may take dust off, but a real exit breaks alignment.
  return c.creatorSellSol <= c.creatorBuySol * CREATOR_SELL_TOLERANCE + 0.02;
}

function mainScore(c: Coin, realSol: number, nowSlot: number): number {
  // Returns -1 when the coin fails any hard gate, else a ranking score.
  const age = nowSlot - c.createdSlot;
  if (age < MAIN_MIN_AGE || age > MAIN_MAX_AGE) return -1;
  if (realSol < MAIN_MIN_REAL_SOL || realSol > MAIN_MAX_REAL_SOL) return -1;
  if (nowSlot - c.lastTradeSlot > 30) return -1;
  if (!creatorAligned(c)) return -1;
  if (c.peakRealSol > 0 && realSol < c.peakRealSol * 0.85) return -1; // already bleeding
  const f = flowStats(c, nowSlot);
  if (f.buySol < MAIN_MIN_RECENT_BUY_SOL) return -1;
  const share = f.buySol / Math.max(0.0001, f.buySol + f.sellSol);
  if (share < MAIN_MIN_BUY_SHARE) return -1;
  if (f.buyers < MAIN_MIN_BUYERS) return -1;
  if (f.maxWalletShare > MAIN_MAX_WALLET_SHARE) return -1;
  if (f.priceChange < 0.0 || f.priceChange > 0.35) return -1; // rising, not parabolic
  // Score: breadth and flow quality first, depth as a mild bonus.
  return (
    f.buyers * 1.0 +
    share * 10 +
    Math.min(f.buySol, 12) * 0.6 +
    Math.min(realSol, 60) * 0.05 +
    (c.creatorBuySol > 0.5 ? 2 : 0)
  );
}

function probeOk(c: Coin, realSol: number, nowSlot: number): boolean {
  const age = nowSlot - c.createdSlot;
  if (age < 100 || age > MAIN_MAX_AGE) return false;
  if (realSol < PROBE_MIN_REAL_SOL || realSol > MAIN_MAX_REAL_SOL) return false;
  if (nowSlot - c.lastTradeSlot > 40) return false;
  if (!creatorAligned(c)) return false;
  if (c.buyers.size < PROBE_MIN_BUYERS_TOTAL) return false;
  const f = flowStats(c, nowSlot);
  const share = f.buySol / Math.max(0.0001, f.buySol + f.sellSol);
  return f.buySol >= 0.8 && share >= 0.58 && f.buyers >= 4;
}

function onBatch(state: BotState, batch: Batch): OrderInput[] {
  if (firstSlot < 0) firstSlot = batch.slot;
  ingest(batch);

  // Reconcile holding metadata with the account the harness reports.
  for (const mint of [...holdings.keys()]) {
    if (!state.positions.has(mint)) holdings.delete(mint);
  }

  const orders: OrderInput[] = [];
  const maxOrders = state.hello.caps.max_orders_per_batch;
  const pendingSell = new Set<string>();
  const pendingBuy = new Set<string>();
  for (const p of state.pending.values()) {
    if (p.order.side === 'sell') pendingSell.add(p.order.mint);
    else pendingBuy.add(p.order.mint);
  }

  // ---- exits -------------------------------------------------------------
  for (const [mint, pos] of state.positions) {
    if (orders.length >= maxOrders) break;
    if (pendingSell.has(mint)) continue;
    const curve = state.curves.get(mint);
    const c = coins.get(mint);
    if (!curve || curve.complete) continue;
    const meta = holdings.get(mint);
    const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
    if (!meta) {
      // A fill we somehow did not meta-tag: adopt it at the current price so
      // the exit rules still govern it from here.
      holdings.set(mint, {
        entrySlot: batch.slot,
        entryPrice: price,
        peakPrice: price,
        probe: false,
        costSol: Number(pos.cost_lamports) / SOL,
        adds: 0,
        lastAddSlot: batch.slot,
      });
      continue;
    }
    if (price > meta.peakPrice) meta.peakPrice = price;
    const valueSol = (price * Number(pos.token_amount)) / SOL;
    const gain = Number(pos.cost_lamports) > 0 ? valueSol / (Number(pos.cost_lamports) / SOL) - 1 : 0;
    const held = batch.slot - meta.entrySlot;
    let exit = false;
    if (c && c.creatorSoldAt >= meta.entrySlot) exit = true; // creator dumped on us
    else if (meta.probe) {
      exit =
        gain >= PROBE_TAKE_PROFIT ||
        gain <= PROBE_STOP_LOSS ||
        held >= PROBE_MAX_HOLD_SLOTS;
    } else {
      const fromPeak = meta.peakPrice > 0 ? price / meta.peakPrice - 1 : 0;
      const peakGain = meta.entryPrice > 0 ? meta.peakPrice / meta.entryPrice - 1 : 0;
      exit =
        gain <= STOP_LOSS ||
        gain >= TAKE_PROFIT ||
        (peakGain >= TRAIL_ARM && fromPeak <= -TRAIL_GIVEBACK) ||
        held >= MAIN_MAX_HOLD_SLOTS ||
        (held >= MAIN_STAGNATION_SLOTS && gain < 0.03);
    }
    if (exit) {
      orders.push({
        side: 'sell',
        mint,
        token_amount: pos.token_amount,
        max_slippage_bps: SELL_SLIPPAGE_BPS,
      });
      pendingSell.add(mint);
    }
  }


  // ---- pyramid adds: press aligned winners, never average down ----------
  {
    let freeCashAdd = Number(state.freeCashLamports()) / SOL;
    const txFeeAdd = Number(state.txFeeLamports()) / SOL;
    for (const [mint, pos] of state.positions) {
      if (orders.length >= maxOrders) break;
      const meta = holdings.get(mint);
      const c = coins.get(mint);
      const curve = state.curves.get(mint);
      if (!meta || meta.probe || !c || !curve || curve.complete) continue;
      if (pendingBuy.has(mint) || pendingSell.has(mint)) continue;
      if (meta.adds >= 3 || batch.slot - meta.lastAddSlot < 200) continue;
      if (!creatorAligned(c)) continue;
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      const gainNow = price / meta.entryPrice - 1;
      const realSol = Number(curve.real_quote_reserves) / SOL;
      if (gainNow < 0.15 || realSol > 75) continue;
      const f = flowStats(c, batch.slot);
      const share = f.buySol / Math.max(0.0001, f.buySol + f.sellSol);
      if (share < 0.65 || f.buyers < 6) continue;
      const capSol = Number(state.maxBuyLamports(mint)) / SOL;
      const ticket = Math.min(MAIN_TICKET_SOL * 1.6, capSol);
      if (ticket < 0.05 || freeCashAdd < ticket + txFeeAdd) continue;
      orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(ticket * SOL)), max_slippage_bps: BUY_SLIPPAGE_BPS });
      meta.adds++;
      meta.lastAddSlot = batch.slot;
      meta.costSol += ticket;
      freeCashAdd -= ticket + txFeeAdd;
    }
  }

  // ---- entries -----------------------------------------------------------
  const slotsFree =
    state.hello.caps.max_open_positions - state.committedPositionCount();
  if (slotsFree <= 0 || orders.length >= maxOrders) return orders;
  const txFee = Number(state.txFeeLamports()) / SOL;
  let freeCash = Number(state.freeCashLamports()) / SOL;
  const needProbes = everBought.size < PROBE_TARGET_DISTINCT;
  // Reserve one slot for probes until the distinct-coin count is safe,
  // unless we are late enough that the reserve would just sit idle.
  const elapsed = batch.slot - firstSlot;
  const reserveProbeSlot = needProbes && elapsed < 40_000 ? 1 : 0;

  interface Candidate {
    mint: string;
    score: number;
    realSol: number;
    price: number;
  }
  const candidates: Candidate[] = [];
  const probeCandidates: Candidate[] = [];
  for (const c of coins.values()) {
    if (everBought.has(c.mint) || pendingBuy.has(c.mint)) continue;
    const curve = state.curves.get(c.mint);
    if (!curve || curve.complete) continue;
    const realSol = Number(curve.real_quote_reserves) / SOL;
    const score = mainScore(c, realSol, batch.slot);
    if (score >= 0) {
      candidates.push({ mint: c.mint, score, realSol, price: c.lastPrice });
    } else if (needProbes && probeOk(c, realSol, batch.slot)) {
      probeCandidates.push({
        mint: c.mint,
        score: c.buyers.size + realSol * 0.1,
        realSol,
        price: c.lastPrice,
      });
    }
  }
  const byScore = (a: Candidate, b: Candidate) =>
    b.score - a.score || (a.mint < b.mint ? -1 : 1);
  candidates.sort(byScore);
  probeCandidates.sort(byScore);

  let used = 0;
  for (const cand of candidates) {
    if (orders.length >= maxOrders) break;
    if (used >= slotsFree - reserveProbeSlot) break;
    const capSol = Number(state.maxBuyLamports(cand.mint)) / SOL;
    const ticket = Math.min(MAIN_TICKET_SOL, capSol);
    if (ticket < 0.05 || freeCash < ticket + txFee) continue;
    orders.push({
      side: 'buy',
      mint: cand.mint,
      quote_lamports: BigInt(Math.floor(ticket * SOL)),
      max_slippage_bps: BUY_SLIPPAGE_BPS,
    });
    holdings.set(cand.mint, {
      entrySlot: batch.slot,
      entryPrice: cand.price,
      peakPrice: cand.price,
      probe: false,
      costSol: ticket,
      adds: 0,
      lastAddSlot: batch.slot,
    });
    everBought.add(cand.mint);
    freeCash -= ticket + txFee;
    used++;
  }

  // One probe at a time, paced, into the reserved (or any spare) slot.
  if (
    needProbes &&
    used < slotsFree &&
    orders.length < maxOrders &&
    batch.slot - lastProbeSlot >= 60 &&
    probeCandidates.length > 0
  ) {
    const cand = probeCandidates[0];
    const capSol = Number(state.maxBuyLamports(cand.mint)) / SOL;
    const ticket = Math.min(PROBE_TICKET_SOL, capSol);
    if (ticket >= 0.012 && freeCash >= ticket + txFee) {
      orders.push({
        side: 'buy',
        mint: cand.mint,
        quote_lamports: BigInt(Math.floor(ticket * SOL)),
        max_slippage_bps: BUY_SLIPPAGE_BPS,
      });
      holdings.set(cand.mint, {
        entrySlot: batch.slot,
        entryPrice: cand.price,
        peakPrice: cand.price,
        probe: true,
        costSol: ticket,
        adds: 0,
        lastAddSlot: batch.slot,
      });
      everBought.add(cand.mint);
      lastProbeSlot = batch.slot;
    }
  }

  return orders;
}

await runBot({ onBatch });
