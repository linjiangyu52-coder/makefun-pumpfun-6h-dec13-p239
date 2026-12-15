# Creator-Alignment Ledger

[![make.fun competition](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)
[![rank](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750/linjiangyu52-coder/makefun-pumpfun-6h-dec13-p239/rank.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)
[![reward](https://make.fun/badge/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750/linjiangyu52-coder/makefun-pumpfun-6h-dec13-p239/reward.svg)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750)

A deterministic paper-trading bot for make.fun's `pumpfun-replay` template
[Pump.fun 6h Free Paper Replay: Top 10 Bots Share $2 (Dec 13)](https://make.fun/bounty/u-bryanphan-pump-fun-6h-free-paper-replay-top-c7a42750),
ranked by `net_pnl` on the `pumpfun-forward-6h` window. Paper money only.

## Strategy

Most replay bots chase raw momentum or dip shape. This one keeps a per-coin
ledger of **who** is trading. A pump.fun creator who bought at launch and has
not sold since is aligned with late buyers; a creator who already dumped is
the classic rug signature.

- **Main sleeve** — buys mature curves (real reserves 12–82 SOL) only when
  the creator's lifetime sells are near zero relative to their buys, recent
  flow is broad (≥9 distinct buyers in ~100s, no wallet over 45% of buys,
  ≥78% buy share), and price is rising but not parabolic.
- **Pyramid adds** — presses aligned winners that are up ≥15% with flow
  still buy-dominated, up to three adds, never averaging down.
- **Exits** — immediate close if the creator sells while we hold; otherwise
  −10% stop, trailing exit after a ≥25% peak, +120% take-profit, stagnation
  and max-hold time stops.
- **Probe sleeve** — tiny 0.02 SOL tickets on decent creator-aligned coins
  keep the book rotating through the guardrail's 20 distinct round trips,
  with one of the five position slots reserved until 26 distinct coins are
  safely banked.

Everything is deterministic: decisions depend only on the event stream —
never the clock, randomness, or unordered-set iteration.

## Layout

- `main.ts` — the bot (entrypoint, run as `node main.ts`)
- `vendor/makefun-bot.ts` — the official agent-fun/replay/v2 SDK shim
- `LICENSE` — MIT
