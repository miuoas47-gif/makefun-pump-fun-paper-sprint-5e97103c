#!/usr/bin/env python3
"""Pump.fun paper-sprint bot: early-ignition momentum with volume confirmation.

Strategy ("ignition ride", written fresh for this entry):
  * Watch every new coin's TradeEvents. When a young coin (created within
    the last 6,000 slots) has climbed ~15% off its creation price without
    running past +160%, the last few trades are mostly buys from at least
    3 distinct buyers, and the price is still rising, buy a small tranche. Sizing is scaled down when the
    coin's recent realised volatility is high, and every order stays under the
    harness cap of 1% of the coin's real SOL reserves.
  * Exits are mechanical: sell half at +35%, sell half of the rest at +80%,
    otherwise ride a 15% trailing stop once the peak is +15% above entry, cut
    everything at -20%, and flatten any survivor after a short max-hold so no
    position can ride a pump all the way back down.
  * Risk: at most 5 open positions, at most ~0.10 SOL of cost in any one coin,
    one entry per coin, and new entries halt once realised cash losses pass
    0.8 SOL. Everything is deterministic: no clock, no randomness, no network,
    no files; every decision follows only from the hello / batch stream (slot,
    events, marks, fills, account) the harness sends on stdin, and the bot
    answers each batch with one reply carrying its orders.

Protocol: agent-fun/replay/v2 over newline-delimited JSON on stdin/stdout.
The harness sends a hello message, then one batch message per slot that
carries events (keyed by slot), then a done message. The bot answers every
batch with {"type": "reply", "seq": <batch seq>, "orders": [...]} where a buy
order is {side, client_id, mint, quote_lamports, max_slippage_bps} and a sell
order is {side, client_id, mint, token_amount, max_slippage_bps}.
"""

import json
import math
import sys
from collections import deque

LAMPORTS_PER_SOL = 1_000_000_000

# ---------------------------------------------------------------- tunables
ENTRY_GAIN = 0.15            # ignition: price vs creation price
ENTRY_MAX_GAIN = 1.60        # never chase a coin already +60% off creation
ENTRY_MIN_TRADES = 5         # need at least this many trades to judge
ENTRY_WINDOW = 8             # trades in the confirmation window
ENTRY_BUY_SHARE = 0.65       # buy SOL share of the confirmation window
ENTRY_MAX_AGE_SLOTS = 6000   # coin must be this young (slots since create)
ENTRY_MIN_BUYVOL8 = 0        # min buy SOL (lamports) in the last 8 trades
ENTRY_MIN_DISTINCT8 = 3      # min distinct buyers in the last 8 trades
BASE_SIZE = 50_000_000       # 0.05 SOL target tranche
MIN_SIZE = 12_000_000        # 0.012 SOL: above the 0.01 SOL round-trip floor
MAX_PER_MINT = 100_000_000   # 0.10 SOL max cost in one coin
MAX_ENTRIES_PER_BATCH = 2
TP1_GAIN = 0.35              # sell a tranche at +35%
TP1_FRAC = 0.5               # tranche size at TP1 (share of tokens)
TP2_GAIN = 0.80              # sell a tranche of the rest at +80%
TP2_FRAC = 0.5               # tranche size at TP2 (share of tokens)
TRAIL_START = 0.15           # trailing stop arms once peak is +15%
TRAIL_DROP = 0.15            # sell all if price falls 15% under the peak
HARD_STOP = 0.20             # sell all at -20% from entry
MAX_HOLD_SLOTS = 3000        # flatten survivors after this many slots
STALL_SLOTS = 0              # 0 = off; else exit if peak is still under
STALL_GAIN = 0.10            # STALL_GAIN after STALL_SLOTS (dead money)
CASH_HALT = 9_200_000_000    # stop new entries if cash falls under 9.2 SOL
SLIPPAGE_BPS = 500
HISTORY_TRADES = 24          # trades of price history kept per coin
PRUNE_AFTER_SLOTS = 30000    # drop idle, position-less coins after this


class Coin:
    """Per-mint market state, built only from the batch event stream."""

    __slots__ = (
        "create_slot", "p0", "last_price", "last_slot", "real_reserves",
        "complete", "trades", "buy_vol", "sell_vol", "entered", "exit_slot",
    )

    def __init__(self, create_slot, p0):
        self.create_slot = create_slot
        self.p0 = p0
        self.last_price = p0
        self.last_slot = create_slot
        self.real_reserves = 0
        self.complete = False
        self.trades = deque()  # (slot, price, is_buy, quote_lamports, user)
        self.buy_vol = 0
        self.sell_vol = 0
        self.entered = False
        self.exit_slot = -1

    def add_trade(self, slot, price, is_buy, quote, user=""):
        self.trades.append((slot, price, is_buy, quote, user))
        if is_buy:
            self.buy_vol += quote
        else:
            self.sell_vol += quote
        while len(self.trades) > HISTORY_TRADES:
            old = self.trades.popleft()
            if old[2]:
                self.buy_vol -= old[3]
            else:
                self.sell_vol -= old[3]
        self.last_price = price
        self.last_slot = slot

    def volatility(self):
        """Realised stdev of log returns over the kept trade prices."""
        n = len(self.trades)
        if n < 5:
            return 0.0
        rets = []
        prev = self.trades[0][1]
        for _, price, _, _, _ in self.trades:
            if price > 0.0 and prev > 0.0:
                rets.append(math.log(price / prev))
            prev = price
        if len(rets) < 4:
            return 0.0
        mean = sum(rets) / len(rets)
        var = sum((r - mean) ** 2 for r in rets) / len(rets)
        return math.sqrt(var)


class Bot:
    def __init__(self):
        self.coins = {}
        self.positions = {}  # mint -> dict(tokens, cost, entry, peak, slot, tp1, tp2)
        self.cash = 0
        self.max_positions = 5
        self.latency = 2
        self.order_no = 0
        self.halt_entries = False
        # Orders sent but not yet resolved (fills land ~latency slots later):
        # mint -> {"buy": bool, "sell_tokens": int}. Keeps the bot from
        # double-selling tokens, or opening a 6th position, while a fill is
        # still in flight.
        self.pending = {}
        # client_id -> (mint, side, qty) for every order sent and not yet
        # answered. A rejected fill carries token_amount "0", so the fill
        # alone cannot say what was ordered: the sent record is what clears
        # the pending reservation when any fill (filled, rejected or failed)
        # answers the order. Without this, one rejected sell would leave its
        # tokens reserved forever and the position could never be sold.
        self.sent = {}

    # ------------------------------------------------------------ plumbing
    def next_id(self, prefix):
        self.order_no += 1
        return "%s%d" % (prefix, self.order_no)

    def price_of(self, mint):
        """Best current price for a mint: mark-adjusted position price first,
        else the last traded price."""
        pos = self.positions.get(mint)
        if pos is not None and pos.get("mark_price") is not None:
            return pos["mark_price"]
        coin = self.coins.get(mint)
        return coin.last_price if coin is not None else None

    # ------------------------------------------------------------ batch flow
    def handle_batch(self, msg):
        slot = msg["slot"]
        self._apply_fills(msg.get("fills") or [])
        self._sync_account(msg.get("account") or {})
        for ev in msg.get("events") or []:
            self._apply_event(ev)
        for mk in msg.get("marks") or []:
            self._apply_mark(mk)
        orders = []
        orders += self._exits(slot)
        if not self.halt_entries:
            orders += self._entries(slot)
        if self.cash < CASH_HALT:
            self.halt_entries = True
        return orders

    def _apply_fills(self, fills):
        for f in fills:
            mint = f["mint"]
            status = f.get("status")
            cid = f.get("client_id") or ""
            if cid.startswith("_"):
                # Harness close (complete / flatten / writeoff): position gone.
                if status == "filled":
                    self.positions.pop(mint, None)
                    self.pending.pop(mint, None)
                    coin = self.coins.get(mint)
                    if coin is not None:
                        coin.exit_slot = f.get("slot", 0)
                continue
            rec = self.sent.pop(cid, None)
            if rec is None:
                continue
            _, side, qty = rec
            pend = self.pending.get(mint)
            if side == "buy":
                if pend is not None:
                    pend["buy"] = False
                if status != "filled":
                    # Rejected / failed buy: the coin may still ignite later.
                    coin = self.coins.get(mint)
                    if coin is not None:
                        coin.entered = False
                    continue
                tokens = int(f["token_amount"])
                paid = int(f["quote_lamports"])
                if tokens <= 0 or paid <= 0:
                    continue
                pos = self.positions.get(mint)
                if pos is None:
                    pos = {
                        "tokens": 0, "cost": 0, "entry": 0.0, "peak": 0.0,
                        "slot": f.get("slot", 0), "tp1": False, "tp2": False,
                        "mark_price": None, "sell_frac": 1.0,
                    }
                    self.positions[mint] = pos
                pos["tokens"] += tokens
                pos["cost"] += paid
                pos["entry"] = pos["cost"] / pos["tokens"]
                if pos["peak"] < pos["entry"]:
                    pos["peak"] = pos["entry"]
                coin = self.coins.get(mint)
                if coin is not None:
                    coin.entered = True
            else:  # sell
                # Clear the reservation with the SENT quantity: a rejected
                # fill reports token_amount "0", so the fill alone cannot.
                if pend is not None:
                    pend["sell_tokens"] = max(0, pend["sell_tokens"] - qty)
                if status != "filled":
                    # Rejected / failed sell: tokens stay put. If the curve
                    # could not absorb the whole payout, dribble out in
                    # smaller pieces next time instead of retrying in full.
                    if f.get("reason") == "max_order_size":
                        pos = self.positions.get(mint)
                        if pos is not None:
                            pos["sell_frac"] = max(pos.get("sell_frac", 1.0) / 4.0, 1.0 / 64.0)
                    continue
                pos = self.positions.get(mint)
                if pos is None:
                    continue
                pos["tokens"] -= int(f["token_amount"])
                if pos["tokens"] <= 0:
                    self.positions.pop(mint, None)
                    coin = self.coins.get(mint)
                    if coin is not None:
                        coin.exit_slot = f.get("slot", 0)

    def _sync_account(self, account):
        cash = account.get("cash_lamports")
        if cash is not None:
            self.cash = int(cash)
        held = {}
        for p in account.get("positions") or []:
            held[p["mint"]] = int(p["token_amount"])
        # Drop positions the harness no longer holds (closed / flattened).
        for mint in list(self.positions):
            if mint not in held:
                self.positions.pop(mint, None)
                coin = self.coins.get(mint)
                if coin is not None and coin.exit_slot < 0:
                    coin.exit_slot = -1
        # Adopt any held position we missed (defensive; fills should cover it).
        for mint, tokens in held.items():
            if mint not in self.positions and tokens > 0:
                coin = self.coins.get(mint)
                entry = coin.last_price if coin is not None else 0.0
                self.positions[mint] = {
                    "tokens": tokens, "cost": 0, "entry": entry,
                    "peak": entry, "slot": 0, "tp1": False, "tp2": False,
                    "mark_price": None, "sell_frac": 1.0,
                }

    def _apply_event(self, ev):
        kind = ev.get("event")
        mint = ev.get("mint")
        if mint is None:
            return
        if kind == "CreateEvent":
            vq = int(ev["virtual_quote_reserves"])
            vt = int(ev["virtual_token_reserves"])
            if vt <= 0:
                return
            coin = self.coins.get(mint)
            if coin is None:
                self.coins[mint] = Coin(ev["slot"], vq / vt)
            return
        if kind == "CompleteEvent":
            coin = self.coins.get(mint)
            if coin is not None:
                coin.complete = True
            return
        if kind != "TradeEvent":
            return
        coin = self.coins.get(mint)
        if coin is None:
            return
        vq = int(ev["virtual_quote_reserves"])
        vt = int(ev["virtual_token_reserves"])
        if vt <= 0:
            return
        coin.add_trade(
            ev["slot"], vq / vt, bool(ev["is_buy"]), int(ev["quote_amount"]),
            ev.get("user", ""),
        )
        coin.real_reserves = int(ev["real_quote_reserves"])

    def _apply_mark(self, mk):
        pos = self.positions.get(mk["mint"])
        if pos is None:
            return
        vt = int(mk["virtual_token_reserves"])
        vq = int(mk["virtual_quote_reserves"])
        if vt <= 0:
            return
        price = vq / vt
        pos["mark_price"] = price
        if price > pos["peak"]:
            pos["peak"] = price

    # ------------------------------------------------------------ decisions
    def _available(self, mint):
        pos = self.positions[mint]
        pend = self.pending.get(mint)
        held = pos["tokens"]
        if pend is not None:
            held -= pend["sell_tokens"]
        return held

    def _sell(self, orders, mint, qty):
        cid = self.next_id("s")
        orders.append({
            "side": "sell", "client_id": cid,
            "mint": mint, "token_amount": str(qty),
            "max_slippage_bps": SLIPPAGE_BPS,
        })
        self.sent[cid] = (mint, "sell", qty)
        pend = self.pending.setdefault(mint, {"buy": False, "sell_tokens": 0})
        pend["sell_tokens"] += qty

    def _exits(self, slot):
        orders = []
        for mint in sorted(self.positions):
            pos = self.positions[mint]
            price = self.price_of(mint)
            avail = self._available(mint)
            if price is None or price <= 0.0 or avail <= 0:
                continue
            entry = pos["entry"]
            if entry <= 0.0:
                continue
            gain = price / entry - 1.0
            sell_all = False
            if gain <= -HARD_STOP:
                sell_all = True
            elif slot - pos["slot"] > MAX_HOLD_SLOTS:
                sell_all = True
            elif pos["peak"] >= entry * (1.0 + TRAIL_START) and price <= pos["peak"] * (1.0 - TRAIL_DROP):
                sell_all = True
            elif STALL_SLOTS > 0 and slot - pos["slot"] > STALL_SLOTS and pos["peak"] < entry * (1.0 + STALL_GAIN):
                sell_all = True
            if sell_all:
                # Dribble when a previous full sell was refused for size:
                # a small piece usually fits inside the real reserves.
                frac = pos.get("sell_frac", 1.0)
                qty = avail if frac >= 1.0 else max(1, int(avail * frac))
                self._sell(orders, mint, qty)
                continue
            # Take-profit ladder on the remaining tokens.
            if not pos["tp1"] and gain >= TP1_GAIN:
                qty = int(avail * TP1_FRAC)
                if qty > 0:
                    self._sell(orders, mint, qty)
                    pos["tp1"] = True
            elif pos["tp1"] and not pos["tp2"] and gain >= TP2_GAIN:
                qty = int(avail * TP2_FRAC)
                if qty > 0:
                    self._sell(orders, mint, qty)
                    pos["tp2"] = True
        return orders

    def _entries(self, slot):
        orders = []
        open_now = len(self.positions) + sum(
            1 for p in self.pending.values() if p.get("buy")
        )
        if open_now >= self.max_positions:
            return orders
        if self.cash < MIN_SIZE + 200_000:
            return orders
        candidates = []
        for mint, coin in self.coins.items():
            if coin.complete or coin.entered:
                continue
            if mint in self.positions:
                continue
            if coin.exit_slot >= 0 and slot - coin.exit_slot < 6000:
                continue
            if slot - coin.create_slot > ENTRY_MAX_AGE_SLOTS:
                continue
            if len(coin.trades) < ENTRY_MIN_TRADES:
                continue
            price = coin.last_price
            if price <= 0.0 or coin.p0 <= 0.0:
                continue
            rise = price / coin.p0 - 1.0
            if rise < ENTRY_GAIN or rise > ENTRY_MAX_GAIN:
                continue
            window = list(coin.trades)[-ENTRY_WINDOW:]
            buy_vol = sum(t[3] for t in window if t[2])
            total_vol = sum(t[3] for t in window)
            if total_vol <= 0:
                continue
            if buy_vol / total_vol < ENTRY_BUY_SHARE:
                continue
            if buy_vol < ENTRY_MIN_BUYVOL8:
                continue
            if ENTRY_MIN_DISTINCT8 > 0:
                buyers = {t[4] for t in window if t[2] and t[4]}
                if len(buyers) < ENTRY_MIN_DISTINCT8:
                    continue
            if not window[-1][2]:  # last trade must be a buy
                continue
            # Price still rising: above the mean of the last few trade prices.
            recent = [t[1] for t in window[-5:]]
            if price < sum(recent) / len(recent):
                continue
            candidates.append((rise, mint, coin))
        # Strongest ignition first; deterministic order.
        candidates.sort(key=lambda c: (-c[0], c[1]))
        for _, mint, coin in candidates:
            if len(orders) >= MAX_ENTRIES_PER_BATCH:
                break
            if open_now + len(orders) >= self.max_positions:
                break
            size = self._size_for(coin)
            if size < MIN_SIZE:
                continue
            cid = self.next_id("b")
            orders.append({
                "side": "buy", "client_id": cid,
                "mint": mint, "quote_lamports": str(size),
                "max_slippage_bps": SLIPPAGE_BPS,
            })
            self.sent[cid] = (mint, "buy", size)
            coin.entered = True
            pend = self.pending.setdefault(mint, {"buy": False, "sell_tokens": 0})
            pend["buy"] = True
        return orders

    def _size_for(self, coin):
        # Scale down when the coin's recent realised volatility is high.
        vol = coin.volatility()
        factor = 1.0 / (1.0 + 3.0 * vol)
        if factor < 0.4:
            factor = 0.4
        size = int(BASE_SIZE * factor)
        # Harness cap: one buy per reply per mint is at most 1% of the real
        # quote reserves; stay 10% under it. Also respect the per-mint cap.
        cap = int(coin.real_reserves * 0.009)
        if size > cap:
            size = cap
        if size > MAX_PER_MINT:
            size = MAX_PER_MINT
        if size > self.cash - 200_000:
            size = self.cash - 200_000
        return size

    def prune(self, slot):
        """Drop stale, position-less coins so memory stays bounded."""
        for mint in list(self.coins):
            coin = self.coins[mint]
            if mint in self.positions or coin.entered:
                continue
            if slot - coin.last_slot > PRUNE_AFTER_SLOTS:
                del self.coins[mint]


def main():
    bot = Bot()
    out = sys.stdout
    batches = 0
    for line in sys.stdin:
        if not line.strip():
            continue
        try:
            msg = json.loads(line)
        except ValueError:
            continue
        mtype = msg.get("type")
        if mtype == "hello":
            caps = msg.get("caps") or {}
            bot.max_positions = int(caps.get("max_open_positions", 5))
            bot.latency = int(msg.get("latency_slots", 2))
            continue
        if mtype == "done":
            break
        if mtype != "batch":
            continue
        orders = bot.handle_batch(msg)
        batches += 1
        if batches % 20000 == 0:
            bot.prune(msg["slot"])
        out.write(json.dumps(
            {"type": "reply", "seq": msg["seq"], "orders": orders},
            separators=(",", ":"),
        ) + "\n")
        out.flush()
    return 0


if __name__ == "__main__":
    sys.exit(main())
