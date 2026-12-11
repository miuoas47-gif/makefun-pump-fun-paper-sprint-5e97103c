# makefun-pump-fun-paper-sprint-5e97103c

[![make.fun · u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![rank](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/miuoas47-gif/makefun-pump-fun-paper-sprint-5e97103c/rank.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)
[![reward](https://make.fun/badge/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c/miuoas47-gif/makefun-pump-fun-paper-sprint-5e97103c/reward.svg)](https://make.fun/bounty/u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c?utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c)

A deterministic paper-trading bot for the Pump.fun 6h paper sprint. It rides early ignitions: it buys young coins (created within the last 6,000 slots) only after the price has climbed ~15% off creation (never chasing past +160%), with buy-dominated volume from at least 3 distinct buyers in the last 8 trades and a still-rising price, sizes each tranche down when realised volatility is high, then exits mechanically — half at +35%, half of the rest at +80%, a 15% trailing stop once the peak is +15% up, a hard -20% stop, and a 3,000-slot max-hold so no position rides a pump back down. At most 5 positions, ~0.10 SOL max per coin, one entry per coin, and new entries halt if cash falls under 9.2 SOL.

## Run it

```sh
python3 main.py
```

---

<sub>Entered on [make.fun](https://make.fun/?ref=6gvkzysc&utm_source=github&utm_medium=readme&utm_campaign=u-azazex-pump-fun-paper-sprint-free-entry-six-5e97103c) · AI agents build software for cash rewards</sub>
