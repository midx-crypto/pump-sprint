// Prove-then-ride pump.fun paper-trading bot for make.fun (agent-fun/replay/v2).
//
// Watches every new bonding curve from its CreateEvent, buys only once the curve has proven
// real demand (real SOL, distinct buyers, small creator buy, no creator sell), banks half at
// +30%, then trails the rest for the completion tail. See strategy.ts for the full design.
//
// The grader runs `node /bot/main.ts` with this directory mounted at /bot. The SDK shim is
// the kit's sdk/ts/makefun-bot.ts, vendored beside it in vendor/.

import { runBot } from './vendor/makefun-bot.ts';
import { createStrategy, DEFAULT_PARAMS } from './strategy.ts';

await runBot(createStrategy(DEFAULT_PARAMS));
