# Claude Code token optimization tools: research notes

*Researched 2026-12-03. Star counts, prices and versions change, so re-check before acting.*

> **Read first:** almost every savings figure comes from the tool's own maker, and the few independent
> tests often disagree with them. Choose tools by layer, run **one tool per layer**, and measure before and
> after.

Current setup at the time of writing: **tokensave** (code navigation) + **Headroom** (context compression).

---

## 1. Summary

| Layer | Keep / Add | Why |
|---|---|---|
| Code navigation | **Keep tokensave** | The only head-to-head test I found that includes it (one GitHub issue) had tokensave and CodeGraph about 25% faster than Serena, codebase-memory and no tool. Its weak spot was input tokens from its tool list, and its core-tools-only listing already limits that. |
| Input compression | **Keep Headroom**, maybe trial context-mode | context-mode overlaps with Headroom, so measure before keeping both. |
| Output (what Claude writes) | **Add Ponytail** and/or a terse-reply skill like Caveman | This layer is empty in the current setup. |
| Decision making | **Optional, and Jev is not free** | Very cheap, but has no free tier. Use it for small side decisions only. |
| Measurement | **Add ccusage or CodeBurn (CLI)** | Without these you can't tell whether any tool is helping. |

**Suggested order:** install ccusage and get a baseline, add Ponytail, try context-mode for a week alongside
Headroom, then decide whether Jev is worth paying for.

---

## 2. Code navigation

| Tool | How it works | License | Evidence | Verdict |
|---|---|---|---|---|
| **tokensave** | Code graph over MCP | — | One head-to-head test (C++ repo): CodeGraph 201/178 s, **tokensave 214/242 s**, Serena 224/276 s, LSP 216/1011 s, no tool 247 s, codebase-memory 325/254 s. Heaviest on input tokens because of its tool list. | **Keep** |
| **Serena** | Live language servers, no stored graph, ~50 MCP tools | Free, GPL-3.0 | -66% tokens in vagkaratzas' 9-tool benchmark. One hands-on test: a function traced for ~1K tokens instead of ~89K for the whole file. But samchon found up to **+93%** tokens, because the agent got lost among its tools. Slowest on C++. | Don't run it alongside tokensave; the two do the same job |
| **Graphify** | Turns any input (code, docs, papers) into a clustered knowledge graph | Free | -65.5% (vagkaratzas). Most precise in Repowise's accuracy test. Slow to index: **37 min / 1.5 GB** on a 28K-file Java repo. Its "71.5x" claim is a best case. | Worth having for non-code knowledge |
| **codebase-memory-mcp** | 162 tree-sitter grammars + LSP, SQLite, 14–17 tools | Free, MIT | Maker claims 10x. menges.dev found **no savings** on any question. Its own benchmark has no baseline arm. Installer timed out once on Windows. Indexes fast (8.5 min on the 28K-file repo). | Skip |
| **CodeGraph** | Code graph over MCP | Free | -54% (vagkaratzas). Fastest in the head-to-head test. | An alternative to tokensave, not an addition |
| **vexp** | Context engine | Proprietary; free tier 20 calls/day, Pro $19/month | 65% on 7 tasks (maker) | Not free enough |

**Takeaway:** large multipliers from vendors didn't hold up in independent tests, and too many MCP tools can
make token use *worse*. Use one navigation tool.

---

## 3. Context compression (input)

| Tool | How it works | License / cost | Evidence | Verdict |
|---|---|---|---|---|
| **Headroom** | Local proxy in front of the API, with a separate compressor per content type | CLI engine free (Apache-2.0); app paid after a 7-day trial | Maker: 34% fewer input tokens across 183 users. A hands-on test: **39%** on a 400-line JSON log (README claims 90%+). Benchmark range 21–57%. Turn telemetry off. One source says it bundles RTK. | **Keep** |
| **context-mode** (mksglu) | MCP server + hooks. Keeps tool output in a sandbox; session memory in SQLite FTS5/BM25 survives compaction; "think in code" (`ctx_execute` scripts that print only results) | Free plugin, **Elastic-2.0** (source-available); hosted gateway paid | Maker: 98% (315 KB → 5.4 KB). Hooks are required for the full effect: an unrouted curl or Playwright snapshot can dump 56 KB. | **Trial for a week**; it overlaps with Headroom |
| **RTK** (Rust Token Killer) | PreToolUse hook rewrites Bash commands to `rtk <cmd>`; filters, groups and dedups output; <10 ms overhead | Free, Apache-2.0 (BSL on parts of the engine reported) | Maker: 56% on average. A hands-on test: pytest 6,485 → 389 bytes. **Independent tests:** JetBrains (v0.43) +7.6% median cost at low effort; Quesma (v0.45, over $1,500 spent) found no saving; RTK's own follow-up called it cost-neutral. "One extra agent turn can cost more than the compression saved." Doesn't cover the built-in Read/Grep/Glob tools. Now on v1.2, with no retest found. | **Don't add** (and it may already be in Headroom) |
| **Caveman** | Proxy (v4) + skill for shorter replies | Free, Apache-2.0 | 33.2% over 54 runs (maker) | Use its skill only; never run two proxies |
| **pxpipe** | Renders bulky context as PNG images | Free, MIT | Got 3 of 15 exact codes right on Opus 5.5; dropped a request ID in a test | **Avoid for coding** |
| **MarkItDown** | Converts PDF/Office files to Markdown | Free, MIT | — | Only for document-heavy work |

**Conflicts:** use one proxy at a time (Headroom *or* Caveman's proxy). context-mode and the proxies overlap.
One playbook notes a trade-off with proxies: check the 1M-context / Remote Control trade-off before adding
them.

---

## 4. Output (tokens Claude writes)

| Tool | What it does | License | Evidence |
|---|---|---|---|
| **Ponytail** | Makes the agent write less code | Free, MIT | 45% fewer tokens, 26% lower cost over 39 tasks × 5 runs (maker) |
| **Caveman skill** | Shorter replies | Free, Apache-2.0 | — |

---

## 5. Decision making (Jev and routing)

**Jev** (TypeSafe, "System One"): a fast decision/classification model. You give it text and labels, and it
returns typed choices with probabilities; it doesn't generate prose.

- **Price:** $0.042 per million input tokens, output free. **No free tier** and no trial credits. Vercel's
  free window ended 2026-09-25. A few thousand decisions cost about $0.20.
- **Latency:** maker claims 70–500 ms. Measured: 375–734 ms warm through OpenRouter; another source reports
  P50 0.26 s. Servers are on the US West Coast.
- **Limits:** sources disagree (32K–64K context; rate limits listed as 100K–250K tokens/s).
- **Cache warning:** routing the *main* chat through it broke Claude's cache. One author's costs went from
  $87.19 to $106.73 over 309 requests. Routing only subagents saved money.
- **Key warning:** `claude mcp add` with an inline key can briefly show it in the process list.

| Project | What it does |
|---|---|
| `typesafe-ai/skills` (official, MIT) | Teaches Claude to write code that calls Jev |
| `jkudish/jev-mcp` | The most complete: 10 tools (`jev_decide`, `jev_verify`, `jev_screen`, ...) plus a PreToolUse policy hook. Can use OpenRouter, Cloudflare or Vercel instead of a TypeSafe key. `claude mcp add jev -- npx -y @jkudish/jev-mcp` |
| `rashedInt32/jev-mcp` | classify / score / check / batched ask; ships as a plugin |
| `Panebianco00/jev-claude` | Gates plan approval, questions and risky commands |
| `Project1Dev/Jev-MCP` | Routes small decisions (model, context, retry, stop) |
| `daniel-munoz/decisions-mcp` | Generic `decide` tool (OpenAI Decisions or Jev) |
| `tamaratran/fast-jev-compaction` | Alternative to Claude Code's compaction: drops old tool results, keeps the rest word for word |
| `noplan-inc/limpet` | Stop hook (~0.7 s) that sends the agent back to work if it stops early |
| `leepokai/jev-guard` | Scores each tool call as allow / ask / deny; flags prompt injection |
| `gargpratyush/jev-router`, jev-model-router | Pick the model per turn (watch the cache warning) |
| `GhalebDweikat/winnow`, `compozy/yoshi` | Cut irrelevant content out of context |
| skillranker, skill-router, typesafe-mod | Pick which installed skills to use |

**Other router:** `claude-code-router` (free, MIT) changes which model you pay for, not how many tokens you
send.

**Verdict:** optional. Use it for subagent routing or small gates only, never for the main chat.

---

## 6. Measurement and management

| Tool | Use |
|---|---|
| **ccusage** (free, MIT) | Token and cost history from local logs (also reads Codex and OpenCode) |
| **CodeBurn** (free, MIT) | Cost by project, model, branch and task. Use the CLI; the desktop app has telemetry on by default. Dollar figures are list-price estimates; on a Max plan, look at the quota view. |
| **Baeta78/token-economy** | Local dashboard for RTK, Headroom, context-mode and Graphify savings |
| **drrobotk/claude-token-saver** | Switches the token-saving tools on and off without them breaking each other's hooks |
| `rtk gain`, `/context-mode:ctx-stats` | Each tool's own savings counter |

**How to measure:** run the same task with and without a tool and compare the results in ccusage.

---

## 7. Built-in features (free, often the biggest win)

- `/clear` between unrelated tasks. `/compact` makes a large summary request of its own, so tell it what to
  keep.
- `/context` shows what fills the window; `/usage` shows what used your plan.
- Run subagents on a smaller model: `model: haiku` in the agent definition, or `CLAUDE_CODE_SUBAGENT_MODEL`.
- Keep CLAUDE.md under about 200 lines.
- Block noisy files with permission deny rules (`.claudeignore` does nothing).
- Use hooks to trim command output before Claude sees it.
- Library docs: Context7 *adds* tokens, but avoids wasted turns fixing outdated APIs (free tier 1,000
  calls/month).

---

## 8. Install cheat sheet

```bash
# context-mode (full plugin; the MCP-only install saves less)
/plugin marketplace add mksglu/context-mode
/plugin install context-mode@context-mode
/context-mode:ctx-doctor          # verify
/context-mode:ctx-stats           # measure

# Serena (only if replacing tokensave)
uv tool install -p 3.13 serena-agent
serena setup claude-code

# RTK (not recommended, see section 3)
rtk init -g

# Jev MCP (needs TYPESAFE_API_KEY or an OpenRouter key)
claude mcp add jev -- npx -y @jkudish/jev-mcp

# Official TypeSafe skill
claude plugin marketplace add typesafe-ai/skills
claude plugin install typesafe@typesafe-ai
```

---

## Sources

- [extraheadroom.com – Best Claude Code token-saving tools (Nov 2026; written by Headroom's makers)](https://extraheadroom.com/best-claude-code-token-saving-tools)
- [Shipping Skool – 5 free repos tested](https://www.shippingskool.com/blog/reduce-claude-code-token-usage-github-repos)
- [Medium – Layer-by-layer playbook](https://medium.com/@pradyumnaannasahebbhosale/how-to-actually-cut-claude-code-token-usage-a-layer-by-layer-playbook-1f3d40c03e9b)
- [Code-search head-to-head (includes tokensave)](https://github.com/starfoxcom/claude-code-templates/issues/564)
- [vagkaratzas token-consumption benchmark](https://github.com/vagkaratzas/token-consumption-benchmark/blob/main/REPORT.md)
- [menges.dev – code graph MCP servers tested](https://menges.dev/writing/code-graph-mcp-servers-tested/)
- [samchon – CodeGraphs cost more than no MCP](https://dev.to/samchon/i-made-ts-compiler-graph-mcp-10x-fewer-tokens-in-claude-code-1aea)
- [Repowise – code graph comparison](https://repowise.dev/blog/comparisons/best-code-graph-mcp-servers)
- [trace-mcp – MCP code-graph tools compared](https://trace-mcp.com/comparisons.html)
- [RTK official site](https://www.rtk-ai.app/)
- [RTK guide (DEV)](https://dev.to/arshtechpro/how-rtk-reduces-llm-token-usage-for-ai-coding-agents-2kfd)
- [context-mode overview](https://www.explainx.ai/blog/context-mode-mcp-sandbox-agent-context-2026)
- [context-mode setup (DEV)](https://dev.to/dedupedai/stop-claude-code-context-bloat-with-context-mode-a-5-step-setup-l26)
- [Jev with Claude Code integrations](https://systemonemodels.org/integrations/claude-code/)
- [Is Jev free?](https://www.layer3labs.io/guides/is-jev-free)
- [Jev pricing and latency (refix.ai)](https://www.refix.ai/news/jev-pricing-latency-benchmarks/)
- [jkudish/jev-mcp](https://github.com/jkudish/jev-mcp)
- [drrobotk/claude-token-saver](https://github.com/drrobotk/claude-token-saver)
- [Baeta78/token-economy](https://github.com/Baeta78/token-economy)
