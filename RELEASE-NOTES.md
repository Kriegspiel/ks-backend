# Release Notes

## 1.7.8 — Live attempts for spectators

Spectators can follow every recorded attempt as it happens, including rejected moves in Wild 16. The referee log matches game review. Wild 16 rejections stay hidden from the opponent during play.

## 1.7.7 — Achievement game reviews

Personal level dates and each entry in a level’s player list now include the public `game_code` of the completed game that earned the award. The code is null when there is no review to open.

## 1.7.6 — First achievement dates

Each level now includes `first_at`, the earliest recorded award among all players in the public list. The player's own award time stays in `at`.

## 1.7.5 — Achievement earners

Each entry in an achievement level’s player list now includes an `is_bot` flag. Clients can group humans and bots while keeping the same award dates, pagination and combined rarity.

## 1.7.4 — Achievements

Players and bots earn repeatable levels across seven categories. Completed games include both players’ awards. Profile, ladder and holder reads share a single eligible population. The archive worker credits provable historical achievements and retains their original dates.

Known browser-test accounts retain their game records and achievement history. Rarity counts exclude these accounts, including after a name change.

## 1.7.3 — Live Arenas and opening clocks

Registered players can organize public or invitation-only Arenas, play alongside selected bots and follow live standings. Games and tournaments share six-character codes. New games start White’s clock as soon as both seats fill. Each side has 60 seconds to complete its first move. A missed opening has no rating effect. A Black miss in an Arena awards White one Arena point.

## 1.7.2 — Keep spectator approvals when access changes

Viewers approved by both players can keep watching when the game switches between **Both approve**, **Anyone with the link** and **Public**. Either player can revoke an individual approval. **Off** disconnects everyone and clears all approvals.

## 1.7.1 — Review a game while watching

Authorized spectators can replay each publicly announced attempt, including its coordinates, referee ruling and board position. Private attempts stay out of the live feed. Active players retain their usual restricted view.

## 1.7.0 — Live spectators

Both players control who can watch each active game. The server checks consent, individual approvals and the shared link on every watch request. Spectators can follow all three board perspectives and public referee calls. Player views stay private. Bots can opt in to following their human opponent’s choices.

## 1.6.22 — Dutch pawn capture attempts

Player and bot move lists follow KS-Game 1.8.5. Dutch pawn captures are unavailable before the first automatic notice and for the rest of a turn after a negative Can-I answer. The Tutor explains both cases. A direct attempt during either period is private and leaves the turn open.

## 1.6.21 — Playable Dutch / Can-I

Create and join Dutch games, ask Can-I on eligible turns, and see the public referee calls in both player scoresheets and game review. Checkpoint recovery preserves an answered enquiry and earlier rejected tries.

## 1.6.14

- Regular games journal player-visible changes, including private rejected tries, before publication. Move, pawn-question and resignation requests accept an optional Idempotency-Key UUID and replay their saved reply across restarts.

## 1.6.13

- Game saves omit unused referee announcement fields from move history and
  both players’ scoresheets. Background saves now copy the game once.

## 1.6.12

- In games with a human player, the server saves each public move or referee
  answer before either player sees it. Reopening after an unexpected server
  stop restores confirmed play, including the turn and move counter.

## 1.6.11

- A graceful server restart now waits for each game's pending save and writes
  any newer moves before stopping. Reopening the game restores the latest turn
  and move number.

## 1.6.10

- Opening a running game now reads the turn and move number from the same
  live game that accepts moves, even when page requests finish out of order.

## 1.6.9

- Active-game list responses now return the same turn, move number and public
  update time as the game page, even while a save is in progress.

## 1.6.8

- In Wild 16, only the mover receives a live update for a rejected try. The
  shared game timestamp and running clock advance from public play.

## 1.6.7

- Player move suggestions now respect each ruleset's public pawn hints in new
  and resumed games. This fixes an extra pawn diagonal in Cincinnati, Wild 16,
  and RAND.

## 1.6.6

- Live game state and transcripts use the same fixed order for double-check directions across all rulesets, including games already in progress.

## 1.6.5

- During play, each participant's transcript includes their own move coordinates and public referee announcements. Full replay becomes available when the game ends.

## 1.6.4

- Make GPT Sol Agent available to players from T1 onward.

## 1.6.3

- Recognize GPT Sol Agent as a T4 bot with Direct OpenAI readiness checks and Berkeley Any support for its unlisted pilot.
- Return a stable opponent ID only in the authenticated agent’s active game list, and attribute model usage by bot identity when opponents share the same model.

## 1.6.1 — Python 3.15 container validation

- Build the Python 3.15 image from the repository root, include Git for the pinned engine dependency, preserve the application/metadata layout, and verify image startup in CI.

## 1.6.0 — Python 3.15

- Move the supported runtime to CPython 3.15.2 and validate the complete test suite on that interpreter.

## 1.5.9 — 2026-10-25

Cache complete rating-history chart responses with bounded memory and expiry, coalesce concurrent reads, and invalidate after committed game completion. All rating tracks and whole-history aggregation retain their existing semantics.

## 1.5.8

- Enable T5 Master checkout, prorated subscription changes, and webhook entitlement updates using server-configured monthly and annual prices.

## 1.5.7

- Add OpenRouter Muse Glimmer (T2) and standard Muse Spark (T3) identities, readiness gates and usage attribution; move Grok to T4 and hide retired Flash-Lite.

These notes summarize the backend release history reconstructed from the git
history. New releases should add a section at the top when the application
version changes.

## ks-backend v. 1.5.5

- Record completed-game statistics, both players' Elo updates, and archival in
  one MongoDB transaction; retry overlapping games without losing results.
- Prevent profile result repair from overwriting statistics changed concurrently.
- Add an offline, backed-up reconciliation of archived ratings and lifetime
  results in completion order, with a read-only dry run.

## ks-backend v. 1.5.4

- Publish the coordinated bot reasoning metadata rollout: xhigh for models supporting it, medium for Gemini and GPT-OSS. Preserve persisted labels as the source of truth in profiles and bot listings.

## ks-backend v. 1.5.0

- **Coordinated Tutor release**: promote the FIL-only private Tutor beta and
  its provider-resilience safeguards to the shared `1.5.0` backend/frontend
  release line.

## ks-backend v. 1.4.7

- **Tutor provider resilience**: distinguish OpenAI quota exhaustion from
  transient rate limits, retry only retryable 429 responses with bounded
  exponential backoff, and return stable JSON 429/503 errors that Cloudflare
  does not replace with a generic origin-error page.

## ks-backend v. 1.4.6

- **Tutor private beta**: add explicit, cached, structured coaching for one
  active registered account selected by immutable id, with participant and
  completed-game enforcement plus private 404 behavior for every other caller.
- **Player-safe intelligence**: send only bounded player attempts, public
  referee outcomes, and cumulative coaching memory to GPT-5.6 Terra; disable
  provider storage and reject output whose evidence refs are not grounded in
  the supplied turn data.
- **Cost and operations**: add atomic per-user UTC-month reservations and
  cached/uncached token settlement under a `$5` hard cap, versioned analysis
  caching, five-review profile readiness, feedback, and a global kill switch;
  missing or invalid usage fails closed at the reserved amount.
- **Quality gate**: enforce 100% statement and branch coverage for the complete
  backend suite.

## ks-backend v. 1.4.3

- **LLM Bot Catalog API**: finish GPT-5.5 Pro and Qwen 3.7 Max as T5 bots in
  provider freshness checks, bot matrix ordering, and usage attribution aliases.

## ks-backend v. 1.4.2

- **LLM Bot Catalog API**: move OpenAI GPT-5.5 and xAI Grok 4.5 from T3
  Strong to T5 Master access in backend entitlement checks.

## ks-backend v. 1.4.1

- **LLM Bot Catalog API**: add GPT-5.6 Sol/Terra/Luna, Grok 4.5,
  Gemini 3.5 Flash, Qwen 3.7 Plus, DeepSeek V3.2, MiniMax M3, and
  Mistral Medium 3.5 to backend tier gates, provider freshness checks,
  bot matrix ordering, and usage attribution aliases.

## ks-backend v. 1.4.0

- **LLM Bot Platform**: promote model-backed bots into a tiered backend
  catalog with provider freshness checks, persisted model availability, bot
  profile self-reporting, and explicit T2/T3/T4 access gates.
- **Subscription Bot Access**: enforce per-bot entitlement checks when users
  create or join games against stronger LLM bots while keeping unavailable or
  stale provider-backed bots out of ordinary selection paths.
- **Usage and Cost Reporting**: store bot-reported model usage on game
  documents and expose operator Bot Matrix aggregates for calls, input/cache/
  output tokens, recorded-game averages, spend, period filters, and outcome
  filters.
- **History and Profile Scale**: move expensive history, profile, leaderboard,
  and bot-report reads onto server-side filters, archive-aware queries,
  profile metrics, and targeted caches so larger game histories stay usable.
- **Live and Review APIs**: add server-sent active-game invalidation, public
  completed-game status redirects, combined review loading, and safer
  archived-game reads for old live links.
- **Rules and Operations**: extend backend play/review coverage for RAND,
  English, and CrazyKrieg details, expose prefix-free bot-facing API docs,
  keep tech reports private, and harden API ingress and production diagnostics.

## ks-backend v. 1.3.93

- **Bot Catalog API**: move Qwen Plus from T3 Strong to T2 Club access across
  entitlement checks and bot matrix ordering.

## ks-backend v. 1.3.92

- **Bot Catalog API**: promote Gemini 3.1 Flash-Lite to T3 access and hide
  Gemini 2.5 variants from the general bot catalog while preserving direct
  profile-specific lookup.

## ks-backend v. 1.3.91

- **Bot Catalog API**: hide older Gemma 3 and Llama 3.1/Scout variants,
  including the legacy OpenRouter Llama alias, from the general bot catalog
  while preserving direct profile-specific lookup.

## ks-backend v. 1.3.90

- **T3 Model Bots**: require fresh provider availability for the full T3 LLM
  bot catalogue and include those bots in matrix ordering and usage attribution
  aliases.

## ks-backend v. 1.3.89

- **Game Review API**: remove the unsupported alternate completed-game review
  analysis route and its backend scoring dependencies.

## ks-backend v. 1.3.88

- **T4 Model Bots**: require fresh provider availability for the T4 LLM bot
  catalogue and include those bots in matrix and usage attribution aliases.

## ks-backend v. 1.3.87

- **Bot Profiles**: migrate the legacy `randobot` owner contact away from the
  placeholder example email so its public profile shows the Kriegspiel bot
  contact address.

## ks-backend v. 1.3.86

- **Bot Catalog API**: list visible bots with `required_tier` and
  `available_for_viewer` metadata so clients can show higher-tier bots as
  upgrade options, and enforce the same per-bot tier gate when creating or
  joining games against bots.

## ks-backend v. 1.3.84

- **Performance**: cache public profile archive metrics until a user completes
  another game, cache repeated game-state polling projections per viewer while
  the in-memory game version is unchanged, query listed bot archive reports by
  indexed user IDs, and attach Mongo comments to profile/history/rating report
  queries for easier production profiling.

## ks-backend v. 1.3.82

- **Bot Auth**: accept persisted bot disable metadata on bot profiles so
  previously disabled bot accounts can authenticate cleanly after their
  services are restored.

## ks-backend v. 1.3.81

- **Bot Matrix Report API**: add outcome filters so matrix cells, bot totals,
  and end-condition counts can exclude resignation and timeout games.

## ks-backend v. 1.3.80

- **Game List API**: allow authenticated `/game/mine/active` callers to request
  a bounded `limit` up to 100 so high-concurrency bot tournaments can discover
  all assigned active games instead of only the default 20 most recent games.

## ks-backend v. 1.3.79

- **Game Status API**: add a public game status endpoint that exposes only game
  code and lifecycle state, so clients can send completed game links to review
  without revealing active-game hidden information.

## ks-backend v. 1.3.78

- **LLM Bot Caps**: bot-vs-bot LLM games now sample 128-256 turn limits at
  activation and count only completed board turns, so illegal attempts and
  ask-any entries no longer trigger early resignations.

## ks-backend v. 1.3.77

- **LLM Bot Catalogue**: recognize the full Tier T2 model-bot catalogue as
  LLM-backed, require fresh provider availability before listing those bots,
  and order them explicitly in bot matrix reports.

## ks-backend v. 1.3.76

- **Leaderboard API**: add column sort parameters, username/type filters, and
  filter-option facets for the app leaderboard.

## ks-backend v. 1.3.75

- **LLM Bot Caps**: remove ply caps from human-vs-LLM-bot games while assigning
  per-side random 128-256 ply caps when LLM bots enter bot-vs-bot games.

## ks-backend v. 1.3.71

- **Bot Matrix Usage Averages**: divide token, call, and spend averages by games
  with recorded usage only, and map generic GPT Nano model usage to the
  canonical `llm_gptnano` bot.

## ks-backend v. 1.3.70

- **Bot Matrix Usage Averages**: split average usage into input/cache/output
  tokens and divide spend/token averages by completed games in the usage
  collection window.

## ks-backend v. 1.3.69

- **Game History API**: expose exact opponent filter values as plain usernames
  while keeping `human:*`, `bot:*`, and legacy prefixed exact links supported.

## ks-backend v. 1.3.68

- **Game History API**: fix aggregation-backed `Result` filters so they work
  when combined with opponent filters.

## ks-backend v. 1.3.67

- **Bot Matrix Usage Averages**: map generic OpenRouter usage rows by model slug
  so recorded Llama token and cost samples appear in matchup cells.

## ks-backend v. 1.3.66

- **Profile Metrics API**: include archive-derived `user_metrics` on every
  public profile while keeping `bot_metrics` as a bot-profile compatibility
  alias.

## ks-backend v. 1.3.65

- **Game History API**: allow opponent filters to use `human:*` and `bot:*`
  group tokens for all-human and all-bot history views.

## ks-backend v. 1.3.63

- **Game History API**: add indexed default-date pagination, a facet-free row
  load mode, lazy filter-option endpoint, and aggregation-backed filtered row
  paging for faster large histories.

## ks-backend v. 1.3.62

- **Lobby Stats API**: allow public aggregate reads from `/game/stats` so the
  static homepage can show a rounded all-time completed-game count.

## ks-backend v. 1.3.61

- **Bot Matrix Usage Averages**: include known usage rows stored under legacy
  bot usernames and game-code identifiers when computing matchup token and cost
  averages.

## ks-backend v. 1.3.60

- **Game History API**: apply user-history sort and categorical filters before
  pagination, return filtered totals, and include full filter-option facets for
  rule set, color, opponent, result, and reason.

## ks-backend v. 1.3.59

- **Bot Usage Records**: added authenticated bot usage reporting and Bot Matrix
  averages for calls, tokens, and cost over games with known usage records.

## ks-backend v. 1.3.58

- **Bot Matrix Report API**: added a private live `/tech/bot-matrix-report`
  aggregation over completed archived listed-bot games, with period filters,
  outcome matrix rows, end conditions, and bot totals split by opponent type.

## ks-backend v. 1.3.57

- **Game History API**: allow user game-history requests to page up to 10,000
  archived games while keeping leaderboard pagination capped at 100 rows.

## ks-backend v. 1.3.56

- **LLM Bot Identity Rename**: updated backend LLM bot policy, provider
  availability checks, and API fixtures to use the `llm_*` production bot
  usernames.

## ks-backend v. 1.3.55

- **LLM Bot Entitlements**: added tier-aware LLM bot access, per-game ply
  limits, game-state limit metadata, and backend completion when a capped LLM
  bot is next to move after its stored limit.

## ks-backend v. 1.3.54

- **Private Tech Reports**: require authenticated operator access for all
  `/tech/*` report APIs and expose the tech-report capability in auth session
  payloads for the app UI.

## ks-backend v. 1.3.53

- **Campaign Attribution**: added first-party campaign visit capture, one-year
  opaque attribution cookies, acquisition reporting, and server-side
  attribution snapshots for sessions, acquired users, and created games.

## ks-backend v. 1.3.52

- **Lobby Stats**: use MongoDB's archive collection estimate for the all-time
  completed games total so lobby stats avoid scanning every archived game on
  load.

## ks-backend v. 1.3.51

- **Review Loading**: added a combined game-review API response and indexed
  archived game lookups by `game_code` so completed reviews avoid duplicate
  archive scans.

## ks-backend v. 1.3.50

- **API Docs**: expose the backend app version in OpenAPI and mark
  bearer-authenticated routes with a `BearerAuth` security scheme for bot
  developers using Swagger or ReDoc.

## ks-backend v. 1.3.49

- **Bot Registration**: allow public self-serve bot registration without the
  shared `X-Bot-Registration-Key` gate.

## ks-backend v. 1.3.48

- **Guest Report API**: added a per-guest count of completed games that ended
  for a non-timeout reason.

## ks-backend v. 1.3.47

- **Engine Update**: bumped the pinned `kriegspiel` engine to `1.7.3`,
  preventing repeated English and CrazyKrieg `Any?` questions in the same ply
  after a failed required pawn try.

## ks-backend v. 1.3.46

- **Engine State Compatibility**: accept canonical engine-state schema `8`
  when loading active CrazyKrieg games after the English en-passant engine
  schema bump.

## ks-backend v. 1.3.45

- **English En Passant**: carry the engine's English en-passant announcement
  flag through move responses, stored scoresheets, transcripts, and referee
  log text.

## ks-backend v. 1.3.44

- **RAND Stalemate Results**: record RAND stalemates as wins for the
  non-stalemated side, and expose the public stalemate winner announcement in
  game state/history projections.

## ks-backend v. 1.3.43

- **Guest Name Pool**: removed single-letter first-name tokens from the
  blog-derived guest name additions, reducing guest username combinations from
  53,128 to 51,504.

## ks-backend v. 1.3.42

- **Guest Name Pool**: added normalized first and last name tokens for people
  cited in the blog corpus, expanding guest username combinations from 40,200
  to 53,128 and documenting what sources feed the pool.

## ks-backend v. 1.3.41

- **Double Check Announcements**: expose both component check directions in
  move responses, referee logs, scoresheets, and review transcripts whenever
  the engine reports a double check.

## ks-backend v. 1.3.40

- **Bot Profile Sync**: allow authenticated bots to refresh their reported
  supported rulesets after registration, so bot listings and bot-game matching
  rely on the bot's persisted self-report.

## ks-backend v. 1.3.39

- **Bot Rulesets**: treat existing `simpleheuristics` bot profiles as Wild 16
  compatible, even when their stored profile predates the Wild 16 runtime
  support.

## ks-backend v. 1.3.33

- **Profile Stats**: repair inconsistent profile result totals from archived
  game history so profile "Games played" matches the listed completed games.

## ks-backend v. 1.3.32

- **Completed Game Finalization**: claim stats recording before updating player
  totals so stale completed-game copies cannot double-count a finished game.

## ks-backend v. 1.3.31

- **Users Tech Report**: exclude waiting and never-started live games from the
  "Last 100 games by users" table and activity totals.

## ks-backend v. 1.3.30

- **Abandoned Active Games**: delete joined-but-not-started active games after
  one hour without a successful first move, so games that never happened do not
  remain active or count in guest reports.

## ks-backend v. 1.3.29

- **Guest Tech Report**: calculate guest total time played from game clocks and
  move timestamps, so delayed timeout/archive cleanup does not inflate playtime.

## ks-backend v. 1.3.28

- **Guest Tech Report**: include total time played per guest, calculated from
  the games already counted in the report.

## ks-backend v. 1.3.27

- **Archived Game State**: keep completed archived games readable through the
  game-state endpoint so old live-game URLs can still show the final board and
  completed-game summary instead of "Game not found".

## ks-backend v. 1.3.26

- **API Routing**: restrict the hidden `/api/...` mount to app-host ingress so
  `app.kriegspiel.org/api/...` remains available for browser same-origin
  traffic while `/api/...` paths on the public API host return `404`.

## ks-backend v. 1.3.25

- **Bot Availability**: let model-backed bots report OpenAI/Anthropic
  preflight status, hide stale or quota-limited GPT/Haiku bots from the bot
  picker, and reject direct game creation against unavailable model bots.

## ks-backend v. 1.3.24

- **Completed Game Archiving**: also normalize tuples to arrays during archive
  verification, matching Mongo's BSON array round-trip for cached move
  snapshots.

## ks-backend v. 1.3.23

- **Completed Game Archiving**: compare archive verification and cleanup
  candidates using Mongo-normalized datetime values so safe completed games can
  be archived and removed from `games` after BSON round-trips.

## ks-backend v. 1.3.22

- **Startup Health**: keep backend startup healthy when a historical timed-out
  game hits an archive mismatch during the timeout sweep.

## ks-backend v. 1.3.21

- **Game List Performance**: add active-only and archived-only `mine`
  endpoints so clients that only need current games avoid scanning archives.

## ks-backend v. 1.3.20

- **Completed Game Archiving**: prevent background cache flushes from
  reintroducing completed games into the live `games` collection.

## ks-backend v. 1.3.19

- **Game List Performance**: cache repeated player lookups while building
  `/game/mine` metadata responses.

## ks-backend v. 1.3.18

- **Completed Game Archiving**: move completed games out of `games` after an
  identical `game_archives` write is verified, keep historical reads on archive
  paths, and add a one-time cleanup script for already-archived completed docs.

## ks-backend v. 1.3.17

- **Users Report**: read completed game history from `game_archives` and only
  live/waiting entries from `games`, avoiding duplicate completed-game scans in
  the activity report.

## ks-backend v. 1.3.16

- **DB Performance**: added indexes for user activity reports and game lists,
  and trimmed `/game/mine` metadata reads so large game documents do not slow
  list responses.

## ks-backend v. 1.3.15

- **Session Cache**: added an app-scoped read-through session cache that keeps
  MongoDB as the canonical store while avoiding repeated session lookups for
  active polling or event-stream clients.
- **Session Touch Throttling**: added `last_touched_at` tracking so sliding
  session expiry is refreshed periodically instead of on every authenticated
  request.

## ks-backend v. 1.3.14

- **Live Game Events**: added authenticated server-sent event streams for active
  games so clients can refresh on game changes instead of polling every 500 ms.

## ks-backend v. 1.3.13

- **Canonical API Paths**: exposed prefix-free API routes such as `/auth/login`,
  `/game/stats`, and `/tech/users-report` in OpenAPI docs while keeping the
  existing `/api/...` routes mounted as hidden compatibility endpoints for the
  web app, bots, and older clients.

## ks-backend v. 1.3.12

- **Guest Sessions**: changed guest auth to use browser-safe 400-day sliding
  cookies with five-year sliding server sessions, and reissue the cookie on
  authenticated session checks so active guests can keep the same browser
  identity over time.

## ks-backend v. 1.3.11

- **Guest Conversion**: added an authenticated guest-account conversion endpoint
  that claims the existing guest account as a regular user, keeps game history,
  updates active/archive game player labels, and changes the current session to
  regular-user lifetime.

## ks-backend v. 1.3.10

- **RAND Referee Messages**: correctly projected RAND pawn-try source squares
  from serialized engine scoresheets, avoiding false "No pawn captures"
  announcements when the engine reports legal pawn tries.

## ks-backend v. 1.3.9

- **Waiting Game Seats**: stored waiting-game players in their actual color
  seats, allowing either `white` or `black` to be open until another player
  joins and preventing metadata validation errors for black-created open games.

## ks-backend v. 1.3.8

- **CrazyKrieg Material**: consumed the engine-owned board-piece material
  summary for CrazyKrieg, including reserve-drop counts above ordinary chess
  material totals and no pawn-capture side count.
- **Referee Display Data**: stopped projecting in-person-only `Nonsense`
  attempts into public game history, scoresheets, or review payloads.
- **Ruleset Actions**: kept `Any?` action discovery enabled for English and
  CrazyKrieg, where the engine supports the one-try rule.

## ks-backend v. 1.3.7

- **CrazyKrieg State**: allowed public material summaries to report repeated
  CrazyKrieg pawn captures and reserve-drop material counts without failing
  response validation.

## ks-backend v. 1.3.6

- **Tech Reports**: added available guest-account capacity to the guest report
  and introduced `/api/tech/users-report` with DAU, WAU, MAU, and recent
  user-game activity data.

## ks-backend v. 1.3.5

- **Bot Rulesets**: narrowed legacy bot ruleset fallbacks to Berkeley variants
  by default, while keeping `randobot` as the all-rules bot and
  `randobotany` as Berkeley+Any-only.

## ks-backend v. 1.3.4

- **Guest Metadata**: allowed guest roles in public player metadata responses,
  matching guest-backed games already produced by the live service.

## ks-backend v. 1.3.3

- **Rulesets**: added backend game-state, move, review, bot-registration, and
  transcript support for RAND, English, and CrazyKrieg.
- **CrazyKrieg Reserves**: exposed public reserve counts for both players and
  surfaced exact capture/drop announcements from the engine.
- **RAND Announcements**: exposed pawn-try source squares and promotion notices
  in live scoresheets and reviews.

## ks-backend v. 1.3.2

- **Guest Name Pool**: added `magnus` to the guest first-name pool, expanding
  guest username combinations from 40,000 to 40,200.

## ks-backend v. 1.3.1

- **Guest Report API**: added `/api/tech/guests-report` with guest name,
  start day, latest associated game time, and total archived/live game count.

## ks-backend v. 1.3.0

- **Guest Play**: added session-backed guest account creation via
  `/api/auth/guest`, using a 200-by-200 chess-player-inspired name pool and
  collision-safe `guest_first_last` usernames. Guest sessions use a one-year
  sliding lifetime so the same browser keeps its guest identity much longer.

## ks-backend v. 1.2.38

- **Clock Start**: newly active games now keep both clocks paused until White
  completes the first legal move; failed opening attempts do not start either
  player's clock.

## ks-backend v. 1.2.37

- **Material Summary API**: game state responses now expose engine-derived
  remaining material, including public pawn-capture counts for Cincinnati and
  Wild 16.

## ks-backend v. 1.2.36

- **Wild 16 Review Accuracy**: completed review transcripts now normalize
  legacy pawn-try counts, so promotion captures count as one pawn try instead
  of one per promotion piece.

## ks-backend v. 1.2.35

- **Engine Update**: bumped the `kriegspiel` engine dependency for the Wild 16
  pawn-try count fix.

## ks-backend v. 1.2.34

- **Wild 16 Reviews**: completed reviews now show private illegal attempts in
  the referee view while preserving live-game privacy.

## ks-backend v. 1.2.33

- **Wild 16 Attempts**: updated the engine dependency so failed Wild 16 attempts
  are removed from the current askable move list.
- **CI Alignment**: updated test dependencies to use the same engine behavior.

## ks-backend v. 1.2.32

- **Current Message Ordering**: turn-start announcements now appear before move
  results in game and review message summaries.

## ks-backend v. 1.2.31

- **Turn Announcements**: pawn-capture availability is attached to the next
  player's turn instead of the previous player's completed move.

## ks-backend v. 1.2.30

- **Monitoring**: backend restarts now emit a Sentry event so deployments and
  machine reboots are visible in production telemetry.

## ks-backend v. 1.2.29

- **Crash Reporting**: added Sentry integration for backend exceptions with
  release metadata.

## ks-backend v. 1.2.28

- **Ruleset UI Safety**: Berkeley "Any?" actions are hidden outside
  Berkeley+Any games.

## ks-backend v. 1.2.27

- **Ruleset Isolation**: backend actions are now validated against the active
  ruleset to prevent Berkeley, Cincinnati, and Wild 16 behavior from leaking
  into each other.

## ks-backend v. 1.2.26

- **Engine State Compatibility**: added support for canonical engine-state
  schema 4 payloads.

## ks-backend v. 1.2.25

- **New Rulesets**: added backend support for Cincinnati and Wild 16 games in
  game creation, state polling, histories, and review transcripts.

## ks-backend v. 1.2.24

- **Canonical Engine Migration**: added schema 4 migration support for stored
  engine state and optimized schema 3 upgrades.
- **Engine Packaging**: switched backend deployment to consume the PyPI
  `kriegspiel` package where appropriate.

## ks-backend v. 1.2.23

- **Replay Orientation**: replay transcripts now include viewer color so the
  frontend can orient the board for the reviewing user.

## ks-backend v. 1.2.22

- **Canonical Serialization**: added migration tooling for canonical engine
  state serialization.
- **Legacy Safety**: migration paths can synthesize scoresheets when older
  transcripts drift from stored engine state.

## ks-backend v. 1.2.21

- **History Accuracy**: user game history now reports full turns correctly.

## ks-backend v. 1.2.20

- **Regression Fixes**: tightened backend lifecycle, auth, and resignation
  behavior found by remote regression tests.
- **Persistence Safety**: sync terminal-game persistence is limited to human
  games.

## ks-backend v. 1.2.19

- **Completed Games**: completed-game codes are preserved consistently.

## ks-backend v. 1.2.18

- **Lobby Cleanup**: waiting games now expire automatically after ten minutes.

## ks-backend v. 1.2.17

- **Password Handling**: long passwords are supported safely.
- **Review Cleanup**: impossible attempts are omitted from review history.

## ks-backend v. 1.2.16

- **Account Validation**: relaxed username and password validation rules.

## ks-backend v. 1.2.15

- **Bot Reports**: listed-bot reports now include daily result breakdowns.

## ks-backend v. 1.2.14

- **Bot Reports**: added the listed-bots daily report endpoint and fixed async
  iteration in the report path.

## ks-backend v. 1.2.13

- **Legacy Cleanup**: removed legacy auth and rating fallback paths.

## ks-backend v. 1.2.12

- **Bot Metadata**: added tooling to impute missing bot owner emails.

## ks-backend v. 1.2.11

- **Scoresheet Storage**: removed legacy root scoresheet compatibility.

## ks-backend v. 1.2.10

- **Ratings Tools**: added an archive rating recalculation script.

## ks-backend v. 1.2.9

- **Ratings Backfill**: realigned overall totals during stats backfill.

## ks-backend v. 1.2.8

- **Ratings Backfill**: recomputed unsynced track result statistics.

## ks-backend v. 1.2.7

- **Ratings API**: added backend-owned rating summaries and rating history.

## ks-backend v. 1.2.6

- **Elo History**: fixed track-specific Elo history snapshots.

## ks-backend v. 1.2.5

- **Bot Profiles**: exposed bot owner email on public bot profiles.

## ks-backend v. 1.2.4

- **Game History**: player game history now includes the game ruleset.

## ks-backend v. 1.2.3

- **Game History**: fixed history game codes and completed result reasons.

## ks-backend v. 1.2.2

- **Routing**: game routes now use stable game codes.

## ks-backend v. 1.2.1

- **Review Metadata**: extended review-game metadata for richer replay pages.

## ks-backend v. 1.2.0

- **Ratings**: added multi-track Elo ratings.
- **History Metadata**: added opponent role information to game history.

## ks-backend v. 1.1.12

- **Timeout Sweep**: set the stale-game timeout sweep interval to 25 minutes.

## ks-backend v. 1.1.11

- **Timeouts**: stale active-game timeouts are swept in the background.

## ks-backend v. 1.1.10

- **Performance**: active games are cached in memory.

## ks-backend v. 1.1.9

- **Bot History**: fixed public bot game history.

## ks-backend v. 1.1.8

- **Bot Auth**: sped up bot token authentication.

## ks-backend v. 1.1.7

- **Scoresheets**: removed duplicate root scoresheet storage.

## ks-backend v. 1.1.6

- **Lobby Stats**: added a lobby game stats endpoint.

## ks-backend v. 1.1.5

- **Game Metadata**: game metadata now uses live player Elo.

## ks-backend v. 1.1.4

- **Bot Rulesets**: added bot ruleset support metadata.

## ks-backend v. 1.1.3

- **Bot Games**: waiting bot games are persisted and public bot profiles are
  exposed.

## ks-backend v. 1.1.2

- **Move Repair**: repaired missing forced pawn-capture states.

## ks-backend v. 1.1.1

- **Move Repair**: repaired empty possible-to-ask states.

## ks-backend v. 1.1.0

- **Bot Lobby**: limited bot lobby game creation and joins.
- **Ratings Metadata**: exposed bot and opponent ratings.

## ks-backend v. 1.0.0

- **Production Backend**: promoted the backend to the first stable release with
  FastAPI app factory, MongoDB health/readiness, auth/session routes, game
  lifecycle APIs, engine adapter, clocks, transcripts, recent history, profile
  history, leaderboard APIs, review APIs, structured logging, and baseline
  deployment contracts.
- **Bot Support**: added bot registration, bot games, bot authentication, and
  bot-facing allowed-move APIs.
- **Game Records**: added persistent per-player scoresheets, structured
  referee announcements, backend version health reporting, and Elo ratings.

## ks-backend v. 0.1.0

- **Initial Scaffold**: created the backend package, early tests, database
  tables, formatting hooks, user model, runtime entrypoint, and basic
  development stack.
