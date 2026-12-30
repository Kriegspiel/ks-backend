# ks-backend

Backend repository for api.kriegspiel.org and the /api surface behind app.kriegspiel.org.

Scope:
- FastAPI application under src/app
- Backend tests under src/tests
- Backend utilities under scripts/

Local development:
python3.15 -m venv .venv
. .venv/bin/activate
pip install -r src/app/requirements-dev.txt
uvicorn app.main:app --app-dir src --reload --port 8000

Test:
./scripts/regression/backend-regression.sh

Python runtime: CPython 3.15.2, pinned in `.python-version`. Keep the OS Python unchanged; production runtime migration uses `ks-deploy python-runtime` (see the platform migration runbook).

Container validation (run from the repository root):

```bash
docker build -f src/app/Dockerfile -t ks-backend:local .
```

The image uses CPython 3.15.2. Supply `MONGO_URI` and runtime secrets through the deployment environment. Root `.env` files are excluded from the build context.

### Retrying a game action

Send an `Idempotency-Key` header containing a UUID on a move, pawn question or resignation. Persist the UUID and command before sending them. If the reply is lost, retry the same request as the same participant. The server returns the originally committed reply, including its clock reading, even after the opponent plays or the game is archived. Reusing the UUID for a different command in that game returns HTTP 409 with code `ACTION_ID_REUSED`. Clients that omit the header can still play. Automatic retries require the header.

## Watching an active game

Spectating starts off in every game. The stricter of the two players’ choices applies, in the order `off`, `approval`, `link`, `public`. Authorized spectators can see the live referee board, even in rated games. Players should only admit people they trust. Their regular state, moves and event endpoints retain the existing hidden-information rules.

Use the game code in the paths below. The web app uses its usual same-origin `/api` prefix.

| Request | Access and response |
| --- | --- |
| `GET /game/public/live` | Lists active games where both players selected Public. |
| `GET /game/{code}/spectators` | Players only. Returns both choices, effective access, the shared link token once created, named requests and current viewers. |
| `POST /game/{code}/spectators` | A player sends `{"mode":"link"}` to set their choice, or `{"request_id":"<uuid>","approve":true}` to approve a viewer. False declines or revokes. |
| `POST /game/{code}/watch/request` | A signed-in, registered viewer requests approval. Both players must approve that request. |
| `POST /game/{code}/watch` | Send a stable per-view UUID in `viewer` and the optional token in `link`. A successful response has status `live`, three boards, referee calls, clocks and a cursor. Other statuses carry no board. |

The app shares `/game/{code}/watch#<token>`. Keep the token out of query strings and logs. Presenting the token cannot bypass Off or Both approve. Reuse the same link throughout the game.

From 1.7.2, a registered viewer approved by both players can keep watching and reconnect without the token in any mode except Off. Returning from Link or Public to Both approve keeps those approvals. Merely watching through a link or the public listing never grants approval. Leaving Both approve cancels incomplete requests. Either player can revoke a named approval at any time. Switching either slider to Off disconnects everyone and clears all approvals for that game.

A live response includes `created_at` and a chronological `moves` list in the review transcript format. Each recorded attempt has its own `ply`, `uci`, `answer` and `replay_fen` with all three perspectives. Pawn enquiries have no coordinates.

From 1.7.8, admitted spectators see rejected Wild 16 attempts immediately, including earlier attempts when joining midgame. A rejection advances the watch cursor and leaves the position and turn unchanged. The opponent receives no update for it. Neither player can access the watch feed while playing. Discard the entire replay when access ends.

Send the last cursor to wait up to six seconds. On `unchanged`, keep the current cursor. On `refresh`, request a fresh snapshot without a cursor. Recheck authorization on every request and clear the displayed game on loss of access. Viewer presence expires after 15 seconds without a watch request.

Bots can send `{"follow_human_spectators":true}` to `POST /bots/profile` to mirror a human opponent’s choices and approvals. The default is false. Independent bots use the same controls as players.
