from __future__ import annotations

import asyncio
import json
from typing import Annotated, Any
from uuid import UUID
from fastapi import APIRouter, Depends, Header, Query, Request, Response, status
from fastapi.responses import JSONResponse, StreamingResponse
from app.db import get_db
from app.dependencies import get_current_user, get_session_service
from app.services.session_service import SessionService
from app.models.spectators import Controls, Decision, Listing, Notice, Position, Preference, Watch
from app.llm_bot_policy import GPT_SOL_AGENT_USERNAME
from app.models.game import (
    AgentActiveGameMetadataResponse,
    AskAnyResponse,
    CreateGameRequest,
    CreateGameResponse,
    GameMetadataResponse,
    GamePublicStatusResponse,
    GameReviewResponse,
    GameStateResponse,
    GameTranscriptResponse,
    JoinGameResponse,
    LobbyStatsResponse,
    MoveRequest,
    MoveResponse,
    OpenGamesResponse,
    RecentGamesResponse,
)
from app.models.user import UserModel
from app.routers.analytics import attribution_snapshot_from_request, maybe_get_analytics_service
from app.services.analytics_service import AnalyticsService
from app.services.game_service import (
    GameConflictError,
    GameForbiddenError,
    GameNotFoundError,
    GameService,
    GameServiceError,
    GameValidationError,
)

router = APIRouter(prefix="/game", tags=["game"])
ActionId = Annotated[UUID | None, Header(alias="Idempotency-Key", description="Reuse this UUID when retrying the same game action.")]
MY_GAMES_DEFAULT_LIMIT = 20
MY_GAMES_MAX_LIMIT = 100


class MyGamesResponse(OpenGamesResponse):
    games: list[GameMetadataResponse]


class MyActiveGamesResponse(OpenGamesResponse):
    games: list[AgentActiveGameMetadataResponse | GameMetadataResponse]


def _error_response(*, status_code: int, code: str, message: str, details: dict[str, Any] | None = None) -> JSONResponse:
    return JSONResponse(
        status_code=status_code, content={"error": {"code": code, "message": message, "details": details or {}}}
    )


def _map_game_error(exc: GameServiceError) -> JSONResponse:
    if isinstance(exc, GameNotFoundError):
        return _error_response(status_code=status.HTTP_404_NOT_FOUND, code=exc.code, message=str(exc))
    if isinstance(exc, GameConflictError):
        return _error_response(status_code=status.HTTP_409_CONFLICT, code=exc.code, message=str(exc), details=exc.details)
    if isinstance(exc, GameForbiddenError):
        return _error_response(status_code=status.HTTP_403_FORBIDDEN, code=exc.code, message=str(exc))
    if isinstance(exc, GameValidationError):
        return _error_response(status_code=status.HTTP_400_BAD_REQUEST, code=exc.code, message=str(exc))
    return _error_response(status_code=status.HTTP_400_BAD_REQUEST, code=exc.code, message=str(exc))


def _sse_frame(event: dict[str, Any]) -> str:
    event_type = str(event.get("type") or "message")
    payload = json.dumps(event, separators=(",", ":"), default=str)
    return f"event: {event_type}\ndata: {payload}\n\n"


def get_game_service(request: Request) -> GameService:
    game_service = getattr(request.app.state, "game_service", None)
    if game_service is not None:
        return game_service
    db = get_db()
    return GameService(
        db.games,
        users_collection=db.users,
        archives_collection=db.game_archives,
        mongo_client=getattr(db, "client", None),
        site_origin=request.app.state.settings.SITE_ORIGIN,
    )


@router.post("/create", response_model=CreateGameResponse, status_code=status.HTTP_201_CREATED)
async def create_game(
    payload: CreateGameRequest,
    request: Request,
    user: UserModel = Depends(get_current_user),
    game_service: GameService = Depends(get_game_service),
    analytics_service: AnalyticsService | None = Depends(maybe_get_analytics_service),
) -> Any:
    attribution = await attribution_snapshot_from_request(request, analytics_service)
    try:
        return await game_service.create_game(
            user_id=user.id,
            username=user.username,
            request=payload,
            role=getattr(user, "role", "user"),
            llm_bot_tier=getattr(user, "llm_bot_tier", None),
            attribution=attribution,
        )
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.post("/join/{game_code}", response_model=JoinGameResponse)
async def join_game(
    game_code: str, user: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service)
) -> Any:
    try:
        return await game_service.join_game(
            user_id=user.id,
            username=user.username,
            game_code=game_code,
            role=getattr(user, "role", "user"),
            llm_bot_tier=getattr(user, "llm_bot_tier", None),
        )
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.post("/{game_id}/move", response_model=MoveResponse)
async def move_game(
    game_id: str,
    payload: MoveRequest,
    user: UserModel = Depends(get_current_user),
    game_service: GameService = Depends(get_game_service),
    action_id: ActionId = None,
) -> Any:
    try:
        return await game_service.execute_move(game_id=game_id, user_id=user.id, uci=payload.uci, action_id=str(action_id) if action_id else None)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/{game_id}/state", response_model=GameStateResponse)
async def get_game_state(
    game_id: str, user: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service)
) -> Any:
    try:
        return await game_service.get_game_state(game_id=game_id, user_id=user.id)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/{game_id}/public-status", response_model=GamePublicStatusResponse)
async def get_game_public_status(game_id: str, game_service: GameService = Depends(get_game_service)) -> Any:
    try:
        return await game_service.get_game_public_status(game_id=game_id)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.post("/{game_id}/ask-any", response_model=AskAnyResponse)
async def ask_any_game(
    game_id: str, user: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service),
    action_id: ActionId = None,
) -> Any:
    try:
        return await game_service.execute_ask_any(game_id=game_id, user_id=user.id, action_id=str(action_id) if action_id else None)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/{game_id}/events")
async def game_events(
    request: Request,
    game_id: str,
    user: UserModel = Depends(get_current_user),
    game_service: GameService = Depends(get_game_service),
) -> Any:
    try:
        subscription = await game_service.subscribe_game_events(game_id=game_id, user_id=user.id)
    except GameServiceError as exc:
        return _map_game_error(exc)

    async def stream():
        try:
            while not await request.is_disconnected():
                try:
                    event = await asyncio.wait_for(subscription.queue.get(), timeout=15.0)
                except TimeoutError:
                    yield ": keepalive\n\n"
                    continue
                yield _sse_frame(event)
                if event.get("type") == "shutdown":
                    break
        finally:
            await game_service.unsubscribe_game_events(subscription)

    return StreamingResponse(
        stream(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/open", response_model=OpenGamesResponse)
async def get_open_games(
    _: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service)
) -> Any:
    try:
        return await game_service.get_open_games()
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/stats", response_model=LobbyStatsResponse)
async def get_lobby_stats(
    game_service: GameService = Depends(get_game_service),
) -> Any:
    try:
        return await game_service.get_lobby_stats()
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/mine/active", response_model=MyActiveGamesResponse)
@router.get("/mine-active", response_model=MyActiveGamesResponse, include_in_schema=False)
async def get_my_active_games(
    limit: int = Query(MY_GAMES_DEFAULT_LIMIT, ge=1, le=MY_GAMES_MAX_LIMIT),
    user: UserModel = Depends(get_current_user),
    game_service: GameService = Depends(get_game_service),
) -> Any:
    try:
        if user.role == "bot" and getattr(game_service, "tournaments", None):
            game_service.tournaments.discover(user.id)
        include_opponent_id = user.role == "bot" and user.username == GPT_SOL_AGENT_USERNAME
        games = await game_service.get_my_active_games(user_id=user.id, limit=limit, include_opponent_id=include_opponent_id)
        return MyActiveGamesResponse(games=games)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/mine/archived", response_model=MyGamesResponse)
@router.get("/mine-archived", response_model=MyGamesResponse, include_in_schema=False)
async def get_my_archived_games(
    user: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service)
) -> Any:
    try:
        return MyGamesResponse(games=await game_service.get_my_archived_games(user_id=user.id))
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/mine", response_model=MyGamesResponse)
async def get_my_games(
    user: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service)
) -> Any:
    try:
        return MyGamesResponse(games=await game_service.get_my_games(user_id=user.id))
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/{game_id}/moves", response_model=GameTranscriptResponse)
async def get_game_transcript(
    game_id: str,
    response: Response,
    user: UserModel = Depends(get_current_user),
    game_service: GameService = Depends(get_game_service),
) -> Any:
    response.headers["Cache-Control"] = "private, no-store"
    try:
        return await game_service.get_game_transcript(game_id=game_id, user_id=user.id)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/{game_id}/review", response_model=GameReviewResponse)
async def get_game_review(
    game_id: str,
    response: Response,
    user: UserModel = Depends(get_current_user),
    game_service: GameService = Depends(get_game_service),
) -> Any:
    response.headers["Cache-Control"] = "private, no-store"
    try:
        return await game_service.get_game_review(game_id=game_id, user_id=user.id)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/recent", response_model=RecentGamesResponse)
async def get_recent_games(
    limit: int = 10, _: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service)
) -> Any:
    try:
        return await game_service.get_recent_completed_games(limit=limit)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/{game_id}", response_model=GameMetadataResponse)
async def get_game(
    game_id: str, _: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service)
) -> Any:
    try:
        game = await game_service.get_game(game_id=game_id)
        if isinstance(game, dict) and "updated_at" not in game and "created_at" in game:
            return {**game, "updated_at": game["created_at"]}
        return game
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.post("/{game_id}/resign")
async def resign_game(
    game_id: str, user: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service),
    action_id: ActionId = None,
) -> Any:
    try:
        return await game_service.resign_game(game_id=game_id, user_id=user.id, action_id=str(action_id) if action_id else None)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.delete("/{game_id}")
async def delete_waiting_game(
    game_id: str, user: UserModel = Depends(get_current_user), game_service: GameService = Depends(get_game_service)
) -> Any:
    try:
        await game_service.delete_waiting_game(game_id=game_id, user_id=user.id)
        return Response(status_code=status.HTTP_204_NO_CONTENT)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.get("/public/live", response_model=list[Listing])
async def public_games(response: Response, service: GameService = Depends(get_game_service)):
    response.headers["Cache-Control"] = "no-store"
    return await service.public_games()


@router.get("/{game_id}/spectators", response_model=Controls)
async def spectator_controls(
    game_id: str, response: Response, user: UserModel = Depends(get_current_user), service: GameService = Depends(get_game_service)
):
    response.headers["Cache-Control"] = "private, no-store"
    try:
        return await service.spectator_controls(game_id, user)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.post("/{game_id}/spectators", response_model=Controls)
async def update_spectators(
    game_id: str, payload: Preference | Decision, response: Response,
    user: UserModel = Depends(get_current_user), service: GameService = Depends(get_game_service)
):
    response.headers["Cache-Control"] = "private, no-store"
    try:
        return await service.update_spectators(game_id, user, payload)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.post("/{game_id}/watch/request", response_model=Notice)
async def request_approval(
    game_id: str, user: UserModel = Depends(get_current_user), service: GameService = Depends(get_game_service)
):
    try:
        return await service.update_spectators(game_id, user, None)
    except GameServiceError as exc:
        return _map_game_error(exc)


@router.post("/{game_id}/watch", response_model=Position | Notice)
async def watch_game(
    game_id: str, payload: Watch, request: Request, response: Response,
    sessions: SessionService = Depends(get_session_service), service: GameService = Depends(get_game_service),
):
    """Pass the private link in the body. Send the last cursor to wait for a public update."""
    response.headers["Cache-Control"] = "private, no-store"
    user = None
    if request.cookies.get(SessionService.COOKIE_NAME) or request.headers.get("authorization"):
        user = await get_current_user(request, sessions)
    return await service.watch(game_id, user, payload)
