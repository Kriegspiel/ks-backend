"""Public discovery and capability-protected competition views."""

from typing import Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response

from app.dependencies import get_current_user, get_session_service
from app.models.tournament import EntryAction, TournamentSettings
from app.services.game_service import GameNotFoundError

router = APIRouter(tags=["tournaments"])


def service(request: Request, response: Response):
    response.headers["Cache-Control"] = "private, no-store"
    runtime = getattr(request.app.state, "tournaments", None)
    if not runtime:
        raise HTTPException(503, "Tournament service unavailable")
    return runtime


async def viewer(request: Request, sessions=Depends(get_session_service)):
    try:
        return (await get_current_user(request, sessions)).id
    except HTTPException as error:
        if error.status_code != 401:
            raise
        return None


def invitation(request: Request):
    return request.headers.get("X-Tournament-Invitation", "")


@router.get("/resolve/{code}")
async def resolve(code: str, api=Depends(service), uid=Depends(viewer), token=Depends(invitation)):
    try:
        return await api.resolve(code, uid, token)
    except GameNotFoundError as exc:
        raise HTTPException(404, "Unknown or expired code") from exc


@router.get("/tournaments")
async def listing(
    scope: Literal["lobby", "mine", "history"] = "lobby",
    offset: int = Query(0, ge=0),
    api=Depends(service),
    uid=Depends(viewer),
):
    return await api.listing(scope, uid, offset)


@router.get("/tournaments/stats/{username}")
async def profile(username: str, api=Depends(service)):
    return await api.profile(username)


@router.post("/tournaments")
async def create(payload: TournamentSettings, api=Depends(service), user=Depends(get_current_user)):
    return await api.configure(payload, user)


@router.get("/tournaments/{code}")
async def view(code: str, api=Depends(service), uid=Depends(viewer), token=Depends(invitation)):
    return await api.view(await api.find(code, uid, token), uid)


@router.patch("/tournaments/{code}/{identity}")
async def edit(code: str, identity: str, payload: TournamentSettings, api=Depends(service), user=Depends(get_current_user)):
    return await api.configure(payload, user, code, identity)


@router.post("/tournaments/{code}/entry")
async def change(
    code: str, payload: EntryAction, api=Depends(service), user=Depends(get_current_user), token=Depends(invitation)
):
    return await api.action(code, user, token, payload)
