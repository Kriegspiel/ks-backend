"""Per-game consent is durable. Viewer presence belongs only to the running game."""

import asyncio
from dataclasses import dataclass, field
from secrets import compare_digest, token_urlsafe
from time import monotonic
from uuid import uuid4

from fastapi import HTTPException

from app.models.spectators import MODES, Controls, Decision, Listing, Preference, Watch
from app.models.user import UserModel

WAIT_SECONDS = 6
PRESENCE_SECONDS = 15


def listing(game):
    return Listing(
        game_code=game["game_code"],
        rule_variant=game["rule_variant"],
        white=game["white"]["username"],
        black=game["black"]["username"],
    )


def effective(policy):
    return min(policy.get("white", "off"), policy.get("black", "off"), key=MODES.index)


def _approved(decision):
    return decision["white"] and decision["black"]


def access(policy, user_id, linked):
    mode = effective(policy)
    if mode == "off":
        return "off"
    decision = policy["requests"].get(user_id)
    if decision and _approved(decision):
        return "live"
    if mode == "approval":
        return "pending" if decision else "approval"
    if mode == "public" or (mode == "link" and linked):
        return "live"
    return mode


def change_policy(policy, color, change: Preference | Decision | None, user: UserModel, follows=False):
    # Called with a detached copy while holding the same lock as moves and completion.
    if change is None:
        if color or user.role != "user" or effective(policy) != "approval":
            raise HTTPException(403, "Only registered spectators can request approval in approval mode.")
        policy["requests"].setdefault(
            user.id,
            {
                "request_id": str(uuid4()),
                "username": user.username,
                "white": False,
                "black": False,
            },
        )
        return
    if not color:
        raise HTTPException(403, "Only the players can manage spectators.")
    other = "black" if color == "white" else "white"
    if isinstance(change, Preference):
        if not policy:
            policy.update(white="off", black="off", link=token_urlsafe(32), requests={})
        policy[color] = change.mode
        if follows:
            policy[other] = change.mode
        mode = effective(policy)
        if mode == "off":
            policy["requests"].clear()
        elif mode != "approval":
            # A wider audience ends pending requests, but both players' approvals still apply.
            policy["requests"] = {key: item for key, item in policy["requests"].items() if _approved(item)}
        return
    for key, item in policy.get("requests", {}).items():
        if item["request_id"] == str(change.request_id):
            if change.approve:
                item[color] = True
                if follows:
                    item[other] = True
            else:
                del policy["requests"][key]
            return
    raise HTTPException(409, "This spectator request is no longer active.")


@dataclass
class Audience:
    changed: asyncio.Event = field(default_factory=asyncio.Event)
    # A short lease survives a long-poll reconnect, but not a closed tab.
    viewers: dict = field(default_factory=dict)

    # Built on demand after admission. Share the replay between viewers and
    # long polls without retaining the engine or either raw scoresheet.
    replay: tuple[list[dict], list[dict]] | None = None

    def notify(self):
        self.replay = None
        self.changed.set()
        self.changed = asyncio.Event()

    def prune(self, policy):
        now = monotonic()
        self.viewers = {
            key: viewer
            for key, viewer in self.viewers.items()
            if viewer[0] > now and access(policy, viewer[1], viewer[2]) == "live"
        }

    def controls(self, policy):
        self.prune(policy)
        names = sorted({name for _, _, _, name in self.viewers.values() if name})
        return Controls(
            white=policy.get("white", "off"),
            black=policy.get("black", "off"),
            effective=effective(policy),
            link=policy.get("link"),
            requests=list(policy.get("requests", {}).values()),
            registered=names,
            guests=sum(name is None for _, _, _, name in self.viewers.values()),
        )

    def admit(self, policy, user: UserModel | None, watch: Watch):
        user_id = user.id if user else None
        linked = compare_digest(watch.link.encode(), policy.get("link", "").encode()) and bool(watch.link)
        status = access(policy, user_id, linked)
        if status == "live":
            self.prune(policy)
            key = user_id or watch.viewer
            name = user.username if user and user.role != "guest" else None
            self.viewers[key] = (monotonic() + PRESENCE_SECONDS, user_id, linked, name)
        return status
