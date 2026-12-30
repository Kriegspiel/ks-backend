"""Extract only evidence that survives archival. Expensive legal replay runs off the request path."""

from collections import Counter
from datetime import UTC
import chess
from chess.variant import CrazyhouseBoard
from app.achievements.source import COLORS

VALUE = (0, 1, 3, 3, 5, 9, 0)
MATES = {1: "M01", 2: "M02", 3: "M03", 4: "M04", 5: "M05"}


def direction(attacker, king, knight):
    if knight:
        return "knight"
    x, y = attacker % 8, attacker // 8
    f, r = king % 8, king // 8
    if x == f:
        return "file"
    if y == r:
        return "rank"
    # The referee names the diagonal relative to the checked king's quadrant.
    return "long" if ((x - f) * (y - r) > 0) == ((f < 4) == (r < 4)) else "short"


def mate_badges(board, move, ep, castle, first):
    enemy = board.turn
    king = board.king(enemy)
    attackers = list(board.checkers())
    codes = {MATES[board.piece_type_at(square)] for square in attackers}
    if len(attackers) > 1:
        codes.add("M06")
    if move.promotion:
        codes.add("M07")
    if "M02" in codes and not chess.BB_KING_ATTACKS[king] & ~board.occupied_co[enemy]:
        codes.add("M08")
    moved = {move.to_square}
    if castle:
        moved.add(move.to_square + (-1 if move.to_square % 8 == 6 else 1))
        codes.add("M14")
    if set(attackers) - moved:
        codes.add("M09")
    if king in (0, 7, 56, 63):
        codes.add("M10")
    if king % 8 in (0, 7) or king // 8 in (0, 7):
        codes.add("M11")
    if king // 8 == (0 if enemy else 7):
        inner = chess.BB_KING_ATTACKS[king] & (chess.BB_RANK_2 if enemy else chess.BB_RANK_7)
        if not inner & ~board.occupied_co[enemy] and any(
            a // 8 == king // 8 and board.piece_type_at(a) in (4, 5) for a in attackers
        ):
            codes.add("M12")
    if ep:
        codes.add("M13")
    if first:
        codes.add("M15")
    return codes


def inventory(board, side):
    return [
        len(board.pieces(p, side)) + (board.pockets[side].count(p) if hasattr(board, "pockets") else 0) for p in range(1, 6)
    ]


def score(board, side):
    return sum(n * v for n, v in zip(inventory(board, side), VALUE[1:6]))


def replay(g, moves, fen):
    board = CrazyhouseBoard() if g["rule_variant"] == "crazykrieg" else chess.Board()
    return analyse(g, board, moves, fen)


def analyse(g, board, moves, fen):
    turns = [g.get(c + "_turns") or [] for c in COLORS]
    run = [0, 0]
    checks = [0, 0]
    directions = [set(), set()]
    deficit = [0, 0]
    original = [chess.D1, chess.D8]
    lost = [None, None]
    earned = [set(), set()]
    first_take = True
    quiet = longest = 0
    positions = Counter([board._transposition_key()])
    diff = 0
    in_check = board.checkers_mask()
    uncertain = set()
    mv = None
    for ply, uci in enumerate(moves):
        i = ply % 2
        j = 1 - i
        side = board.turn
        badges = earned[i]
        mv = board.parse_uci(uci)
        frm, to = mv.from_square, mv.to_square
        piece = mv.drop or board.piece_type_at(frm)
        capture = board.is_capture(mv)
        ep = board.is_en_passant(mv)
        castle = board.is_castling(mv)
        turn = turns[i][ply // 2] if ply // 2 < len(turns[i]) else []
        known = bool(turn and turn[-1][1] == uci and turn[-1][2] not in ("ILLEGAL_MOVE", "NONSENSE"))
        if not known:
            uncertain.add(i)
        clean = known and all(q[0] == "ASK_ANY" for q in turn[:-1])
        run[i] = run[i] + 1 if clean else 0
        if run[i] >= 20:
            badges.add("K02")
        if run[i] >= 50:
            badges.add("K01")
        quiet = 0 if capture or piece == chess.PAWN else quiet + 1
        longest = max(longest, quiet)
        if capture:
            if first_take:
                badges.add("V05")
                first_take = False
            if in_check & (1 << (to + (-8 if side else 8) if ep else to)):
                badges.add("K04")
            if clean:
                badges.add("K05")
            if ep:
                badges.add("K09")
            if known and len(turn) > 1 and turn[-2][0] == "ASK_ANY" and piece == 1:
                badges.add("K10")
            if original[j] == to:
                original[j] = None
                lost[j] = ply
        if original[i] == frm:
            original[i] = to
        if castle:
            if board.is_kingside_castling(mv):
                badges.add("V14")
            elif clean:
                badges.add("K08")
        if mv.promotion and mv.promotion != chess.QUEEN:
            badges.add("K11")
        board.push(mv)
        if capture or mv.promotion:
            diff = score(board, chess.WHITE) - score(board, chess.BLACK)
        deficit[i] = max(deficit[i], diff if i else -diff)
        if lost[i] is not None and original[j] is not None:
            badges.add("S04")
            if lost[i] < 18 and not board.queens & board.occupied_co[side]:
                badges.add("V08")
        positions[board._transposition_key()] += 1
        attackers = board.checkers_mask()
        if attackers:
            checks[i] += 1
            if in_check:
                badges.add("K13")
            if mv.drop:
                badges.add("K14")
            if attackers & (attackers - 1):
                badges.add("K07")
                directions[i].add("double")
            else:
                a = attackers.bit_length() - 1
                directions[i].add(direction(a, board.king(not side), board.piece_type_at(a) == 2))
            if (
                board.piece_type_at(to) == 2
                and attackers & (1 << to)
                and chess.BB_KNIGHT_ATTACKS[to] & board.queens & board.occupied_co[not side]
            ):
                badges.add("K06")
        in_check = attackers
    if board.fen() != fen:
        raise ValueError("archive position mismatch")
    reason = (g.get("result") or {}).get("reason")
    if not reason and g.get("last") == "DRAW_INSUFFICIENT" and board.is_insufficient_material():
        reason = "insufficient"
    mate = board.is_checkmate()
    if mate and mv:
        winner = 1 - len(moves) % 2
        earned[winner].update(mate_badges(board, mv, ep, castle, checks[winner] == 1))
    for i, side in enumerate((chess.WHITE, chess.BLACK)):
        badges = earned[i]
        material = inventory(board, side)
        if not sum(material[1:]):
            if not material[0]:
                badges.add("S01")
            else:
                badges.add("V15")
                if material[0] == 1:
                    badges.add("S02")
        if board.promoted & board.queens & board.occupied_co[side]:
            badges.add("V13")
        if deficit[i] >= 5:
            badges.update(("S08", "V09"))
        if deficit[i] >= 9:
            badges.add("S09")
        if checks[1 - i] >= 10:
            badges.add("S07")
        if max(positions.values()) >= 3:
            badges.add("S12")
        if longest >= 100:
            badges.add("S13")
        if len(directions[i]) == 6:
            badges.add("K03")
        own = (len(moves) + 1 - i) // 2
        if run[i] == own and own >= 10 and not any(turns[i][own:]):
            badges.add("K12")
    return earned, reason, bool(uncertain)


def utc(value):
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def facts(g):
    end = utc(g["updated_at"])
    start = g.get("achievement_start") or {}
    lo = utc(start.get("at") or g["created_at"])
    hi = lo if start or g.get("opponent_type") == "bot" else utc(g.get("first") or end)
    state = (g.get("engine_state") or {}).get("game_state", {})
    moves = state.get("move_stack")
    issues = []
    result = g.get("result") or {}
    reason = result.get("reason")
    winner = result.get("winner")
    try:
        earned, reason, unknown_attempts = replay(g, moves, state["board_fen"])
        if unknown_attempts:
            issues.append("attempts")
    except ValueError, TypeError, KeyError, IndexError, AssertionError:
        earned = [set(), set()]
        issues.append("board")
    n = len(moves or [])
    if not reason:
        issues.append("result")
    if not result and reason:
        issues.append("recovered_draw")
    if lo.date() != hi.date():
        issues.append("day")
    if lo.replace(minute=0, second=0, microsecond=0) != hi.replace(minute=0, second=0, microsecond=0):
        issues.append("hour")
    qualifies = bool(reason and (not winner or reason in ("checkmate", "stalemate") or n >= 200))
    for i, c in enumerate(COLORS):
        win = winner == c
        draw = not winner
        codes = earned[i]
        if n >= 200 and draw:
            codes.add("S03")
        if draw and reason == "stalemate" and i == n % 2:
            codes.add("S05")
        if reason == "insufficient":
            codes.add("S06")
        if reason == "too_many_reversible_moves":
            codes.add("S14")
        if win and n < 39 and moves is not None:
            codes.add("V12")
        if not win:
            codes.discard("K12")
        earned[i] = sorted(
            k
            for k in codes
            if qualifies
            and (k[0] == "K" or k[0] == "S" and draw or k[0] == "V" and win or k[0] == "M" and win and reason == "checkmate")
        )
    return dict(
        game=g["_id"],
        code=g.get("game_code"),
        at=end,
        lo=lo,
        hi=hi,
        recorded=utc(g.get("stats_recorded_at") or end),
        players=[str(g[c]["user_id"]) for c in COLORS],
        bots=[g[c].get("role") == "bot" for c in COLORS],
        variant=g["rule_variant"],
        ratings=start.get("elo"),
        snapshot=(g.get("rating_snapshot") or {}).get("overall"),
        n=n,
        reason=reason,
        winner=winner,
        qualifies=qualifies,
        earned=earned,
        issues=issues,
    )
