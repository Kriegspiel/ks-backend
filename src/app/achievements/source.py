"""Narrow projection for completed-game evidence. No public transcript or player secrets."""

COLORS = ("white", "black")
PROJECTION = {
    key: 1
    for key in (
        "created_at",
        "updated_at",
        "stats_recorded_at",
        "rule_variant",
        "result",
        "game_code",
        "white.user_id",
        "black.user_id",
        "white.role",
        "black.role",
        "rating_snapshot.overall",
        "opponent_type",
        "achievement_start",
        "engine_state.game_state.move_stack",
        "engine_state.game_state.board_fen",
    )
}
PROJECTION.update(
    first={"$arrayElemAt": ["$moves.timestamp", 0]},
    last={"$arrayElemAt": ["$moves.special_announcement", -1]},
)
for color in COLORS:
    PROJECTION[color + "_turns"] = {
        "$map": {
            "input": "$engine_state.game_state." + color + "_scoresheet.moves_own",
            "as": "turn",
            "in": {
                "$map": {
                    "input": "$$turn",
                    "as": "pair",
                    "in": {
                        "$let": {
                            "vars": {"q": {"$arrayElemAt": ["$$pair", 0]}, "a": {"$arrayElemAt": ["$$pair", 1]}},
                            "in": ["$$q.question_type", "$$q.chess_move", "$$a.main_announcement", "$$a.special_announcement"],
                        }
                    },
                }
            },
        }
    }
