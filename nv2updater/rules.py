from __future__ import annotations


def excluded_user_level(level_id: int, entries: list) -> bool:
    """A matching name excludes the entire UL, regardless of place or score."""
    return level_id >= 1000 and any(name.strip().casefold() == 'swipenet' for name, _ in entries)
