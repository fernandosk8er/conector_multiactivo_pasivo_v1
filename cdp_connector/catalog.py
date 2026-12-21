"""Selección pasiva de activos Turbo con velas M1 según catálogo del broker."""
from __future__ import annotations


def _schedule_open(schedule, now):
    for item in schedule or []:
        try:
            start, end = (item['open'], item['close']) if isinstance(item, dict) else item
            if float(start) <= now < float(end):
                return True
        except (TypeError, ValueError, KeyError):
            continue
    return False


def select_open_turbo_m1(catalog: dict, server_now: float) -> list[dict]:
    """Return every currently open Turbo asset supporting 60s candles; no fixed cap."""
    actives = catalog.get('turbo', {}).get('actives', {})
    selected = []
    for key, asset in actives.items():
        if not isinstance(asset, dict):
            continue
        try:
            aid = int(asset.get('id', key))
        except (TypeError, ValueError):
            continue
        expirations = asset.get('option', {}).get('expiration_times', [])
        try:
            has_m1 = 60 in [int(x) for x in expirations]
        except (TypeError, ValueError):
            has_m1 = False
        if (asset.get('enabled') is True and asset.get('is_suspended') is False
                and has_m1 and _schedule_open(asset.get('schedule'), server_now)):
            selected.append({
                'active_id': aid,
                'name': str(asset.get('name', '')).removeprefix('front.'),
                'market': 'OTC' if str(asset.get('name', '')).upper().endswith('-OTC') else 'REGULAR',
            })
    return sorted(selected, key=lambda x: (x['name'].upper(), x['active_id']))
