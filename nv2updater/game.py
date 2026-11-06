from __future__ import annotations

import html
import math
import re
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass
from datetime import datetime, timedelta

import requests


class GameError(RuntimeError):
    pass


class OffsetLimit(GameError):
    pass


@dataclass(frozen=True)
class Level:
    id: int
    published: str
    author: str
    title: str


def decode_board(data: bytes) -> list[list[str | int]]:
    """The score/user/name protocol used in Scrape3; order alone defines place."""
    if not data:
        return []
    if not data.endswith(b'\n'):
        raise GameError('Leaderboard response has no protocol terminator.')
    if data.lstrip().startswith((b'<', b'{')):
        raise GameError('The leaderboard endpoint returned an error document.')
    entries = []
    offset = 0
    while offset < len(data):
        if data[offset:] in (b'\n', b'\r\n'):
            break
        if len(data) - offset < 8:
            raise GameError('Truncated leaderboard entry.')
        frames = int.from_bytes(data[offset:offset + 3], 'big')
        offset += 7  # Four-byte user IDs are deliberately not stored.
        start = offset
        while offset < len(data) and data[offset] > 0x1f:
            offset += 1
        try:
            name = data[start:offset].decode('utf-8').strip()
        except UnicodeDecodeError as exc:
            raise GameError('Invalid leaderboard username encoding.') from exc
        if not name or len(name) > 128 or len(entries) >= 10:
            raise GameError('Invalid leaderboard record.')
        entries.append([name, frames])
    return entries


def _tag(text: str, name: str) -> str:
    match = re.search(fr'<{name}>(.*?)<', text, re.S)
    return html.unescape(match.group(1).strip()) if match else ''


def parse_catalog(text: str) -> tuple[list[Level], bool]:
    error = _tag(text, 'error')
    if error:
        if error.casefold() == 'offset too large':
            raise OffsetLimit(error)
        raise GameError(f'Catalog error: {error}')
    marker = _tag(text, 'end')
    if not text.strip().startswith('<xml>') or marker not in ('More', 'End'):
        raise GameError('Incomplete catalog response.')
    rows = []
    for block in re.findall(r'<row>(.*?)</row>', text, re.S):
        try:
            level_id = int(_tag(block, 'level_id'))
            published = _tag(block, 'timestamp')
            datetime.fromisoformat(published)
        except ValueError as exc:
            raise GameError('Invalid catalog level or publication timestamp.') from exc
        author = _tag(block, 'username')
        if not author:
            raise GameError('Catalog row has no author.')
        if level_id >= 1000 and author.upper() != 'UNPUBLISHED':
            rows.append(Level(level_id, published, author, _tag(block, 'level_name')))
    if marker == 'More' and not re.search(r'<row>', text):
        raise GameError('Catalog claims more results but contains no rows.')
    return rows, marker == 'More'


def split_window(start: datetime, end: datetime) -> tuple[datetime, datetime, datetime, datetime]:
    seconds = int((end - start).total_seconds())
    if seconds <= 1:
        raise GameError('A one-second publication window exceeds the server pagination limit.')
    middle = start + timedelta(seconds=seconds // 2)
    # Inclusive bounds overlap at the midpoint; IDs are deduplicated by callers.
    return start, middle, middle, end


class Game:
    PAGE_SIZE = 10  # Larger page sizes are rejected by the live server.

    def __init__(self, requests_per_second: float = 50, workers: int = 50, catalog_workers: int = 20):
        if not math.isfinite(requests_per_second) or not 1 <= requests_per_second <= 100:
            raise ValueError('The request rate must be between 1 and 100 per second.')
        if not 1 <= workers <= 64 or not 1 <= catalog_workers <= 64:
            raise ValueError('Worker counts must be between 1 and 64.')
        self.interval = 1 / requests_per_second
        self.workers = workers
        self.catalog_workers = min(catalog_workers, workers)
        self._lock = threading.Lock()
        self._next_request = 0.0
        self._cooldown_until = 0.0
        self.stats = {'requests': 0, 'retries': 0, 'rateLimits': 0}
        self._local = threading.local()
        # Keep worker threads alive across catalog pages so their thread-local
        # HTTP sessions reuse established connections throughout the scan.
        self._executor = ThreadPoolExecutor(max_workers=workers)

    def close(self):
        self._executor.shutdown(wait=True, cancel_futures=True)

    def _acquire(self):
        while True:
            with self._lock:
                now = time.monotonic()
                ready = max(self._next_request, self._cooldown_until)
                if now >= ready:
                    self._next_request = now + self.interval
                    self.stats['requests'] += 1
                    return
            time.sleep(min(ready - now, 0.1))

    def _backoff(self, response, attempt):
        delay = 2 ** attempt
        if response is not None and response.status_code in (429, 503):
            try:
                requested = float(response.headers.get('Retry-After', delay))
                if math.isfinite(requested):
                    delay = max(delay, requested)
            except ValueError:
                pass
            if delay > 120:
                raise GameError('The game server requested a prolonged pause; the scan will resume on a later run.')
            with self._lock:
                self._cooldown_until = max(self._cooldown_until, time.monotonic() + delay)
                self.stats['rateLimits'] += response.status_code == 429
            print(f'Game server requested backoff: HTTP {response.status_code}, waiting {delay:g}s.')
        else:
            time.sleep(delay)
        with self._lock:
            self.stats['retries'] += 1

    def _get(self, url: str, **kwargs) -> requests.Response:
        if not hasattr(self._local, 'session'):
            self._local.session = requests.Session()
            self._local.session.headers.update({'User-Agent': 'Nv2LeaderboardUpdater/1.0', 'Cache-Control': 'no-cache'})
        for attempt in range(4):
            self._acquire()
            response = None
            try:
                response = self._local.session.get(url, timeout=(5, 30), **kwargs)
                if response.status_code != 429 and response.status_code < 500:
                    return response
            except requests.RequestException:
                if attempt == 3:
                    raise GameError('Game-server connection failed after retries.') from None
            if attempt < 3:
                self._backoff(response, attempt)
        raise GameError('Game server is unavailable after retries.')

    def board(self, level_id: int) -> list[list[str | int]]:
        number = f'{level_id:06d}'
        path = f'{number[0]}/{number[1:3]}/{number[3:6]}.txt'
        response = self._get('https://nserver.thewayoftheninja.org/highscores/' + path)
        # Only called for catalog-confirmed ULs or known campaign levels.
        if response.status_code == 404 and level_id >= 1000:
            return []
        if response.status_code != 200:
            raise GameError(f'Leaderboard request failed: HTTP {response.status_code}, level {level_id}.')
        return decode_board(response.content)

    def _parallel(self, items, function, *, limit, stop_at=None):
        source = iter(items)
        futures = {}

        def fill():
            while len(futures) < limit and (stop_at is None or time.monotonic() < stop_at):
                try:
                    item = next(source)
                except StopIteration:
                    break
                futures[self._executor.submit(function, item)] = item

        try:
            fill()
            while futures:
                done, _ = wait(futures, return_when=FIRST_COMPLETED)
                for future in done:
                    item = futures.pop(future)
                    value = future.result()
                    fill()  # Replace completed work immediately, as in Scrape3.
                    yield item, value
        finally:
            for future in futures:
                future.cancel()
            wait(futures)

    def iter_boards(self, ids, *, stop_at=None):
        yield from self._parallel(ids, self.board, limit=self.workers, stop_at=stop_at)

    def boards(self, ids: list[int]) -> dict[int, list]:
        return dict(self.iter_boards(ids))

    def page(self, start: datetime, end: datetime, offset: int) -> tuple[list[Level], bool]:
        params = {f'search[{key}]': '' for key in (
            'level_name', 'username', 'user_id', 'playername', 'player_id',
            'min_date', 'max_date', 'genre', 'min_rating', 'max_rating')}
        params.update({'sort': 'timestamp', 'row_count': '10', 'offset': str(offset),
                       'search[min_date]': start.strftime('%Y-%m-%d %H:%M:%S'),
                       'search[max_date]': end.strftime('%Y-%m-%d %H:%M:%S')})
        response = self._get('https://nserver.thewayoftheninja.org/search.php', params=params)
        if response.status_code != 200:
            raise GameError(f'Catalog request failed: HTTP {response.status_code}.')
        return parse_catalog(response.text)

    def pages(self, start, end, offsets):
        def fetch(offset):
            try:
                return self.page(start, end, offset)
            except OffsetLimit as error:
                return error
        return dict(self._parallel(offsets, fetch, limit=self.catalog_workers))

    def window(self, start: datetime, end: datetime) -> dict[int, Level]:
        rows = {}
        offset = 0
        while True:
            count = 1 if offset == 0 else self.catalog_workers
            offsets = [offset + i * self.PAGE_SIZE for i in range(count)]
            results = self.pages(start, end, offsets)
            for position in offsets:
                result = results[position]
                if isinstance(result, OffsetLimit):
                    a, b, c, d = split_window(start, end)
                    rows.update(self.window(a, b))
                    rows.update(self.window(c, d))
                    return rows
                page, more = result
                rows.update((level.id, level) for level in page)
                if not more:
                    return rows
            offset += len(offsets) * self.PAGE_SIZE

    def recent(self, now: datetime, count: int = 1000) -> list[Level]:
        end = now.replace(microsecond=0) + timedelta(days=1)
        earliest = datetime(2013, 1, 1)
        span = timedelta(days=7)
        rows = {}
        while end > earliest and len(rows) < count:
            start = max(earliest, end - span)
            rows.update(self.window(start, end))
            end = start
            span *= 2
        return sorted(rows.values(), key=lambda x: (x.published, x.id), reverse=True)[:count]
