from __future__ import annotations

import math
import threading
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from dataclasses import dataclass

import requests


class GameError(RuntimeError):
    pass


class GamePause(GameError):
    """The server asked clients to pause for longer than this job can retry."""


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
    # Scores are binary: even whitespace and '<'/'{' can be valid score
    # bytes. Only reject markup when the entire response is text, rather
    # than stripping arbitrary binary bytes and guessing from one character.
    document = data.lstrip(b' \t\r\n').lower()
    if (document.startswith((b'<', b'{'))
            and all(byte >= 0x20 or byte in (9, 10, 13) for byte in data)):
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


class Game:
    def __init__(self, requests_per_second: float = 50, workers: int = 50):
        if not math.isfinite(requests_per_second) or not 1 <= requests_per_second <= 100:
            raise ValueError('The request rate must be between 1 and 100 per second.')
        if not 1 <= workers <= 64:
            raise ValueError('Worker counts must be between 1 and 64.')
        self.interval = 1 / requests_per_second
        self.workers = workers
        self._lock = threading.Lock()
        self._next_request = 0.0
        self._cooldown_until = 0.0
        self.stats = {'requests': 0, 'retries': 0, 'rateLimits': 0}
        self._local = threading.local()
        # Keep worker threads alive across batches so their thread-local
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
                raise GamePause('The game server requested a prolonged pause. Try the scan again later.')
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
        url = 'https://nserver.thewayoftheninja.org/highscores/' + path
        for attempt in range(4):
            response = self._get(url)
            # Empty and nonexistent UL IDs are valid results during consecutive scans.
            if response.status_code == 404 and level_id >= 1000:
                return []
            if response.status_code != 200:
                raise GameError(f'Leaderboard request failed: HTTP {response.status_code}, level {level_id}.')
            try:
                return decode_board(response.content)
            except GameError:
                # Some game-server/CDN errors arrive as HTTP 200 HTML or a
                # truncated body. Never count those as empty boards; retry with
                # backoff, then let the caller record the failed ID.
                if attempt == 3:
                    raise GameError(f'Leaderboard response stayed invalid after retries, level {level_id}.') from None
                self._backoff(response, attempt)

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

    def iter_boards(self, ids, *, stop_at=None, allow_errors=False):
        def fetch(level_id):
            try:
                return self.board(level_id)
            except GameError as error:
                if allow_errors:
                    return error
                raise
        yield from self._parallel(ids, fetch, limit=self.workers, stop_at=stop_at)

    def boards(self, ids: list[int]) -> dict[int, list]:
        return dict(self.iter_boards(ids))
