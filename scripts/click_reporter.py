"""Utilities for reporting click events to Bilibili with WBI signing.

This module refactors the ad-hoc script that circulated in the community
into a reusable and testable command line tool.  The original version mixed
UI code, global state, and side effects that made the behaviour difficult to
reason about.  The refactored implementation offers the following
improvements:

* Keeps the HTTP configuration (session, headers, proxy) in a single place and
  reuses the session for every request, significantly reducing connection
  overhead.
* Caches WBI keys with a configurable TTL, avoiding redundant fetches for a
  whole polling round.
* Provides structured logging and CLI options instead of relying on Tk dialogs
  and uncommenting `time.sleep` calls when automating workflows.
* Adds type hints, docstrings, and smaller functions to ease maintenance.
* Provides deterministic retry behaviour per BV id with exponential backoff.

The defaults mimic the behaviour of the original script but can be customised
through command line flags.
"""

from __future__ import annotations

import argparse
import hashlib
import logging
import time
import urllib.parse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, Iterator, List, Optional, Sequence, Tuple

import requests
from requests import Response

try:  # pragma: no cover - optional dependency
    from fake_useragent import UserAgent
except ImportError:  # pragma: no cover - optional dependency
    UserAgent = None


# Mapping derived from the official mixin table; keep in sync with upstream.
MIXIN_KEY_ENC_TAB = [
    46,
    47,
    18,
    2,
    53,
    8,
    23,
    32,
    15,
    50,
    10,
    31,
    58,
    3,
    45,
    35,
    27,
    43,
    5,
    49,
    33,
    9,
    42,
    19,
    29,
    28,
    14,
    39,
    12,
    38,
    41,
    13,
    37,
    48,
    7,
    16,
    24,
    55,
    40,
    61,
    26,
    17,
    0,
    1,
    60,
    51,
    30,
    4,
    22,
    25,
    54,
    21,
    56,
    59,
    6,
    63,
    57,
    62,
    11,
    36,
    20,
    34,
    44,
    52,
]

WBI_KEY_URL = "https://api.bilibili.com/x/web-interface/nav"
CLICK_URL = "https://api.bilibili.com/x/click-interface/click/web/h5"
VIEW_URL = "https://api.bilibili.com/x/web-interface/view"


def _default_headers() -> Dict[str, str]:
    """Create default headers with a random (or fallback) User-Agent."""

    user_agent: str
    if UserAgent is not None:
        try:
            user_agent = UserAgent().random
        except Exception:  # pragma: no cover - network/data failure
            user_agent = "Mozilla/5.0"
    else:  # pragma: no cover - dependency missing
        user_agent = "Mozilla/5.0"

    return {
        "User-Agent": user_agent,
        "Referer": "https://www.bilibili.com/",
        "Content-Type": "application/x-www-form-urlencoded",
    }


@dataclass(slots=True)
class ClickConfig:
    """Configuration flags controlling runtime behaviour."""

    folder: Path
    threads_per_bv: int = 4
    max_workers: int = 120
    max_retries: int = 3
    base_retry_delay: float = 5.0
    wbi_cache_ttl: float = 1800.0  # 30 minutes
    poll_interval: float = 300.0
    run_once: bool = False
    proxies: Optional[Dict[str, str]] = None
    log_level: str = 'INFO'


class WbiSigner:
    """Fetches and caches WBI keys, and signs parameter dictionaries."""

    def __init__(self, session: requests.Session, cache_ttl: float) -> None:
        self._session = session
        self._cache_ttl = cache_ttl
        self._cache: Optional[Tuple[str, str]] = None
        self._cache_time: float = 0.0

    def get_keys(self) -> Tuple[str, str]:
        if self._cache and time.time() - self._cache_time < self._cache_ttl:
            return self._cache

        logging.debug("Fetching fresh WBI keys")
        response = self._session.get(WBI_KEY_URL, timeout=10)
        response.raise_for_status()
        payload = response.json()
        data = payload["data"]["wbi_img"]
        img_key = data["img_url"].rsplit("/", 1)[1].split(".")[0]
        sub_key = data["sub_url"].rsplit("/", 1)[1].split(".")[0]
        self._cache = (img_key, sub_key)
        self._cache_time = time.time()
        logging.debug("Fetched WBI keys img=%s sub=%s", img_key, sub_key)
        return self._cache

    @staticmethod
    def _mix_key(original: str) -> str:
        return "".join(original[i] for i in MIXIN_KEY_ENC_TAB)[:32]

    def sign(self, params: Dict[str, object]) -> Dict[str, object]:
        img_key, sub_key = self.get_keys()
        mixin_key = self._mix_key(img_key + sub_key)
        params = dict(params)
        params["wts"] = int(time.time())
        sorted_params = dict(sorted(params.items()))
        filtered = {
            key: "".join(ch for ch in str(value) if ch not in "!'()*")
            for key, value in sorted_params.items()
        }
        query = urllib.parse.urlencode(filtered)
        filtered["w_rid"] = hashlib.md5((query + mixin_key).encode()).hexdigest()
        return filtered


class BilibiliClient:
    """Higher level client orchestrating the click reporting flow."""

    def __init__(self, config: ClickConfig) -> None:
        self._session = requests.Session()
        self._session.headers.update(_default_headers())
        if config.proxies:
            self._session.proxies.update(config.proxies)
        self._signer = WbiSigner(self._session, config.wbi_cache_ttl)
        self._config = config

    def _get_aid_cid(self, bv_id: str) -> Tuple[int, int]:
        response = self._session.get(
            VIEW_URL,
            params={"bvid": bv_id},
            timeout=10,
        )
        response.raise_for_status()
        payload = response.json()
        data = payload.get("data") or {}
        if not data:
            raise ValueError(f"BV {bv_id} has no associated AID/CID")
        return data["aid"], data["cid"]

    def _post_click(self, signed_params: Dict[str, object]) -> Response:
        return self._session.post(
            CLICK_URL,
            data=urllib.parse.urlencode(signed_params),
            timeout=10,
        )

    def report_click(self, bv_id: str) -> Tuple[bool, str]:
        """Attempt to report a click for a single BV id."""

        attempt = 0
        while attempt < self._config.max_retries:
            attempt += 1
            try:
                aid, cid = self._get_aid_cid(bv_id)
                params = {
                    "mid": "",
                    "aid": aid,
                    "cid": cid,
                    "part": 1,
                    "lv": 0,
                    "ftime": int(time.time()),
                    "stime": int(time.time()) + 10,
                    "type": 3,
                    "sub_type": 0,
                    "refer_url": "https://www.bilibili.com/",
                    "outer": 0,
                    "spmid": "333.788.0.0",
                    "from_spmid": "333.1007.tianma.2-1-4.click",
                    "session": "",
                    "csrf": "",
                }

                signed = self._signer.sign(params)
                response = self._post_click(signed)
                response.raise_for_status()
                payload = response.json()
                if payload.get("code") == 0:
                    return True, f"{bv_id} OK"
                message = payload.get("message") or "unknown error"
                logging.warning("BV %s returned error payload: %s", bv_id, payload)
                return False, f"{bv_id} error: {message}"
            except Exception as exc:  # broad to include JSON errors
                delay = self._config.base_retry_delay * (2 ** (attempt - 1))
                if attempt >= self._config.max_retries:
                    logging.error("BV %s failed after %d attempts: %s", bv_id, attempt, exc)
                    return False, f"{bv_id} failed: {exc}"
                logging.warning(
                    "BV %s attempt %d/%d failed (%s), retrying in %.1fs",
                    bv_id,
                    attempt,
                    self._config.max_retries,
                    exc,
                    delay,
                )
                time.sleep(delay)
        return False, f"{bv_id} failed after retries"


def iter_bv_ids(folder: Path) -> Iterator[str]:
    """Yield BV ids from every `.txt` file inside ``folder``."""

    for file in sorted(folder.glob("*.txt")):
        with file.open("r", encoding="utf-8") as handle:
            for raw_line in handle:
                bv = raw_line.strip()
                if not bv:
                    continue
                if bv.startswith("BV") and len(bv) == 12:
                    yield bv
                else:
                    logging.debug("Skipping invalid BV candidate '%s' from %s", bv, file)


def expand_bv_ids(bv_ids: Sequence[str], threads_per_bv: int) -> List[str]:
    unique = sorted(set(bv_ids))
    return [bv for bv in unique for _ in range(max(1, threads_per_bv))]


def load_bv_ids(folder: Path, threads_per_bv: int) -> List[str]:
    bv_ids = list(iter_bv_ids(folder))
    if not bv_ids:
        return []
    expanded = expand_bv_ids(bv_ids, threads_per_bv)
    logging.info(
        "Discovered %d unique BV ids (expanded to %d with %d threads each)",
        len(set(bv_ids)),
        len(expanded),
        threads_per_bv,
    )
    return expanded


def run_round(client: BilibiliClient, bv_ids: Sequence[str], config: ClickConfig) -> None:
    if not bv_ids:
        logging.info("No BV ids found, skipping this round")
        return

    max_workers = min(config.max_workers, len(bv_ids)) or 1
    successes = 0
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_bv = {executor.submit(client.report_click, bv): bv for bv in bv_ids}
        for future in as_completed(future_to_bv):
            bv = future_to_bv[future]
            try:
                ok, message = future.result()
            except Exception as exc:  # pragma: no cover - defensive
                ok, message = False, f"{bv} exception: {exc}"
            if ok:
                successes += 1
            logging.info(message)
    logging.info(
        "Finished round: %d/%d successful click reports", successes, len(bv_ids)
    )


def parse_args(argv: Optional[Sequence[str]] = None) -> ClickConfig:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "folder",
        type=Path,
        help="Directory containing .txt files with BV ids (one per line)",
    )
    parser.add_argument("--threads-per-bv", type=int, default=4)
    parser.add_argument("--max-workers", type=int, default=120)
    parser.add_argument("--max-retries", type=int, default=3)
    parser.add_argument(
        "--base-retry-delay",
        type=float,
        default=5.0,
        help="Initial retry delay in seconds (exponential backoff)",
    )
    parser.add_argument(
        "--wbi-cache-ttl",
        type=float,
        default=1800.0,
        help="How long to cache WBI keys in seconds",
    )
    parser.add_argument(
        "--poll-interval",
        type=float,
        default=300.0,
        help="Delay between polling rounds in seconds",
    )
    parser.add_argument(
        "--run-once",
        action="store_true",
        help="Run a single round instead of polling indefinitely",
    )
    parser.add_argument(
        "--proxy",
        dest="proxy",
        help="HTTP proxy in the form scheme://host:port (applied to both http/https)",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        help="Standard logging level (DEBUG, INFO, WARNING, ERROR)",
    )

    args = parser.parse_args(argv)

    folder = args.folder.expanduser()
    if not folder.is_dir():
        parser.error('Folder {0} does not exist or is not a directory'.format(folder))

    proxies = None
    if args.proxy:
        proxies = {"http": args.proxy, "https": args.proxy}

    return ClickConfig(
        folder=folder,
        threads_per_bv=max(1, args.threads_per_bv),
        max_workers=max(1, args.max_workers),
        max_retries=max(1, args.max_retries),
        base_retry_delay=max(0.1, args.base_retry_delay),
        wbi_cache_ttl=max(60.0, args.wbi_cache_ttl),
        poll_interval=max(1.0, args.poll_interval),
        run_once=args.run_once,
        proxies=proxies,
        log_level=args.log_level.upper(),
    )


def configure_logging(level: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level.upper(), logging.INFO),
        format='%(asctime)s %(levelname)s %(message)s',
    )


def poll(config: ClickConfig) -> None:
    client = BilibiliClient(config)
    while True:
        bv_ids = load_bv_ids(config.folder, config.threads_per_bv)
        run_round(client, bv_ids, config)
        if config.run_once:
            break
        logging.info('Sleeping for %.1f seconds before next poll', config.poll_interval)
        time.sleep(config.poll_interval)


def main(argv: Optional[Sequence[str]] = None) -> None:
    config = parse_args(argv)
    configure_logging(level=config.log_level)
    logging.info('Starting click reporter with config: %s', config)
    poll(config)


if __name__ == '__main__':
    main()
