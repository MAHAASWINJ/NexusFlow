"""Wikimedia: every public edit on the configured wikis as it happens, and whether it was later reverted.

* Live: EventStreams (server-sent events), https://stream.wikimedia.org. One connection carries
  ``recentchange`` (edits) and ``mediawiki.revision-tags-change``, where the tag ``mw-reverted`` appears once
  somebody undoes an edit. Those are confirmed outcomes and go to the labels topic. The event id of the stream
  is the cursor: after a disconnect or restart, ``Last-Event-ID`` resumes where Kafka last acknowledged.
* History: the MediaWiki Action API's recent changes (about 30 days), used to build training data. It is
  published with ``data_mode=batch`` and through the same pipeline, so training and serving see the same features.

No account or key is needed. Wikimedia asks for a User-Agent with contact information: set
``WIKIMEDIA_CONTACT``. Edit authors are stored only as a salted hash with their account kind, comments only as
a length: the platform needs neither names nor text.
"""

from __future__ import annotations

import hashlib
import hmac
import http.client
import json
import logging
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from collections import Counter
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

from nexusflow.config import Settings, get_settings
from nexusflow.connectors.base import Batch, ConfigurationError, Record, SourceError, event_id
from nexusflow.events.schema import EventType, Topics
from nexusflow.events.validation import format_timestamp, parse_timestamp
from nexusflow.tls import client_context

log = logging.getLogger("nexusflow.connectors.wikimedia")

STREAMS = "recentchange,mediawiki.revision-tags-change"
SOURCE = "wikimedia-eventstreams"
HISTORY_SOURCE = "wikimedia-history"
REVERTED = "mw-reverted"
_IP = re.compile(r"^(\d{1,3}\.){3}\d{1,3}$|^[0-9A-Fa-f]{0,4}(:[0-9A-Fa-f]{0,4}){2,7}$")


def user_agent(s: Settings) -> str:
    contact = s.wikimedia_contact or "contact not configured"
    return f"nexusflow-bot/3.0 ({contact}) python-urllib"


def _open(url: str, s: Settings, headers: dict[str, str] | None = None, timeout: float = 30) -> Any:
    req = urllib.request.Request(url, headers={"User-Agent": user_agent(s), **(headers or {})})
    try:
        return urllib.request.urlopen(req, timeout=timeout, context=client_context())
    except urllib.error.HTTPError as exc:
        after = exc.headers.get("Retry-After", "")
        if exc.code == 403:
            raise ConfigurationError(f"{url.split('?')[0]} refused the client (403); set WIKIMEDIA_CONTACT") from exc
        raise SourceError(
            f"HTTP {exc.code} from {url.split('?')[0]}", float(after) if after.isdigit() else None
        ) from exc
    except (OSError, http.client.HTTPException) as exc:
        raise SourceError(f"cannot reach {urllib.parse.urlsplit(url).netloc}: {exc}") from exc


def user_kind(name: str | None, bot: bool) -> str | None:
    if not name:
        return None
    if bot:
        return "bot"
    if name.startswith("~2"):  # temporary accounts replaced IP editing
        return "temporary"
    return "ip" if _IP.match(name) else "registered"


def pseudonym(name: str | None, salt: str) -> str | None:
    return hmac.new(salt.encode(), name.encode(), hashlib.sha256).hexdigest()[:16] if name else None


def edit_event(
    *, wiki: Any, rev: Any, at: Any, source: str, title: Any, namespace: Any, user: str | None, bot: bool, minor: bool,
    old_len: Any, new_len: Any, comment: str | None, is_new: bool, salt: str,
) -> Record:  # fmt: skip
    """The one mapping used for live and historical edits, so a feature cannot mean two things."""
    entity = f"{wiki}:{rev}"
    comment = comment or ""
    attributes = {
        "wiki": wiki,
        "rev_id": rev,
        "title": title,
        "namespace": namespace,
        "user_key": pseudonym(user, salt),
        "user_kind": user_kind(user, bot),
        "minor": bool(minor),
        "is_new": is_new,
        "old_len": old_len or 0,
        "new_len": new_len,
        "comment_len": len(comment),
        "section_edit": comment.startswith("/*"),
    }
    value = {
        "event_id": event_id("wikimedia", "edit", wiki, rev),
        "event_type": EventType.PAGE_EDIT.value,
        "event_timestamp": at,
        "order_id": entity,
        "source": source,
        "schema_version": 3,
        "attributes": attributes,
    }
    return Record(Topics.EDITS, f"{wiki}:{title}", value)  # one page's edits stay in order


def outcome_record(entity: str, edited_at: str | None, seen_at: str, source: str) -> Record:
    return Record(
        Topics.LABELS,
        entity,
        {
            "label_type": "revert",
            "order_id": entity,
            "outcome": True,
            "transaction_timestamp": edited_at,
            "label_timestamp": seen_at,
            "source": source,
        },
    )


class Live:
    name = SOURCE
    mode = "live"

    def __init__(self, s: Settings | None = None, batch_seconds: float = 2.0, batch_size: int = 500) -> None:
        self.s = s or get_settings()
        self.wikis = set(self.s.wikimedia_wikis)
        self.batch_seconds, self.batch_size = batch_seconds, batch_size
        self.url = f"{self.s.wikimedia_stream_url}/{STREAMS}"

    def check(self) -> dict[str, Any]:
        with _open(self.url, self.s, {"Accept": "text/event-stream"}, timeout=15) as resp:
            started = time.monotonic()
            for ident, data in sse(resp):
                at = parse_timestamp((data.get("meta") or {}).get("dt"))
                lag = (datetime.now(UTC) - at).total_seconds() if at else None
                return {"url": self.url, "first_event_after_s": round(time.monotonic() - started, 2),
                        "event_age_s": round(lag, 2) if lag is not None else None, "cursor": bool(ident)}  # fmt: skip
        raise SourceError("the stream closed without sending an event")

    def map(self, d: dict[str, Any]) -> tuple[Record | None, str]:
        """(record, '') or (None, why it is not selected)."""
        meta = d.get("meta") or {}
        if meta.get("domain") == "canary":  # artificial heartbeats, documented as to be discarded
            return None, "canary"
        if meta.get("stream") == "mediawiki.revision-tags-change":
            if d.get("database") not in self.wikis:
                return None, "other_wiki"
            before = (d.get("prior_state") or {}).get("tags") or []
            if REVERTED not in (d.get("tags") or []) or REVERTED in before:
                return None, "tag_change_without_outcome"
            return outcome_record(
                f"{d['database']}:{d.get('rev_id')}", d.get("rev_timestamp"), str(meta.get("dt")), SOURCE
            ), ""
        if d.get("wiki") not in self.wikis:
            return None, "other_wiki"
        if d.get("type") not in ("edit", "new"):
            return None, "not_an_edit"
        length = d.get("length") or {}
        return edit_event(
            wiki=d.get("wiki"), rev=(d.get("revision") or {}).get("new"), at=meta.get("dt"), source=SOURCE,
            title=d.get("title"), namespace=d.get("namespace"), user=d.get("user"), bot=bool(d.get("bot")),
            minor=bool(d.get("minor")), old_len=length.get("old"), new_len=length.get("new"),
            comment=d.get("comment"), is_new=d.get("type") == "new", salt=self.s.pseudonym_salt(),
        ), ""  # fmt: skip

    def read(self, cursor: str | None) -> Iterator[Batch]:
        headers = {"Accept": "text/event-stream"}
        if cursor:
            headers["Last-Event-ID"] = cursor
        batch, started = Batch([]), time.monotonic()
        with _open(self.url, self.s, headers, timeout=self.s.wikimedia_idle_timeout_s) as resp:
            try:
                for ident, data in sse(resp):
                    batch.received += 1
                    batch.cursor = ident or batch.cursor
                    if data.get("_unparseable"):  # kept, and quarantined downstream with its reason
                        batch.records.append(Record(Topics.EDITS, "unparseable", {"source": SOURCE, **data}))
                    else:
                        record, reason = self.map(data)
                        if record:
                            batch.records.append(record)
                            batch.last_event_at = (
                                parse_timestamp((data.get("meta") or {}).get("dt")) or batch.last_event_at
                            )
                        else:
                            batch.filtered[reason] += 1
                    if len(batch.records) >= self.batch_size or time.monotonic() - started >= self.batch_seconds:
                        yield batch
                        batch, started = Batch([]), time.monotonic()
            except (OSError, http.client.HTTPException) as exc:
                if batch.received:
                    yield batch  # what did arrive is not lost
                raise SourceError(f"stream interrupted: {exc or type(exc).__name__}") from exc
        if batch.received:
            yield batch


def sse(lines: Any) -> Iterator[tuple[str | None, dict[str, Any]]]:
    """Minimal server-sent-events parser: (event id, JSON data)."""
    ident: str | None = None
    data: list[str] = []
    for raw in lines:
        line = raw.decode("utf-8", "replace").rstrip("\r\n")
        if line.startswith("id:"):
            ident = line[3:].strip()
        elif line.startswith("data:"):
            data.append(line[5:].lstrip())
        elif not line and data:
            text = "\n".join(data)
            data = []
            try:
                parsed = json.loads(text)
            except ValueError as exc:
                parsed = {"_unparseable": str(exc), "raw": text[:2000]}
            yield ident, parsed if isinstance(parsed, dict) else {"_unparseable": "not an object", "raw": text[:2000]}


class History:
    """Edits of one wiki's articles in [start, end) from the Action API, oldest first, one request at a time."""

    name = HISTORY_SOURCE
    mode = "batch"

    def __init__(self, start: datetime, end: datetime, wiki: str = "enwiki", s: Settings | None = None) -> None:
        self.s = s or get_settings()
        if not re.fullmatch(r"[a-z]{2,3}wiki", wiki):
            raise ConfigurationError(f"history supports language Wikipedias (e.g. enwiki), not {wiki!r}")
        self.start, self.end, self.wiki = start, end, wiki
        self.url = f"https://{wiki.removesuffix('wiki')}.wikipedia.org/w/api.php"

    def _page(self, cont: str | None) -> dict[str, Any]:
        q = {
            "action": "query", "format": "json", "formatversion": "2", "list": "recentchanges", "rcdir": "newer",
            "rctype": "edit|new", "rcnamespace": "0", "rclimit": "500", "maxlag": "5",
            "rcprop": "title|timestamp|ids|sizes|flags|tags|user|comment",
            "rcstart": format_timestamp(self.start), "rcend": format_timestamp(self.end),
            **({"rccontinue": cont} if cont else {}),
        }  # fmt: skip
        with _open(f"{self.url}?{urllib.parse.urlencode(q)}", self.s, timeout=60) as r:
            retry = r.headers.get("Retry-After")
            try:
                body: dict[str, Any] = json.load(r)
            except (ValueError, OSError) as exc:
                raise SourceError(f"unreadable API response: {exc}") from exc
        if "error" in body:
            wait = float(retry) if retry and retry.isdigit() else 5.0
            raise SourceError(f"API error {body['error'].get('code')}: {body['error'].get('info')}", wait)
        return body

    def check(self) -> dict[str, Any]:
        rows = self._page(None)["query"]["recentchanges"]
        return {"url": self.url, "rows": len(rows), "first": rows[0]["timestamp"] if rows else None}

    def map(self, row: dict[str, Any], collected_at: str) -> list[Record]:
        out = [
            edit_event(
                wiki=self.wiki, rev=row.get("revid"), at=row.get("timestamp"), source=HISTORY_SOURCE,
                title=row.get("title"), namespace=row.get("ns"), user=row.get("user"), bot=bool(row.get("bot")),
                minor=bool(row.get("minor")), old_len=row.get("oldlen"), new_len=row.get("newlen"),
                comment=row.get("comment"), is_new=row.get("type") == "new", salt=self.s.pseudonym_salt(),
            )
        ]  # fmt: skip
        if REVERTED in (row.get("tags") or []):
            out.append(
                outcome_record(f"{self.wiki}:{row.get('revid')}", row.get("timestamp"), collected_at, HISTORY_SOURCE)
            )
        return out

    def read(self, cursor: str | None) -> Iterator[Batch]:
        cont = None
        if cursor:  # continue an interrupted crawl of the same window only
            saved = json.loads(cursor)
            if saved.get("window") == [self.wiki, format_timestamp(self.start), format_timestamp(self.end)]:
                cont = saved.get("continue")
                if cont is None:
                    return
        while True:
            body = self._page(cont)
            rows = body["query"]["recentchanges"]
            cont = (body.get("continue") or {}).get("rccontinue")
            seen = format_timestamp(datetime.now(UTC))
            window = [self.wiki, format_timestamp(self.start), format_timestamp(self.end)]
            yield Batch(
                [rec for row in rows for rec in self.map(row, seen)],
                json.dumps({"window": window, "continue": cont}),
                len(rows),
                Counter(),
                parse_timestamp(rows[-1]["timestamp"]) if rows else None,
            )
            if cont is None:
                return
            time.sleep(self.s.wikimedia_history_interval_s)
