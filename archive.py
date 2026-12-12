#!/usr/bin/env python3
"""Archive Gmail messages to Amazon S3, verify them, and (optionally) trash them.

Modes (run in this order):
  archive  Read-only Gmail access. Downloads each message in raw RFC 822 form
           (headers, body and attachments) and uploads it to S3 as a .eml file.
  verify   Downloads every archived object from S3 and checks its SHA-256
           against the local manifest.
  cleanup  Moves *verified* messages to Gmail Trash. Requires --confirm and a
           typed confirmation (or --yes). --older-than keeps recent mail in Gmail;
           --permanent deletes the messages instead of trashing them, to free
           space immediately.
  attachments  Reads each verified .eml from S3 (no Gmail access) and saves its
           attachments as separate objects under attachments/YYYY/MM/<gmail-id>/.
           cleanup skips messages whose attachments are not extracted yet.
  prune    For mail older than --older-than days (default 3 years): saves the
           attachments of each email to attachments/YYYY/MM/<gmail-id>/, then
           deletes the emails from Gmail. The emails themselves are not archived.
           Use with `archive --newer-than` so only recent mail is archived in full.
           Photos, videos and audio go to photos/, videos/ and audio/ instead of
           attachments/ (same YYYY/MM/<gmail-id>/ layout), in every mode.
  sort-media  Moves photos, videos and audio already under attachments/ into
           photos/, videos/ and audio/ (server-side S3 copy, checked, then the
           original is deleted). --dry-run shows what would move.
  import   Imports a Google Takeout export (.mbox, or the .zip/.tgz archives) into
           S3 without using the Gmail API quota. Use it for the bulk of a large
           mailbox; `archive` then picks up new mail.
  photos-import  Uploads a Google Photos library from Takeout .zip files to
           photos-library/YYYY/MM/ (date taken, from Takeout's JSON sidecars), in
           Glacier Instant Retrieval by default. Photos in several albums are stored
           once. --delete-takeout removes each .zip once all its files are in S3.
  login    Authorizes both Gmail scopes in a browser and saves the token files,
           e.g. to copy into GitHub Actions secrets.

Progress is tracked in a local SQLite database so every mode is resumable.
"""

import argparse
import base64
import email.errors
import email.header
import email.parser
import email.utils
import hashlib
import json
import logging
import mimetypes
import os
import random
import re
import signal
import sqlite3
import sys
import tarfile
import threading
import zipfile
import time
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from datetime import datetime, timezone

import boto3
import httplib2
from botocore.config import Config
from botocore.exceptions import ClientError
from google.auth.exceptions import RefreshError
from google.auth.transport.requests import Request
from google.oauth2.credentials import Credentials
from google_auth_oauthlib.flow import InstalledAppFlow
from googleapiclient.discovery import build
from googleapiclient.errors import HttpError

SCOPE_READONLY = "https://www.googleapis.com/auth/gmail.readonly"
SCOPE_MODIFY = "https://www.googleapis.com/auth/gmail.modify"
# Full access is the only scope that allows permanent deletion; used by cleanup --permanent.
SCOPE_FULL = "https://mail.google.com/"

# Separate token files so the read-only token can never be used to trash mail.
TOKEN_READONLY = "token_readonly.json"
TOKEN_MODIFY = "token_modify.json"
TOKEN_FULL = "token_full.json"

# Recorded when Gmail returns 404 (message deleted since it was listed); not retried.
NOT_FOUND = "not found in Gmail"

log = logging.getLogger("archive")


# --------------------------------------------------------------------------- #
# State database
# --------------------------------------------------------------------------- #

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id            TEXT PRIMARY KEY,
    thread_id     TEXT,
    internal_date INTEGER,
    s3_key        TEXT,
    sha256        TEXT,
    size          INTEGER,
    archived_at   TEXT,
    verified_at   TEXT,
    verify_error  TEXT,
    trashed_at    TEXT,
    deleted_at    TEXT,
    attachments_at    TEXT,
    attachments_error TEXT,
    error         TEXT,
    message_id_header TEXT,
    duplicate_of  TEXT,
    storage_class TEXT,
    source        TEXT
);
CREATE TABLE IF NOT EXISTS attachments (
    message_id    TEXT NOT NULL,
    s3_key        TEXT NOT NULL,
    filename      TEXT,
    content_type  TEXT,
    size          INTEGER,
    sha256        TEXT,
    storage_class TEXT,
    PRIMARY KEY (message_id, s3_key)
);
CREATE TABLE IF NOT EXISTS meta (
    key   TEXT PRIMARY KEY,
    value TEXT
);
CREATE TABLE IF NOT EXISTS photo_sidecars (
    path   TEXT PRIMARY KEY,  -- album folder/<name>.json inside "Google Photos/"
    folder TEXT NOT NULL,
    title  TEXT,
    taken  INTEGER            -- photoTakenTime (or creationTime), Unix seconds
);
CREATE TABLE IF NOT EXISTS photos (
    source        TEXT PRIMARY KEY,  -- album folder/<file name> inside "Google Photos/"
    sha256        TEXT NOT NULL,
    size          INTEGER,
    s3_key        TEXT NOT NULL,
    taken         INTEGER,
    storage_class TEXT,
    uploaded_at   TEXT
);
CREATE INDEX IF NOT EXISTS idx_photos_sha256 ON photos(sha256);
CREATE INDEX IF NOT EXISTS idx_photos_s3_key ON photos(s3_key);
CREATE INDEX IF NOT EXISTS idx_photo_sidecars_folder ON photo_sidecars(folder);
"""


def now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def open_db(path):
    db = sqlite3.connect(path)
    db.row_factory = sqlite3.Row
    db.executescript(SCHEMA)
    # Add columns introduced after the first release to existing databases.
    columns = {r["name"] for r in db.execute("PRAGMA table_info(messages)")}
    for column in ("message_id_header", "duplicate_of", "storage_class", "source", "deleted_at",
                   "attachments_at", "attachments_error"):
        if column not in columns:
            db.execute(f"ALTER TABLE messages ADD COLUMN {column} TEXT")
    db.executescript(
        "CREATE INDEX IF NOT EXISTS idx_messages_sha256 ON messages(sha256);"
        "CREATE INDEX IF NOT EXISTS idx_messages_duplicate_of ON messages(duplicate_of);"
    )
    return db


def meta_get(db, key):
    row = db.execute("SELECT value FROM meta WHERE key = ?", (key,)).fetchone()
    return row["value"] if row else None


def meta_set(db, key, value):
    if value is None:
        db.execute("DELETE FROM meta WHERE key = ?", (key,))
    else:
        db.execute(
            "INSERT INTO meta (key, value) VALUES (?, ?) "
            "ON CONFLICT(key) DO UPDATE SET value = excluded.value",
            (key, value),
        )
    db.commit()


# --------------------------------------------------------------------------- #
# Clients
# --------------------------------------------------------------------------- #

def gmail_credentials(credentials_file, scope, token_file):
    creds = None
    if os.path.exists(token_file):
        creds = Credentials.from_authorized_user_file(token_file, [scope])
    if not creds or not creds.valid:
        if creds and creds.expired and creds.refresh_token:
            try:
                creds.refresh(Request())
            except RefreshError as e:
                sys.exit(
                    f"Gmail token in '{token_file}' could not be refreshed ({e}). Run "
                    "'python archive.py --mode login' to authorize again."
                )
        elif os.environ.get("CI"):
            sys.exit(
                f"No valid Gmail token in '{token_file}' and no browser is available in CI. "
                "Run 'python archive.py --mode login' locally and store the token file "
                "contents as a GitHub secret."
            )
        else:
            if not os.path.exists(credentials_file):
                sys.exit(
                    f"OAuth client file '{credentials_file}' not found. "
                    "Create a Desktop OAuth client in Google Cloud Console and save it there."
                )
            with open(credentials_file) as f:
                client_type = json.load(f)
            if "installed" not in client_type:
                kind = client_type.get("type") or ", ".join(client_type) or "empty"
                sys.exit(
                    f"'{credentials_file}' is not a Desktop OAuth client (found: {kind}). "
                    "In Google Cloud Console use Credentials > Create credentials > "
                    "OAuth client ID > Desktop app, and save that JSON here. "
                    "Service account keys cannot access a personal Gmail mailbox."
                )
            flow = InstalledAppFlow.from_client_secrets_file(credentials_file, [scope])
            creds = flow.run_local_server(port=0)
        fd = os.open(token_file, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(creds.to_json())
    return creds


class ThreadLocalGmail:
    """One Gmail service per thread: the underlying httplib2 client is not thread-safe."""

    def __init__(self, creds):
        self.creds = creds
        self.local = threading.local()

    def get(self):
        if not hasattr(self.local, "service"):
            self.local.service = build("gmail", "v1", credentials=self.creds, cache_discovery=False)
        return self.local.service


def run_parallel(fn, items, workers, deadline=None):  # items: list or iterator
    """Yield (item, result, error) for fn(item) as each finishes, up to `workers` at once.

    Keeps at most 2 x workers tasks in flight, so workers never wait on a slow batch and
    a huge item list doesn't create every future up front. Stops submitting new work
    once `deadline` (a time.monotonic() value) has passed.
    """
    pool = ThreadPoolExecutor(max_workers=workers)
    in_flight = {}
    pending = iter(items)
    submitted = 0
    exhausted = False
    try:
        while True:
            while not exhausted and len(in_flight) < workers * 2:
                if deadline and time.monotonic() >= deadline:
                    total = f" of {len(items)}" if hasattr(items, "__len__") else ""
                    log.warning("--max-runtime reached; stopping after %d%s. "
                                "Run again to continue.", submitted, total)
                    exhausted = True
                    break
                item = next(pending, None)
                if item is None:
                    exhausted = True
                    break
                in_flight[pool.submit(fn, item)] = item
                submitted += 1
            if not in_flight:
                return
            done, _ = wait(in_flight, return_when=FIRST_COMPLETED)
            for fut in done:
                item = in_flight.pop(fut)
                exc = fut.exception()
                yield item, (None if exc else fut.result()), exc
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


class Progress:
    """Logs throughput and ETA at most every `interval` seconds."""

    def __init__(self, total, label, interval=30):
        self.total, self.label, self.interval = total, label, interval
        self.start = self.last = time.monotonic()

    def log(self, i, failed):
        t = time.monotonic()
        if t - self.last < self.interval and i != self.total:
            return
        self.last = t
        elapsed = t - self.start
        rate = i / elapsed if elapsed else 0
        eta = (self.total - i) / rate if rate else 0
        log.info("%s: %d/%d (failed %d) %.1f msg/s, ETA %dh%02dm",
                 self.label, i, self.total, failed, rate, eta // 3600, eta % 3600 // 60)


def s3_client(args):
    session = boto3.Session(profile_name=args.profile, region_name=args.region)
    config = Config(
        max_pool_connections=max(10, args.workers + 2),
        retries={"max_attempts": 8, "mode": "adaptive"},
    )
    return session.client("s3", config=config)


def check_bucket(s3, bucket):
    try:
        s3.head_bucket(Bucket=bucket)
    except ClientError as e:
        sys.exit(f"Cannot access bucket '{bucket}': {e}")


class GmailRateLimiter:
    """Spaces Gmail requests evenly across all worker threads and adapts to the quota.

    Gmail's per-user quota is measured in units per minute (6,000 by default for new
    projects), and downloading a full raw message costs far more units than metadata
    calls, so the safe rate can't be known up front. The limiter learns it:

    - On a quota error, every worker pauses together and the rate drops by 30%.
      Errors from requests already in flight during that pause are ignored, so one
      burst counts as one event.
    - After each minute without quota errors, the rate rises by 5%, up to `max_rate`.
    - The rate reached is saved in the state database, and the next run starts there.
    """

    MIN_RATE = 0.2

    def __init__(self, rate, max_rate=None):
        self.rate = float(rate)
        self.max_rate = float(max_rate or rate)
        self.lock = threading.Lock()
        self.next_slot = 0.0
        self.paused_until = 0.0
        self.ignore_errors_until = 0.0
        self.last_change = time.monotonic()

    def acquire(self):
        with self.lock:
            now = time.monotonic()
            if self.rate < self.max_rate and now - self.last_change >= 60:
                self.rate = min(self.max_rate, self.rate * 1.05)
                self.last_change = now
            slot = max(now, self.next_slot, self.paused_until)
            self.next_slot = slot + 1 / self.rate
        if slot > now:
            time.sleep(slot - now)

    def quota_exceeded(self, pause):
        """Pause all workers for `pause` seconds and lower the rate (once per burst)."""
        with self.lock:
            now = time.monotonic()
            if now < self.ignore_errors_until:
                return  # a request sent before the last pause; already handled
            self.paused_until = now + pause
            # Requests in flight finish within a few seconds of the pause starting.
            self.ignore_errors_until = now + pause + 5
            self.rate = max(self.MIN_RATE, self.rate * 0.7)
            self.last_change = now + pause
            rate = self.rate
        log.warning("Gmail quota reached; pausing all workers for %.0fs, then %.2f requests/s",
                    pause, rate)


# Replaced by configure_gmail_rate() with the --rate setting and the learned rate.
gmail_limiter = GmailRateLimiter(40)


def configure_gmail_rate(db, args):
    """Start at the rate the last run ended at (if any), capped by --rate."""
    global gmail_limiter
    learned = meta_get(db, "gmail_rate")
    start = min(args.rate, float(learned) * 1.1) if learned else args.rate
    gmail_limiter = GmailRateLimiter(start, max_rate=args.rate)
    log.info("Gmail rate: starting at %.2f requests/s%s (max %.0f)", start,
             " (learned from previous runs)" if learned else "", args.rate)


def save_gmail_rate(db):
    meta_set(db, "gmail_rate", f"{gmail_limiter.rate:.3f}")


def is_quota_error(e):
    content = (e.content or b"").lower()
    return e.resp.status == 429 or (
        e.resp.status == 403
        and (b"ratelimitexceeded" in content or b"quota exceeded" in content)
    )


def gmail_call(request, retries=6, quota_retries=12):
    """Execute a Gmail API request through the shared rate limiter.

    Quota errors pause all workers (up to a minute, since Gmail's quota is per minute)
    and are retried up to `quota_retries` times. 5xx and network errors use
    exponential backoff with jitter, up to `retries` times.
    """
    errors = quota_errors = 0
    while True:
        gmail_limiter.acquire()
        try:
            return request.execute()
        except HttpError as e:
            if is_quota_error(e):
                quota_errors += 1
                if quota_errors > quota_retries:
                    raise
                gmail_limiter.quota_exceeded(min(10 * 2 ** (quota_errors - 1), 60) + random.random())
                continue
            if e.resp.status not in (500, 502, 503, 504) or errors >= retries:
                raise
            reason = f"HTTP {e.resp.status}"
        except (OSError, httplib2.HttpLib2Error) as e:  # timeouts, resets, DNS, TLS
            if errors >= retries:
                raise
            reason = type(e).__name__
        errors += 1
        delay = min(2 ** errors, 32) + random.random()
        log.warning("Gmail API %s, retrying in %.0fs", reason, delay)
        time.sleep(delay)


# --------------------------------------------------------------------------- #
# archive
# --------------------------------------------------------------------------- #

def list_messages(gmail, db, query, relist=False):
    """Add message IDs from Gmail to the messages table.

    The first listing walks every page and can be resumed via the saved page token.
    After it completes, later runs list newest-first and stop at the first page with no
    new IDs, so new mail is picked up quickly. `relist` forces a full listing again
    (e.g. after importing old mail, which Gmail lists by its original date).
    """
    if meta_get(db, "listing_query") != query:
        meta_set(db, "listing_query", query)
        meta_set(db, "listing_page_token", None)
        meta_set(db, "listing_complete", None)
    incremental = meta_get(db, "listing_complete") == query and not relist
    page_token = None if incremental else meta_get(db, "listing_page_token")
    listed = new = 0
    last_log = time.monotonic()
    while True:
        resp = gmail_call(
            gmail.users().messages().list(
                userId="me", q=query or None, pageToken=page_token, maxResults=500
            )
        )
        msgs = resp.get("messages", [])
        before = db.total_changes
        db.executemany(
            "INSERT OR IGNORE INTO messages (id, thread_id) VALUES (?, ?)",
            [(m["id"], m.get("threadId")) for m in msgs],
        )
        page_new = db.total_changes - before
        listed += len(msgs)
        new += page_new
        page_token = resp.get("nextPageToken")
        if not incremental:
            meta_set(db, "listing_page_token", page_token)  # also commits
        db.commit()
        if time.monotonic() - last_log >= 10:
            log.info("Listed %d message IDs (%d new)", listed, new)
            last_log = time.monotonic()
        if not page_token or (incremental and page_new == 0):
            break
    meta_set(db, "listing_complete", query)
    log.info("Listing done: %d message IDs checked, %d new", listed, new)


def s3_key_for(prefix, msg_id, internal_date_ms):
    dt = datetime.fromtimestamp(internal_date_ms / 1000, tz=timezone.utc)
    return f"{prefix.rstrip('/')}/{dt:%Y/%m}/{msg_id}.eml"


def deadline_for(args):
    return time.monotonic() + args.max_runtime * 60 if args.max_runtime else None


class DedupeIndex:
    """Thread-safe index of archived content, used to skip duplicate messages.

    A message is a duplicate if another Gmail message with the same SHA-256 (identical
    raw content) or, unless disabled, the same Message-ID header was already archived.
    """

    def __init__(self, db, by_message_id):
        self.by_message_id = by_message_id
        self.lock = threading.Lock()
        self.sha = {}
        self.mid = {}
        for r in db.execute(
            "SELECT id, s3_key, sha256, message_id_header FROM messages "
            "WHERE archived_at IS NOT NULL AND duplicate_of IS NULL"
        ):
            self.sha[r["sha256"]] = (r["id"], r["s3_key"])
            if r["message_id_header"]:
                self.mid[r["message_id_header"]] = (r["id"], r["s3_key"])

    def claim(self, msg_id, digest, message_id, key):
        """Return (original_id, original_key) if a duplicate, else register this message."""
        with self.lock:
            hit = self.sha.get(digest)
            if not hit and self.by_message_id and message_id:
                hit = self.mid.get(message_id)
            if hit and hit[0] != msg_id:
                return hit
            self.sha[digest] = (msg_id, key)
            if message_id:
                self.mid[message_id] = (msg_id, key)
            return None

    def release(self, msg_id, digest, message_id):
        """Forget a claim whose upload failed, so a later copy can be uploaded instead."""
        with self.lock:
            if self.sha.get(digest, (None,))[0] == msg_id:
                del self.sha[digest]
            if message_id and self.mid.get(message_id, (None,))[0] == msg_id:
                del self.mid[message_id]


def message_id_header(raw):
    headers = email.parser.BytesHeaderParser().parsebytes(raw)
    value = headers.get("Message-ID") or headers.get("Message-Id") or ""
    return str(value).strip() or None


def s3_has_object(s3, bucket, key, digest):
    """True if `key` already exists in S3 with the same SHA-256 (e.g. from a previous run)."""
    try:
        head = s3.head_object(Bucket=bucket, Key=key)
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            return False
        raise
    return head.get("Metadata", {}).get("sha256") == digest


def store_message(args, s3, dedupe, msg_id, raw, thread_id, internal_date, labels,
                  force_upload=False):
    """Upload one raw message to S3 unless it is a duplicate or already there.

    Returns a dict whose "outcome" is "uploaded", "in_s3" (identical object already
    there) or "duplicate" (same content as another archived message; not uploaded).
    `force_upload` skips the "already in S3" check, for objects that failed verification.
    """
    digest = hashlib.sha256(raw).hexdigest()
    key = s3_key_for(args.prefix, msg_id, internal_date)
    message_id = message_id_header(raw)
    result = dict(thread_id=thread_id, internal_date=internal_date, key=key,
                  sha256=digest, size=len(raw), message_id=message_id, duplicate_of=None,
                  storage_class=None)

    original = dedupe.claim(msg_id, digest, message_id, key)
    if original:
        result.update(outcome="duplicate", duplicate_of=original[0], key=original[1])
        return result

    try:
        if not force_upload and s3_has_object(s3, args.bucket, key, digest):
            result["outcome"] = "in_s3"
            return result

        put = dict(
            Bucket=args.bucket,
            Key=key,
            Body=raw,
            ContentType="message/rfc822",
            ChecksumSHA256=base64.b64encode(bytes.fromhex(digest)).decode(),
            Metadata={
                "gmail-id": msg_id,
                "gmail-thread-id": thread_id or "",
                "gmail-internal-date": str(internal_date),
                "gmail-labels": metadata_ascii(",".join(labels))[:1500],
                "sha256": digest,
            },
        )
        if args.kms_key_id:
            put.update(ServerSideEncryption="aws:kms", SSEKMSKeyId=args.kms_key_id)
        else:
            put.update(ServerSideEncryption="AES256")
        if args.storage_class:
            put["StorageClass"] = args.storage_class
        s3.put_object(**put)
        result["storage_class"] = args.storage_class or "STANDARD"
    except Exception:
        dedupe.release(msg_id, digest, message_id)
        raise
    result["outcome"] = "uploaded"
    return result


def metadata_ascii(value):
    """S3 user metadata must be ASCII; Takeout label names can contain any characters."""
    return value.encode("ascii", "backslashreplace").decode("ascii")


def archive_one(args, s3, gmail, dedupe, msg_id, force_upload=False):
    """Download one message from Gmail and store it in S3. Runs in a worker thread."""
    msg = gmail_call(gmail.get().users().messages().get(
        userId="me", id=msg_id, format="raw", fields="id,threadId,internalDate,labelIds,raw"))
    raw = base64.urlsafe_b64decode(msg["raw"])
    return store_message(args, s3, dedupe, msg_id, raw, msg.get("threadId"),
                         int(msg.get("internalDate", 0)), msg.get("labelIds", []), force_upload)


def record_stored(db, msg_id, r, source):
    """Record a store_message() result in the state database (main thread only)."""
    db.execute(
        "UPDATE messages SET thread_id=COALESCE(?, thread_id), internal_date=?, s3_key=?, "
        "sha256=?, size=?, message_id_header=?, duplicate_of=?, archived_at=?, error=NULL, "
        "verified_at=NULL, verify_error=NULL, attachments_at=NULL, attachments_error=NULL, "
        "storage_class=COALESCE(?, storage_class), "
        "source=? WHERE id=?",
        (r["thread_id"], r["internal_date"], r["key"], r["sha256"], r["size"],
         r["message_id"], r["duplicate_of"], now(), r["storage_class"], source, msg_id),
    )


def requeue_orphaned_duplicates(db):
    """A duplicate is only safe while its original is archived. If the original's upload
    failed (or the run stopped first), put the duplicate back in the queue."""
    orphans = db.execute(
        "UPDATE messages SET archived_at=NULL, duplicate_of=NULL, s3_key=NULL, verified_at=NULL "
        "WHERE trashed_at IS NULL AND deleted_at IS NULL AND duplicate_of IN "
        "(SELECT id FROM messages WHERE archived_at IS NULL)"
    ).rowcount
    db.commit()
    if orphans:
        log.warning("%d duplicates re-queued because their original is not archived", orphans)


def cmd_archive(args):
    db = open_db(args.db)
    s3 = s3_client(args)
    check_bucket(s3, args.bucket)
    creds = gmail_credentials(args.credentials, SCOPE_READONLY, TOKEN_READONLY)
    configure_gmail_rate(db, args)

    service = build("gmail", "v1", credentials=creds, cache_discovery=False)
    list_messages(service, db, args.query, args.relist)

    sql = (
        "SELECT id, verify_error FROM messages "
        "WHERE (archived_at IS NULL OR verify_error IS NOT NULL) AND trashed_at IS NULL "
        "AND deleted_at IS NULL "
        f"AND (error IS NULL OR error != '{NOT_FOUND}') ORDER BY id"
    )
    rows = db.execute(sql).fetchall()
    if args.newer_than:
        # Only archive mail received in the last N days; older mail is handled by prune.
        recent = list_ids(service, db, " ".join(filter(None, [args.query, f"newer_than:{args.newer_than}d"])))
        rows = [r for r in rows if r["id"] in recent]
        log.info("--newer-than %d: %d of the queued messages are recent enough to archive",
                 args.newer_than, len(rows))
    if args.limit:
        rows = rows[:args.limit]
    pending = [r["id"] for r in rows]
    # The S3 copy of these failed verification, so it must be replaced even though it exists.
    reupload = {r["id"] for r in rows if r["verify_error"]}
    log.info("%d messages to archive with %d workers", len(pending), args.workers)

    gmail = ThreadLocalGmail(creds)
    dedupe = DedupeIndex(db, by_message_id=not args.no_dedupe_message_id)
    progress = Progress(len(pending), "Archive")
    counts = {"uploaded": 0, "in_s3": 0, "duplicate": 0}
    failed = 0
    results = run_parallel(lambda m: archive_one(args, s3, gmail, dedupe, m, m in reupload),
                           pending, args.workers, deadline_for(args))
    try:
        for i, (msg_id, r, err) in enumerate(results, 1):
            if err is None:
                record_stored(db, msg_id, r, "gmail-api")
                counts[r["outcome"]] += 1
                if r["outcome"] == "duplicate":
                    log.debug("Duplicate %s of %s; not uploaded", msg_id, r["duplicate_of"])
            else:
                if isinstance(err, HttpError) and err.resp.status == 404:
                    msg = NOT_FOUND  # deleted from Gmail since listing; nothing to archive
                else:
                    msg = f"{type(err).__name__}: {err}"[:500]
                db.execute("UPDATE messages SET error=? WHERE id=?", (msg, msg_id))
                failed += 1
                log.error("Failed %s: %s", msg_id, msg)
            if i % 200 == 0:
                db.commit()
            progress.log(i, failed)
    finally:
        # Runs on Ctrl+C / SIGTERM too, so recorded progress is never lost.
        results.close()  # stop the worker pool
        db.commit()
        requeue_orphaned_duplicates(db)
        save_gmail_rate(db)

    log.info(
        "Archive finished: %d uploaded, %d already in S3, %d duplicates skipped, %d failed",
        counts["uploaded"], counts["in_s3"], counts["duplicate"], failed,
    )
    print_summary(db)


# --------------------------------------------------------------------------- #
# import (Google Takeout)
# --------------------------------------------------------------------------- #

# Each message in a Takeout mbox starts with "From <X-GM-MSGID>@xxx <date>". The
# number is the Gmail message ID in decimal; the Gmail API uses the same ID in hex.
TAKEOUT_FROM = re.compile(rb"^From (\d+)@xxx (.*?)\r?\n?$")
# Labels whose messages the API listing excludes, so the import skips them too.
SKIP_LABELS = {"spam", "trash", "chat", "chats"}
MBOXRD_ESCAPE = re.compile(rb"^>(>*From )")


def takeout_files(paths):
    """Expand the --takeout paths into a sorted list of .mbox/.zip/.tgz files."""
    files = []
    for path in paths:
        if os.path.isdir(path):
            for root, _, names in os.walk(path):
                files += [os.path.join(root, n) for n in sorted(names)
                          if n.lower().endswith((".mbox", ".zip", ".tgz", ".tar.gz"))]
        elif os.path.exists(path):
            files.append(path)
        else:
            sys.exit(f"Takeout path not found: {path}")
    return files


def takeout_sources(files):
    """Yield (label, binary stream, file on disk, index) for every .mbox in `files`.

    Reads .mbox files directly and Takeout .zip/.tgz archives without extracting them.
    The file on disk's tell() gives progress, also through compressed archives.
    """
    for index, path in enumerate(files):
        lower = path.lower()
        with open(path, "rb") as raw:
            if lower.endswith(".mbox"):
                yield path, raw, raw, index
            elif lower.endswith(".zip"):
                with zipfile.ZipFile(raw) as zf:
                    for name in zf.namelist():
                        if name.lower().endswith(".mbox"):
                            with zf.open(name) as member:
                                yield f"{path}:{name}", member, raw, index
            elif lower.endswith((".tgz", ".tar.gz")):
                with tarfile.open(fileobj=raw, mode="r|gz") as tf:
                    for member in tf:
                        if member.isfile() and member.name.lower().endswith(".mbox"):
                            yield f"{path}:{member.name}", tf.extractfile(member), raw, index
            else:
                log.warning("Skipping %s: not an .mbox, .zip or .tgz file", path)


def iter_mbox(stream):
    """Yield (from_line, raw message bytes) from an mbox stream, one message at a time.

    Handles the mboxrd ">From " escaping Takeout uses and drops the blank line that
    separates messages. Memory use is one message at a time.
    """
    from_line, lines, prev_blank = None, [], True
    for line in stream:
        if line.startswith(b"From ") and (prev_blank or TAKEOUT_FROM.match(line)):
            if from_line is not None:
                yield from_line, finish_mbox_message(lines)
            from_line, lines = line, []
        elif from_line is not None:
            lines.append(MBOXRD_ESCAPE.sub(rb"\1", line))
        prev_blank = line in (b"\n", b"\r\n")
    if from_line is not None:
        yield from_line, finish_mbox_message(lines)


def finish_mbox_message(lines):
    raw = b"".join(lines)
    if raw.endswith(b"\r\n\r\n"):
        return raw[:-2]
    if raw.endswith(b"\n\n"):
        return raw[:-1]
    return raw


def raw_header(raw, name):
    """Return a header's value from raw message bytes, decoded to text.

    Reads the bytes directly so UTF-8 label names survive (the email parser replaces
    non-ASCII bytes), unfolds continuation lines and decodes =?UTF-8?...?= words.
    """
    head = raw.split(b"\r\n\r\n", 1)[0].split(b"\n\n", 1)[0]
    m = re.search(rb"(?im)^" + re.escape(name.encode()) + rb":[ \t]*(.*(?:\r?\n[ \t].*)*)", head)
    if not m:
        return ""
    text = re.sub(rb"\r?\n[ \t]+", b" ", m.group(1)).strip().decode("utf-8", "replace")
    try:
        return str(email.header.make_header(email.header.decode_header(text)))
    except (email.errors.HeaderParseError, LookupError, UnicodeDecodeError):
        return text


def parse_takeout_message(from_line, raw):
    """Return (gmail_id or None, thread_id, labels, internal_date_ms) for a Takeout message."""
    m = TAKEOUT_FROM.match(from_line)
    gmail_id = format(int(m.group(1)), "x") if m else None
    headers = email.parser.BytesHeaderParser().parsebytes(raw)
    thrid = raw_header(raw, "X-GM-THRID")
    thread_id = format(int(thrid), "x") if thrid.isdigit() else None
    labels = [lab.strip() for lab in raw_header(raw, "X-Gmail-Labels").split(",") if lab.strip()]
    internal_date = 0
    try:
        if m:
            dt = datetime.strptime(m.group(2).decode().strip(), "%a %b %d %H:%M:%S %z %Y")
            internal_date = int(dt.timestamp() * 1000)
    except ValueError:
        pass
    if not internal_date and headers.get("Date"):
        try:
            internal_date = int(email.utils.parsedate_to_datetime(headers["Date"]).timestamp() * 1000)
        except (TypeError, ValueError):
            pass
    return gmail_id, thread_id, labels, max(internal_date, 0)


def check_takeout_ids(files, known, sample_size=2000):
    """Return (matching, checked) for the first `sample_size` messages that have an ID."""
    matched = checked = 0
    for _, stream, _, _ in takeout_sources(files):
        for from_line, raw in iter_mbox(stream):
            gmail_id, _, labels, _ = parse_takeout_message(from_line, raw)
            if not gmail_id or SKIP_LABELS & {lab.lower() for lab in labels}:
                continue
            checked += 1
            matched += gmail_id in known
            if checked >= sample_size:
                return matched, checked
    return matched, checked


def cmd_import(args):
    db = open_db(args.db)
    if not args.dry_run:
        s3 = s3_client(args)
        check_bucket(s3, args.bucket)

    # Snapshot of what the state database already knows (one row per Gmail ID).
    known = {r["id"]: (r["archived_at"] is not None, r["verify_error"] is not None,
                       r["trashed_at"] is not None or r["deleted_at"] is not None)
             for r in db.execute(
                 "SELECT id, archived_at, verify_error, trashed_at, deleted_at FROM messages")}
    listed = len(known)
    stats = dict(messages=0, skipped_label=0, no_id=0, already=0, matched=0, new=0)
    files = takeout_files(args.takeout)
    sizes = [os.path.getsize(f) for f in files]
    total_bytes = sum(sizes)
    position = {"raw": None, "index": 0}

    def bytes_done():
        try:
            current = position["raw"].tell() if position["raw"] else 0
        except (OSError, ValueError):  # file already closed
            current = 0
        return sum(sizes[:position["index"]]) + current

    def candidates():
        """Parse the export and yield messages that still need archiving."""
        for label, stream, raw_file, index in takeout_sources(files):
            log.info("Reading %s", label)
            position.update(raw=raw_file, index=index)
            for from_line, raw in iter_mbox(stream):
                stats["messages"] += 1
                gmail_id, thread_id, labels, internal_date = parse_takeout_message(from_line, raw)
                if SKIP_LABELS & {lab.lower() for lab in labels}:
                    stats["skipped_label"] += 1
                    continue
                if not gmail_id:
                    stats["no_id"] += 1
                    continue
                state = known.get(gmail_id)
                if state is None:
                    stats["new"] += 1
                elif state[0] and not state[1] or state[2]:
                    stats["already"] += 1  # archived (and not failed verify) or trashed
                    continue
                else:
                    stats["matched"] += 1
                if args.limit and stats["matched"] + stats["new"] > args.limit:
                    return
                yield gmail_id, raw, thread_id, labels, internal_date, bool(state and state[1])

    if args.dry_run:
        last_log = time.monotonic()
        for _ in candidates():
            if time.monotonic() - last_log >= 30:
                last_log = time.monotonic()
                log.info("Scanned %d messages (%.0f%% of the export)",
                         stats["messages"], 100 * bytes_done() / max(total_bytes, 1))
        seen = stats["already"] + stats["matched"] + stats["new"]
        match = f"{(stats['already'] + stats['matched']) / seen:.1%}" if seen else "n/a"
        print(
            "\nTakeout dry run (nothing uploaded)\n"
            f"  export size:             {human_bytes(total_bytes)}\n"
            f"  messages in export:      {stats['messages']}\n"
            f"  skipped spam/trash/chat: {stats['skipped_label']}\n"
            f"  without a Gmail ID:      {stats['no_id']}\n"
            f"  already archived:        {stats['already']}\n"
            f"  to import, listed:       {stats['matched']}\n"
            f"  to import, not listed:   {stats['new']} (newer than the listing, or unmatched)\n"
            f"  match rate:              {match} of messages match the state database"
        )
        return

    # Safety check before anything is uploaded: Takeout IDs must match the API listing,
    # or cleanup (which trashes by ID) and the API workflow wouldn't line up with it.
    if listed and not args.allow_unmatched:
        matched, sample = check_takeout_ids(files, known)
        if sample and matched / sample < 0.9:
            sys.exit(
                f"Only {matched / sample:.0%} of the first {sample} Takeout messages match the "
                "Gmail IDs in the state database, so nothing was uploaded. Check that --db is "
                "the current state database (use --sync-state), or pass --allow-unmatched."
            )
        log.info("ID check: %d of the first %d Takeout messages match the state database",
                 matched, sample)

    dedupe = DedupeIndex(db, by_message_id=not args.no_dedupe_message_id)
    counts = {"uploaded": 0, "in_s3": 0, "duplicate": 0}
    failed = 0
    start = last_log = time.monotonic()
    def store(item):
        gmail_id, raw, thread_id, labels, internal_date, force = item
        return store_message(args, s3, dedupe, gmail_id, raw, thread_id, internal_date,
                             labels, force)

    results = run_parallel(store, candidates(), args.workers, deadline_for(args))
    try:
        for i, (item, r, err) in enumerate(results, 1):
            gmail_id = item[0]
            if err is None:
                db.execute("INSERT OR IGNORE INTO messages (id) VALUES (?)", (gmail_id,))
                record_stored(db, gmail_id, r, "takeout")
                counts[r["outcome"]] += 1
            else:
                failed += 1
                log.error("Failed %s: %s: %s", gmail_id, type(err).__name__, err)
            if i % 200 == 0:
                db.commit()
            t = time.monotonic()
            if t - last_log >= 30:
                last_log = t
                done, read = sum(counts.values()), bytes_done()
                eta = (t - start) * (total_bytes - read) / read if read else 0
                log.info("Import: %.0f%% of export read, %d stored (%d uploaded, %d duplicates), "
                         "%d already archived, %d failed, %.1f msg/s, ETA %dh%02dm",
                         100 * read / max(total_bytes, 1), done, counts["uploaded"],
                         counts["duplicate"], stats["already"], failed, done / (t - start),
                         eta // 3600, eta % 3600 // 60)
    finally:
        results.close()  # stop the worker pool
        db.commit()

    log.info(
        "Import finished: %d uploaded, %d already in S3, %d duplicates skipped, %d failed; "
        "%d already archived, %d spam/trash/chat skipped, %d without a Gmail ID",
        counts["uploaded"], counts["in_s3"], counts["duplicate"], failed,
        stats["already"], stats["skipped_label"], stats["no_id"],
    )
    print_summary(db)


# --------------------------------------------------------------------------- #
# verify
# --------------------------------------------------------------------------- #

def cmd_verify(args):
    db = open_db(args.db)
    s3 = s3_client(args)
    check_bucket(s3, args.bucket)

    sql = (
        "SELECT id, s3_key, sha256, size FROM messages "
        "WHERE archived_at IS NOT NULL AND duplicate_of IS NULL"
    )
    if not args.reverify:
        sql += " AND verified_at IS NULL"
    rows = db.execute(sql).fetchall()
    log.info("%d archived messages to verify", len(rows))

    def check(r):
        obj = s3.get_object(Bucket=args.bucket, Key=r["s3_key"])
        h = hashlib.sha256()
        size = 0
        for chunk in obj["Body"].iter_chunks(1024 * 1024):
            h.update(chunk)
            size += len(chunk)
        if h.hexdigest() != r["sha256"]:
            return f"sha256 mismatch (expected {r['sha256']}, got {h.hexdigest()})"
        if size != r["size"]:
            return f"size mismatch (expected {r['size']}, got {size})"
        return None

    progress = Progress(len(rows), "Verify")
    ok = bad = 0
    results = run_parallel(check, rows, args.workers, deadline_for(args))
    try:
        for i, (r, mismatch, exc) in enumerate(results, 1):
            err = mismatch or (exc and f"{type(exc).__name__}: {exc}"[:500])
            if err:
                bad += 1
                log.error("Verify FAILED %s: %s", r["id"], err)
                db.execute(
                    "UPDATE messages SET verified_at=NULL, verify_error=? WHERE id=?",
                    (err, r["id"]),
                )
            else:
                ok += 1
                db.execute(
                    "UPDATE messages SET verified_at=?, verify_error=NULL WHERE id=?",
                    (now(), r["id"]),
                )
            if i % 200 == 0:
                db.commit()
            progress.log(i, bad)
    finally:
        results.close()  # stop the worker pool
        db.commit()

    # Duplicates were not uploaded; they are verified when their original is.
    db.execute(
        "UPDATE messages SET verified_at = "
        "(SELECT o.verified_at FROM messages o WHERE o.id = messages.duplicate_of) "
        "WHERE duplicate_of IS NOT NULL AND archived_at IS NOT NULL"
    )
    db.commit()

    log.info("Verify finished: %d OK, %d failed", ok, bad)
    print_summary(db)
    if bad:
        sys.exit(1)


# --------------------------------------------------------------------------- #
# attachments
# --------------------------------------------------------------------------- #

UNSAFE_FILENAME = re.compile(r'[\x00-\x1f\x7f/\\]')


def attachment_filename(part, index, used):
    """A safe, unique (within one message) file name for an attachment part."""
    name = part.get_filename() or ""
    try:  # some clients send RFC 2047 encoded-words in the filename parameter
        name = str(email.header.make_header(email.header.decode_header(name)))
    except (email.errors.HeaderParseError, LookupError, UnicodeError, ValueError):
        pass
    name = UNSAFE_FILENAME.sub("_", name).strip().lstrip(".")
    if not name:
        ext = mimetypes.guess_extension(part.get_content_type()) or ".bin"
        name = f"attachment-{index}{ext}"
    stem, ext = os.path.splitext(name)
    if len(name.encode()) > 200:  # keep S3 keys well under the 1,024-byte limit
        stem = stem.encode()[:200 - len(ext.encode())].decode(errors="ignore")
        name = stem + ext
    candidate, n = name, 2
    while candidate.lower() in used:
        candidate = f"{stem}-{n}{ext}"
        n += 1
    used.add(candidate.lower())
    return candidate


def iter_attachments(raw):
    """Yield (filename, content_type, payload) for each attachment in a raw message.

    An attachment is any non-multipart part with a file name or an "attachment"
    disposition, including inline images that carry a file name. Attachments of
    attached emails are extracted too.
    """
    msg = email.message_from_bytes(raw)
    used = set()
    index = 0
    for part in msg.walk():
        if part.is_multipart():
            continue
        if not part.get_filename() and part.get_content_disposition() != "attachment":
            continue
        payload = part.get_payload(decode=True)
        if payload is None:
            continue
        index += 1
        yield attachment_filename(part, index, used), part.get_content_type(), payload


def attachment_key(prefix, msg_id, internal_date_ms, filename):
    dt = datetime.fromtimestamp(internal_date_ms / 1000, tz=timezone.utc)
    return f"{prefix.rstrip('/')}/{dt:%Y/%m}/{msg_id}/{filename}"


# Extensions the mimetypes module may not know, or maps to a non-media type.
MEDIA_EXTENSIONS = {
    "photos": {".heic", ".heif", ".jpg", ".jpeg", ".png", ".gif", ".webp", ".bmp",
               ".tif", ".tiff", ".dng", ".cr2", ".nef", ".arw"},
    "videos": {".mov", ".mp4", ".m4v", ".avi", ".mkv", ".wmv", ".3gp", ".3g2", ".mts",
               ".webm", ".mpg", ".mpeg"},
    "audio": {".mp3", ".m4a", ".aac", ".wav", ".amr", ".ogg", ".oga", ".opus", ".flac",
              ".wma", ".aif", ".aiff", ".caf"},
}
GENERIC_CONTENT_TYPES = {"", "application/octet-stream", "application/x-download",
                         "application/download", "application/force-download"}


def media_kind(content_type, filename):
    """'photos', 'videos', 'audio' or None, from the MIME type (or the file extension
    when the sender used a generic type such as application/octet-stream)."""
    content_type = (content_type or "").lower().split(";")[0].strip()
    if content_type in GENERIC_CONTENT_TYPES:
        ext = os.path.splitext(filename or "")[1].lower()
        for kind, exts in MEDIA_EXTENSIONS.items():
            if ext in exts:
                return kind
        content_type = (mimetypes.guess_type(filename or "")[0] or "").lower()
    major = content_type.split("/")[0]
    return {"image": "photos", "video": "videos", "audio": "audio"}.get(major)


def attachment_prefix(args, content_type, filename):
    """S3 prefix for an attachment: photos, videos and audio each get their own."""
    kind = media_kind(content_type, filename)
    return {"photos": args.photos_prefix, "videos": args.videos_prefix,
            "audio": args.audio_prefix}.get(kind, args.attachments_prefix)


def read_archived(args, s3, r):
    """Raw bytes of an archived message from S3, checked against its SHA-256."""
    raw = s3.get_object(Bucket=args.bucket, Key=r["s3_key"])["Body"].read()
    if hashlib.sha256(raw).hexdigest() != r["sha256"]:
        raise ValueError("archived object no longer matches its SHA-256; run verify")
    return raw


def extract_attachments(args, s3, r):
    """Download one archived message from S3 and upload its attachments. Worker thread."""
    return save_attachments(args, s3, r["id"], r["internal_date"] or 0, read_archived(args, s3, r))


def save_attachments(args, s3, msg_id, internal_date, raw):
    """Upload each attachment of a raw message to S3; return a list of records."""
    saved = []
    for filename, content_type, payload in iter_attachments(raw):
        digest = hashlib.sha256(payload).hexdigest()
        key = attachment_key(attachment_prefix(args, content_type, filename),
                             msg_id, internal_date, filename)
        storage_class = args.storage_class or "STANDARD"
        if s3_has_object(s3, args.bucket, key, digest):
            storage_class = None  # uploaded by an earlier run; class unknown here
        else:
            put = dict(
                Bucket=args.bucket,
                Key=key,
                Body=payload,
                ContentType=content_type,
                ChecksumSHA256=base64.b64encode(bytes.fromhex(digest)).decode(),
                Metadata={
                    "gmail-id": msg_id,
                    "gmail-internal-date": str(internal_date),
                    "filename": metadata_ascii(filename)[:1000],
                    "sha256": digest,
                },
            )
            if args.kms_key_id:
                put.update(ServerSideEncryption="aws:kms", SSEKMSKeyId=args.kms_key_id)
            else:
                put.update(ServerSideEncryption="AES256")
            if args.storage_class:
                put["StorageClass"] = args.storage_class
            s3.put_object(**put)
        saved.append(dict(key=key, filename=filename, content_type=content_type,
                          size=len(payload), sha256=digest, storage_class=storage_class))
    return saved


def record_attachments(db, msg_id, saved):
    """Record a save_attachments() result in the state database (main thread only)."""
    db.execute("DELETE FROM attachments WHERE message_id=?", (msg_id,))
    db.executemany(
        "INSERT INTO attachments (message_id, s3_key, filename, content_type, "
        "size, sha256, storage_class) VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(msg_id, a["key"], a["filename"], a["content_type"], a["size"],
          a["sha256"], a["storage_class"]) for a in saved],
    )
    db.execute("UPDATE messages SET attachments_at=?, attachments_error=NULL WHERE id=?",
               (now(), msg_id))


def cmd_attachments(args):
    db = open_db(args.db)
    s3 = s3_client(args)
    check_bucket(s3, args.bucket)

    # Only originals: duplicates share their original's S3 object.
    sql = (
        "SELECT id, s3_key, sha256, internal_date FROM messages "
        "WHERE verified_at IS NOT NULL AND duplicate_of IS NULL AND attachments_at IS NULL "
        "ORDER BY internal_date"
    )
    if args.limit:
        sql += f" LIMIT {int(args.limit)}"
    rows = db.execute(sql).fetchall()
    log.info("%d verified messages to extract attachments from, under s3://%s/%s/",
             len(rows), args.bucket, args.attachments_prefix.rstrip("/"))

    progress = Progress(len(rows), "Attachments")
    found = nbytes = failed = 0
    results = run_parallel(lambda r: extract_attachments(args, s3, r), rows, args.workers,
                           deadline_for(args))
    try:
        for i, (r, saved, err) in enumerate(results, 1):
            if err is None:
                record_attachments(db, r["id"], saved)
                found += len(saved)
                nbytes += sum(a["size"] for a in saved)
            else:
                failed += 1
                msg = f"{type(err).__name__}: {err}"[:500]
                db.execute("UPDATE messages SET attachments_error=? WHERE id=?", (msg, r["id"]))
                log.error("Attachments failed %s: %s", r["id"], msg)
            if i % 200 == 0:
                db.commit()
            progress.log(i, failed)
    finally:
        results.close()  # stop the worker pool
        db.commit()

    # Duplicates have the same attachments as their original.
    db.execute(
        "UPDATE messages SET attachments_at = "
        "(SELECT o.attachments_at FROM messages o WHERE o.id = messages.duplicate_of) "
        "WHERE duplicate_of IS NOT NULL AND archived_at IS NOT NULL"
    )
    db.commit()

    log.info("Attachments finished: %d saved (%s) from %d messages, %d failed",
             found, human_bytes(nbytes), len(rows) - failed, failed)
    print_summary(db)
    if failed:
        sys.exit(1)


def move_object(args, s3, src, dst, storage_class, sha256):
    """Server-side copy src -> dst in the bucket, check the copy, then delete src.

    Metadata, content type and encryption are kept. If the run stops between the copy
    and the delete, the next run copies again and finishes the move.
    """
    copy = dict(Bucket=args.bucket, Key=dst, MetadataDirective="COPY",
                CopySource={"Bucket": args.bucket, "Key": src},
                ChecksumAlgorithm="SHA256")
    if args.kms_key_id:
        copy.update(ServerSideEncryption="aws:kms", SSEKMSKeyId=args.kms_key_id)
    else:
        copy.update(ServerSideEncryption="AES256")
    storage_class = args.storage_class or storage_class
    if storage_class and storage_class != "STANDARD":
        copy["StorageClass"] = storage_class
    src_head = s3.head_object(Bucket=args.bucket, Key=src)
    s3.copy_object(**copy)
    dst_head = s3.head_object(Bucket=args.bucket, Key=dst)
    expected = sha256 or src_head.get("Metadata", {}).get("sha256")
    if (dst_head["ContentLength"] != src_head["ContentLength"]
            or dst_head.get("Metadata", {}).get("sha256") != expected):
        raise ValueError(f"copy of {src} does not match the original; original kept")
    s3.delete_object(Bucket=args.bucket, Key=src)


def cmd_sort_media(args):
    """Move photos, videos and audio out of the attachments prefix into their own."""
    db = open_db(args.db)
    s3 = s3_client(args)
    check_bucket(s3, args.bucket)
    base = args.attachments_prefix.rstrip("/") + "/"
    known = {r["s3_key"]: r for r in db.execute(
        "SELECT s3_key, content_type, sha256 FROM attachments WHERE substr(s3_key, 1, ?) = ?",
        (len(base), base))}

    moves = []  # (src, dst, kind, size, storage_class, sha256)
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=args.bucket, Prefix=base):
        for obj in page.get("Contents", []):
            src = obj["Key"]
            row = known.get(src)
            kind = media_kind(row["content_type"] if row else "", src.rsplit("/", 1)[-1])
            if not kind:
                continue
            prefix = {"photos": args.photos_prefix, "videos": args.videos_prefix,
                      "audio": args.audio_prefix}[kind].rstrip("/")
            moves.append((src, f"{prefix}/{src[len(base):]}", kind, obj["Size"],
                          obj.get("StorageClass"), row["sha256"] if row else None))
    if args.limit:
        moves = moves[:args.limit]

    for kind in ("photos", "videos", "audio"):
        files = [m for m in moves if m[2] == kind]
        log.info("%s: %d files (%s) to move from s3://%s/%s to s3://%s/%s/", kind,
                 len(files), human_bytes(sum(m[3] for m in files)), args.bucket, base,
                 args.bucket, getattr(args, f"{kind}_prefix").rstrip("/"))
    if args.dry_run or not moves:
        log.info("Dry run: nothing moved." if args.dry_run else "Nothing to move.")
        return

    moved = failed = 0
    progress = Progress(len(moves), "Moving")
    results = run_parallel(lambda m: move_object(args, s3, m[0], m[1], m[4], m[5]),
                           moves, args.workers, deadline_for(args))
    try:
        for i, (m, _, err) in enumerate(results, 1):
            if err is None:
                db.execute("UPDATE attachments SET s3_key=? WHERE s3_key=?", (m[1], m[0]))
                moved += 1
            else:
                failed += 1
                log.error("Move failed %s: %s", m[0], err)
            if i % 200 == 0:
                db.commit()
            progress.log(i, failed)
    finally:
        results.close()
        db.commit()
    log.info("Sort finished: %d files moved, %d failed (kept in place)", moved, failed)
    if failed:
        sys.exit(1)


# --------------------------------------------------------------------------- #
# prune (old mail: save attachments, then delete from Gmail)
# --------------------------------------------------------------------------- #

# --------------------------------------------------------------------------- #
# photos-import (Google Photos Takeout -> S3)
# --------------------------------------------------------------------------- #

PHOTOS_ROOT = "Google Photos/"
# JSON files in a Photos Takeout that describe albums or the account, not one photo.
PHOTOS_NON_SIDECARS = {"metadata.json", "print-subscriptions.json", "shared_album_comments.json",
                       "user-generated-memory-titles.json"}
SIDECAR_DUP = re.compile(r"^(.*)\((\d+)\)$")


def photos_relpath(name):
    """Path below "Google Photos/" for a Takeout entry, or None if it isn't one."""
    name = name.replace("\\", "/")
    i = name.find(PHOTOS_ROOT)
    if i < 0:
        return None
    rel = name[i + len(PHOTOS_ROOT):]
    return rel if rel and not rel.endswith("/") else None


class PhotosTakeout:
    """The Google Photos entries of one Takeout .zip, or of an extracted Takeout folder.

    `entries` maps each path below "Google Photos/" to its size; `open(rel)` returns a
    binary stream. Zip members are read in place, without extracting the archive.
    """

    def __init__(self, path):
        self.path = path
        self.entries = {}
        self._names = {}
        self._zip = None
        if os.path.isdir(path):
            for root, _, names in os.walk(path):
                for n in names:
                    full = os.path.join(root, n)
                    rel = photos_relpath(os.path.relpath(full, path))
                    if rel:
                        self.entries[rel] = os.path.getsize(full)
                        self._names[rel] = full
        else:
            self._zip = zipfile.ZipFile(path)
            for info in self._zip.infolist():
                rel = photos_relpath(info.filename)
                if rel and not info.is_dir():
                    self.entries[rel] = info.file_size
                    self._names[rel] = info.filename

    def open(self, rel):
        if self._zip:
            return self._zip.open(self._names[rel])  # ZipFile allows reads from many threads
        return open(self._names[rel], "rb")

    def close(self):
        if self._zip:
            self._zip.close()


def photos_takeouts(paths):
    """Each --takeout path: a Takeout .zip, an extracted Takeout folder, or a folder of zips."""
    found = []
    for path in paths:
        if os.path.isdir(path):
            zips = sorted(os.path.join(root, n) for root, _, names in os.walk(path)
                          for n in names if n.lower().endswith(".zip"))
            found += zips or [path]
        elif path.lower().endswith(".zip"):
            found.append(path)
        elif os.path.exists(path):
            sys.exit(f"{path}: photos-import reads Takeout .zip files or extracted folders "
                     "(choose .zip as the Takeout file type)")
        else:
            sys.exit(f"Takeout path not found: {path}")
    return found


def parse_sidecar(raw):
    """(title, taken) from a Google Photos JSON sidecar, or None if it isn't one."""
    try:
        data = json.loads(raw)
    except (ValueError, UnicodeDecodeError):
        return None
    if not isinstance(data, dict):
        return None
    for field in ("photoTakenTime", "creationTime"):
        try:
            taken = int((data.get(field) or {}).get("timestamp"))
        except (TypeError, ValueError):
            continue
        if taken > 0:
            return data.get("title"), taken
    return None


def match_sidecar(entries, name):
    """Date taken for the media file `name`, from the sidecars of its album folder.

    entries: [(json file name, title, taken)]. Google names sidecars
    "<name>.json" or "<name>.supplemental-metadata.json", truncates long names to fit
    51 characters, writes "IMG(1).jpg"'s sidecar as "IMG.jpg(1).json", gives edited
    copies ("IMG-edited.jpg") no sidecar of their own, and none to the video half of a
    Live Photo ("IMG.MP4" next to "IMG.HEIC"). Returns None if nothing matches.
    """
    stem, ext = os.path.splitext(name)
    dup = None
    m = SIDECAR_DUP.match(stem)
    if m:
        stem, dup = m.group(1), m.group(2)
    if stem.lower().endswith("-edited"):
        stem = stem[:-len("-edited")]
    orig = (stem + ext).lower()
    full = orig + ".supplemental-metadata"
    best = None
    for json_name, title, taken in entries:
        base = json_name[:-len(".json")].lower()
        d = None
        m = SIDECAR_DUP.match(base)
        if m:
            base, d = m.group(1), m.group(2)
        if d != dup or not full.startswith(base) or len(base) < min(len(orig), 40):
            continue
        if best is None or len(base) > best[0]:
            best = (len(base), taken)
    if best:
        return best[1]
    # Fall back to the title (the original file name) when it is unique in the album.
    titled = {taken for _, title, taken in entries if (title or "").lower() == orig}
    if len(titled) == 1:
        return titled.pop()
    # The video half of a Live Photo: use the photo with the same stem.
    prefix = stem.lower() + "."
    same_stem = {taken for json_name, _, taken in entries
                 if json_name.lower().startswith(prefix)}
    return same_stem.pop() if len(same_stem) == 1 else None


class SidecarIndex:
    """Sidecars from the state database, loaded one album folder at a time."""

    def __init__(self, db):
        self.db = db
        self.cache = {}

    def taken(self, rel):
        folder, name = os.path.split(rel)
        if folder not in self.cache:
            self.cache[folder] = [
                (os.path.basename(r["path"]), r["title"], r["taken"]) for r in self.db.execute(
                    "SELECT path, title, taken FROM photo_sidecars WHERE folder=?", (folder,))]
        return match_sidecar(self.cache[folder], name)


def photo_key(args, rel, taken):
    """photos-library/YYYY/MM/<name>, or photos-library/undated/<album>/<name>."""
    prefix = args.photos_library_prefix.rstrip("/")
    folder, name = os.path.split(rel)
    if taken:
        dt = datetime.fromtimestamp(taken, tz=timezone.utc)
        return f"{prefix}/{dt:%Y/%m}/{name}"
    return f"{prefix}/undated/{UNSAFE_FILENAME.sub('_', folder) or '_'}/{name}"


def unique_photo_key(db, key, sha256, reserved):
    """`key`, or "<stem>-<first 8 of sha256><ext>" if another file already uses it."""
    taken_by = db.execute("SELECT sha256 FROM photos WHERE s3_key=? LIMIT 1", (key,)).fetchone()
    if (taken_by is None or taken_by[0] == sha256) and reserved.get(key, sha256) == sha256:
        return key
    stem, ext = os.path.splitext(key)
    return f"{stem}-{sha256[:8]}{ext}"


def photo_digest(takeout, rel):
    h = hashlib.sha256()
    with takeout.open(rel) as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def upload_photo(args, s3, takeout, rel, key, sha256, size, taken):
    """Upload one Takeout file to S3 and check its size. Worker thread."""
    extra = {
        "StorageClass": args.storage_class,
        "ContentType": mimetypes.guess_type(rel)[0] or "application/octet-stream",
        "ChecksumAlgorithm": "SHA256",
        "Metadata": {"sha256": sha256, "source": metadata_ascii(rel)[:1000],
                     "taken": str(taken or "")},
    }
    if args.kms_key_id:
        extra.update(ServerSideEncryption="aws:kms", SSEKMSKeyId=args.kms_key_id)
    else:
        extra["ServerSideEncryption"] = "AES256"
    with takeout.open(rel) as f:
        s3.upload_fileobj(f, args.bucket, key, ExtraArgs=extra)
    head = s3.head_object(Bucket=args.bucket, Key=key)
    if head["ContentLength"] != size or head.get("Metadata", {}).get("sha256") != sha256:
        raise ValueError(f"uploaded object s3://{args.bucket}/{key} does not match {rel}")


def import_photos_takeout(args, db, s3, takeout, sidecars, deadline):
    """Upload the new media files of one Takeout; return (uploaded, duplicates, failed).

    Only the main thread uses the database: workers share in-memory maps of what is
    already in S3, so a photo that is in several albums is uploaded once.
    """
    media = [rel for rel in sorted(takeout.entries) if not rel.lower().endswith((".json", ".html"))]
    done = {r[0] for r in db.execute("SELECT source FROM photos")}
    todo = [rel for rel in media if rel not in done]
    if args.limit:
        todo = todo[:args.limit]
    log.info("%s: %d media files, %d already imported, %d to import (%s)", takeout.path,
             len(media), len(media) - len([m for m in media if m not in done]), len(todo),
             human_bytes(sum(takeout.entries[r] for r in todo)))
    if args.dry_run or not todo:
        if todo:
            dated = sum(1 for rel in todo if sidecars.taken(rel))
            log.info("Dry run: %d of them have a date taken; the rest would go under "
                     "%s/undated/ until their sidecar shows up.", dated,
                     args.photos_library_prefix.rstrip("/"))
        return 0, 0, 0

    by_sha, by_key = {}, {}
    for r in db.execute("SELECT sha256, s3_key, taken FROM photos"):
        by_sha.setdefault(r["sha256"], (r["s3_key"], r["taken"]))
        by_key.setdefault(r["s3_key"], r["sha256"])
    taken_of = {rel: sidecars.taken(rel) for rel in todo}  # main thread: reads the DB
    lock = threading.Lock()

    def work(rel):
        size = takeout.entries[rel]
        sha256 = photo_digest(takeout, rel)
        taken = taken_of[rel]
        with lock:
            if sha256 in by_sha:  # the same photo in another album: keep one copy
                key, taken = by_sha[sha256]
                return sha256, size, key, taken, True
            key = photo_key(args, rel, taken)
            if by_key.get(key, sha256) != sha256:  # another file has this name
                stem, ext = os.path.splitext(key)
                key = f"{stem}-{sha256[:8]}{ext}"
            by_sha[sha256] = (key, taken)
            by_key[key] = sha256
        try:
            upload_photo(args, s3, takeout, rel, key, sha256, size, taken)
        except BaseException:
            with lock:
                by_sha.pop(sha256, None)
                by_key.pop(key, None)
            raise
        return sha256, size, key, taken, False

    uploaded = duplicates = failed = nbytes = 0
    progress = Progress(len(todo), "Photos")
    results = run_parallel(work, todo, args.workers, deadline)
    try:
        for i, (rel, result, err) in enumerate(results, 1):
            if err is None:
                sha256, size, key, taken, duplicate = result
                db.execute(
                    "INSERT OR REPLACE INTO photos (source, sha256, size, s3_key, taken, "
                    "storage_class, uploaded_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                    (rel, sha256, size, key, taken, args.storage_class, now()))
                if duplicate:
                    duplicates += 1
                else:
                    uploaded += 1
                    nbytes += size
            else:
                failed += 1
                log.error("Photo import failed %s: %s", rel, err)
            if i % 200 == 0:
                db.commit()
            progress.log(i, failed)
    finally:
        results.close()
        db.commit()
    log.info("%s: %d uploaded (%s), %d duplicates skipped, %d failed", takeout.path,
             uploaded, human_bytes(nbytes), duplicates, failed)
    return uploaded, duplicates, failed


def date_undated_photos(args, db, s3, sidecars):
    """Move photos uploaded without a date once a later Takeout brings their sidecar."""
    prefix = args.photos_library_prefix.rstrip("/") + "/undated/"
    rows = db.execute("SELECT source, s3_key, sha256 FROM photos WHERE taken IS NULL "
                      "AND substr(s3_key, 1, ?) = ?", (len(prefix), prefix)).fetchall()
    moved = 0
    for r in rows:
        taken = sidecars.taken(r["source"])
        if not taken:
            continue
        dst = unique_photo_key(db, photo_key(args, r["source"], taken), r["sha256"], {})
        try:
            move_object(args, s3, r["s3_key"], dst, args.storage_class, r["sha256"])
        except (ClientError, ValueError) as e:
            log.error("Could not move %s to %s: %s", r["s3_key"], dst, e)
            continue
        db.execute("UPDATE photos SET s3_key=?, taken=? WHERE s3_key=?", (dst, taken, r["s3_key"]))
        db.commit()
        moved += 1
    if rows:
        log.info("Dated %d of %d photos that were uploaded without a date", moved, len(rows))


def cmd_photos_import(args):
    db = open_db(args.db)
    s3 = s3_client(args)
    check_bucket(s3, args.bucket)
    paths = photos_takeouts(args.takeout)
    deadline = deadline_for(args)

    # 1. Record every sidecar first: Takeout may put a photo and its sidecar in
    #    different .zip files.
    takeouts = []
    for path in paths:
        t = PhotosTakeout(path)
        if not t.entries:
            log.warning("%s: no Google Photos files found (is it a Photos Takeout?)", path)
        rows = []
        for rel in t.entries:
            if rel.lower().endswith(".json") and os.path.basename(rel) not in PHOTOS_NON_SIDECARS:
                with t.open(rel) as f:
                    parsed = parse_sidecar(f.read())
                if parsed:
                    rows.append((rel, os.path.dirname(rel), parsed[0], parsed[1]))
        db.executemany("INSERT OR REPLACE INTO photo_sidecars (path, folder, title, taken) "
                       "VALUES (?, ?, ?, ?)", rows)
        db.commit()
        takeouts.append(t)
    sidecars = SidecarIndex(db)

    # 2. Upload the media files, zip by zip; 3. date earlier undated uploads.
    totals = [0, 0, 0]
    try:
        for t in takeouts:
            if deadline and time.monotonic() >= deadline:
                log.warning("--max-runtime reached; run again to continue.")
                break
            uploaded, duplicates, failed = import_photos_takeout(args, db, s3, t, sidecars,
                                                                 deadline)
            totals = [totals[0] + uploaded, totals[1] + duplicates, totals[2] + failed]
            t.close()
            if args.delete_takeout and not args.dry_run and os.path.isfile(t.path):
                media = {r for r in t.entries if not r.lower().endswith((".json", ".html"))}
                imported = {r[0] for r in db.execute("SELECT source FROM photos")}
                if failed == 0 and media <= imported:
                    os.remove(t.path)
                    log.info("Deleted %s: all %d media files are in S3", t.path, len(media))
                else:
                    log.warning("Kept %s: %d of its media files are not in S3 yet", t.path,
                                len(media - imported))
        if not args.dry_run:
            date_undated_photos(args, db, s3, sidecars)
    finally:
        db.commit()
    count, size = db.execute("SELECT COUNT(DISTINCT s3_key), "
                             "COALESCE(SUM(size), 0) FROM (SELECT s3_key, MAX(size) size "
                             "FROM photos GROUP BY s3_key)").fetchone()
    log.info("Photos import finished: %d uploaded, %d duplicates skipped, %d failed. "
             "s3://%s/%s/ now holds %d files (%s).", totals[0], totals[1], totals[2],
             args.bucket, args.photos_library_prefix.rstrip("/"), count, human_bytes(size))
    if totals[2]:
        sys.exit(1)


def list_ids(gmail, db, query):
    """All Gmail message IDs matching `query` (Spam and Trash excluded), also recorded
    in the messages table. A full listing every run, so it always reflects Gmail now."""
    ids, page_token, last_log = set(), None, time.monotonic()
    while True:
        resp = gmail_call(gmail.users().messages().list(
            userId="me", q=query, pageToken=page_token, maxResults=500))
        msgs = resp.get("messages", [])
        db.executemany("INSERT OR IGNORE INTO messages (id, thread_id) VALUES (?, ?)",
                       [(m["id"], m.get("threadId")) for m in msgs])
        ids.update(m["id"] for m in msgs)
        page_token = resp.get("nextPageToken")
        if time.monotonic() - last_log >= 10:
            log.info("Listing '%s': %d message IDs so far", query, len(ids))
            last_log = time.monotonic()
        if not page_token:
            break
    db.commit()
    return ids


def prune_extract(args, s3, gmail, r):
    """Save one old message's attachments. Uses the S3 archive copy when there is a
    good one (no Gmail quota), otherwise downloads the message from Gmail. Worker thread."""
    if r["verified_at"] and r["s3_key"] and r["duplicate_of"] is None:
        try:
            raw = read_archived(args, s3, r)
            return r["internal_date"], save_attachments(args, s3, r["id"], r["internal_date"], raw)
        except (ClientError, ValueError) as e:
            log.debug("S3 copy of %s unusable (%s); downloading from Gmail", r["id"], e)
    msg = gmail_call(gmail.get().users().messages().get(
        userId="me", id=r["id"], format="raw", fields="id,internalDate,raw"))
    internal_date = int(msg.get("internalDate", 0))
    raw = base64.urlsafe_b64decode(msg["raw"])
    return internal_date, save_attachments(args, s3, r["id"], internal_date, raw)


def batch_delete(gmail, ids):
    """Permanently delete `ids` with batchDelete; return (deleted, refused).

    Gmail rejects a whole batch with HTTP 400 when it can't delete one of its messages
    (e.g. "Precondition check failed"), without saying which. A rejected batch is split
    in half and each half retried, down to single messages, so one message Gmail
    refuses doesn't stop the rest. Refused messages are logged and kept.
    """
    try:
        gmail_call(gmail.get().users().messages().batchDelete(
            userId="me", body={"ids": ids}))
        return list(ids), []
    except HttpError as e:
        if e.resp.status != 400:
            raise
        if len(ids) == 1:
            log.error("Gmail refused to delete %s, keeping it: %s", ids[0],
                      f"{e}"[:300])
            return [], list(ids)
    half = len(ids) // 2
    deleted, refused = batch_delete(gmail, ids[:half])
    more_deleted, more_refused = batch_delete(gmail, ids[half:])
    return deleted + more_deleted, refused + more_refused


def cmd_prune(args):
    db = open_db(args.db)
    days = args.older_than
    if args.dry_run:
        # Listing needs only read access, so a dry run never asks for delete rights.
        creds = gmail_credentials(args.credentials, SCOPE_READONLY, TOKEN_READONLY)
    elif args.permanent:
        creds = gmail_credentials(args.credentials, SCOPE_FULL, TOKEN_FULL)
    else:
        creds = gmail_credentials(args.credentials, SCOPE_MODIFY, TOKEN_MODIFY)
    configure_gmail_rate(db, args)
    gmail = ThreadLocalGmail(creds)

    old = list_ids(gmail.get(), db, f"older_than:{days}d")
    with_files = list_ids(gmail.get(), db, f"older_than:{days}d has:attachment") & old
    done = {r["id"] for r in db.execute(
        "SELECT id FROM messages WHERE attachments_at IS NOT NULL")}
    to_extract = sorted(with_files - done)
    print(f"{len(old)} emails in Gmail older than {days} days; {len(with_files)} have "
          f"attachments ({len(with_files & done)} already saved, {len(to_extract)} to save).")

    if args.dry_run:
        print(f"Would save attachments of {len(to_extract)} emails to "
              f"s3://{args.bucket}/ (photos, videos and audio under their own prefixes, "
              f"other files under {args.attachments_prefix.rstrip('/')}/; by YYYY/MM), then "
              f"{'permanently delete' if args.permanent else 'move to Trash'} up to "
              f"{len(old)} emails.")
        print("Dry run: no changes made.")
        save_gmail_rate(db)
        return
    if not args.confirm:
        sys.exit("Refusing to modify Gmail without --confirm.")
    word = "DELETE" if args.permanent else "TRASH"
    if not args.yes:
        typed = input(f"Type {word} {len(old)} to proceed: ").strip()
        if typed != f"{word} {len(old)}":
            sys.exit("Confirmation did not match; aborting.")

    s3 = s3_client(args)
    check_bucket(s3, args.bucket)
    deadline = deadline_for(args)

    # 1. Save attachments.
    if args.limit:
        to_extract = to_extract[:args.limit]
    rows = []
    for chunk in range(0, len(to_extract), 500):
        ids = to_extract[chunk:chunk + 500]
        rows += db.execute(
            "SELECT id, s3_key, sha256, internal_date, verified_at, duplicate_of FROM messages "
            f"WHERE id IN ({','.join('?' * len(ids))})", ids).fetchall()
    log.info("Saving attachments of %d emails", len(rows))
    progress = Progress(len(rows), "Attachments")
    saved_files = failed = 0
    gone = set()
    results = run_parallel(lambda r: prune_extract(args, s3, gmail, r), rows, args.workers,
                           deadline)
    try:
        for i, (r, result, err) in enumerate(results, 1):
            if err is None:
                internal_date, saved = result
                record_attachments(db, r["id"], saved)
                db.execute("UPDATE messages SET internal_date=COALESCE(internal_date, ?) "
                           "WHERE id=?", (internal_date, r["id"]))
                saved_files += len(saved)
            elif isinstance(err, HttpError) and err.resp.status == 404:
                gone.add(r["id"])  # deleted from Gmail since the listing
                db.execute("UPDATE messages SET deleted_at=COALESCE(deleted_at, ?), error=? "
                           "WHERE id=?", (now(), NOT_FOUND, r["id"]))
            else:
                failed += 1
                msg = f"{type(err).__name__}: {err}"[:500]
                db.execute("UPDATE messages SET attachments_error=? WHERE id=?", (msg, r["id"]))
                log.error("Attachments failed %s: %s", r["id"], msg)
            if i % 200 == 0:
                db.commit()
            progress.log(i, failed)
    finally:
        results.close()
        db.commit()
    log.info("Saved %d attachment files; %d emails failed and will be kept", saved_files, failed)

    # 2. Delete old emails whose attachments are saved (or that have none).
    done = {r["id"] for r in db.execute(
        "SELECT id FROM messages WHERE attachments_at IS NOT NULL")}
    to_delete = sorted((old - with_files) | (with_files & done))
    to_delete = [m for m in to_delete if m not in gone]
    if args.limit:
        to_delete = to_delete[:args.limit]
    log.info("%s %d emails (%d kept until their attachments are saved)",
             "Deleting" if args.permanent else "Trashing", len(to_delete),
             len(with_files - done - gone))
    removed = 0
    try:
        if args.permanent:
            # batchDelete removes up to 1,000 messages per request.
            for chunk in range(0, len(to_delete), 1000):
                if deadline and time.monotonic() >= deadline:
                    log.warning("--max-runtime reached; run again to delete the rest.")
                    break
                deleted, refused = batch_delete(gmail, to_delete[chunk:chunk + 1000])
                stamp = now()
                db.executemany("UPDATE messages SET deleted_at=? WHERE id=?",
                               [(stamp, m) for m in deleted])
                db.commit()
                removed += len(deleted)
                failed += len(refused)
                log.info("Deleted %d/%d%s", removed, len(to_delete),
                         f" ({failed} refused by Gmail and kept)" if failed else "")
        else:
            def trash(msg_id):
                gmail_call(gmail.get().users().messages().trash(userId="me", id=msg_id))
            results = run_parallel(trash, to_delete, args.workers, deadline)
            try:
                for i, (msg_id, _, err) in enumerate(results, 1):
                    if err is None or (isinstance(err, HttpError) and err.resp.status == 404):
                        db.execute("UPDATE messages SET trashed_at=? WHERE id=?", (now(), msg_id))
                        removed += 1
                    else:
                        failed += 1
                        log.error("Trash failed %s: %s", msg_id, err)
                    if i % 200 == 0:
                        db.commit()
            finally:
                results.close()
    finally:
        db.commit()
        save_gmail_rate(db)

    log.info("Prune finished: %d attachment files saved, %d emails %s, %d failures",
             saved_files, removed, "deleted" if args.permanent else "trashed", failed)
    print_summary(db)
    if failed:
        sys.exit(1)


# --------------------------------------------------------------------------- #
# cleanup
# --------------------------------------------------------------------------- #

def cleanup_candidates(db, args):
    """Verified messages still in Gmail that cleanup may remove, oldest first.

    Without --permanent: messages not yet trashed. With --permanent: also messages an
    earlier cleanup moved to Trash, so they stop counting against Gmail storage now.
    --older-than keeps recent mail; messages with an unknown date (0) are never selected
    by an age filter.
    """
    where = [
        "verified_at IS NOT NULL",
        "deleted_at IS NULL",
        "(error IS NULL OR error != ?)",  # already gone from Gmail
    ]
    params = [NOT_FOUND]
    if not args.allow_unextracted:
        where.append("attachments_at IS NOT NULL")
    if not args.permanent:
        where.append("trashed_at IS NULL")
    if args.older_than:
        cutoff_ms = int((time.time() - args.older_than * 86400) * 1000)
        where.append("internal_date > 0 AND internal_date < ?")
        params.append(cutoff_ms)
    sql = (f"SELECT id, COALESCE(size, 0) AS size, trashed_at FROM messages "
           f"WHERE {' AND '.join(where)} ORDER BY internal_date")
    if args.limit:
        sql += f" LIMIT {int(args.limit)}"
    return db.execute(sql, params).fetchall()


def cmd_cleanup(args):
    db = open_db(args.db)

    unverified = db.execute(
        "SELECT COUNT(*) FROM messages WHERE archived_at IS NOT NULL AND verified_at IS NULL"
    ).fetchone()[0]
    if unverified and not args.allow_partial:
        sys.exit(
            f"{unverified} archived messages are not verified. Run --mode verify and resolve "
            "failures first (or pass --allow-partial to clean up only the verified ones)."
        )

    rows = cleanup_candidates(db, args)
    if not args.allow_unextracted:
        args.allow_unextracted = True
        waiting = len(cleanup_candidates(db, args)) - len(rows)
        args.allow_unextracted = False
        if waiting:
            log.warning("%d messages skipped because their attachments are not extracted "
                        "yet. Run --mode attachments first (or pass --allow-unextracted).",
                        waiting)
    if not rows:
        log.info("Nothing to clean up.")
        return

    ids = [r["id"] for r in rows]
    freed = sum(r["size"] for r in rows)
    in_trash = sum(1 for r in rows if r["trashed_at"])
    scope = f" older than {args.older_than} days" if args.older_than else ""
    if args.permanent:
        word = "DELETE"
        print(f"{len(ids)} verified messages{scope} will be PERMANENTLY deleted from Gmail "
              f"({in_trash} of them already in Trash).")
        print(f"This frees about {human_bytes(freed)} of Gmail storage now. It cannot be "
              "undone in Gmail; the copies in S3 are kept.")
    else:
        word = "TRASH"
        print(f"{len(ids)} verified messages{scope} will be moved to Gmail Trash "
              f"(about {human_bytes(freed)}).")
        print("Trash is NOT emptied; Gmail deletes Trash items permanently after 30 days, "
              "and they count against storage until then. Use --permanent to free it now.")
    if args.dry_run:
        print("Dry run: no changes made.")
        return
    if not args.confirm:
        sys.exit("Refusing to modify Gmail without --confirm.")
    if not args.yes:
        typed = input(f"Type {word} {len(ids)} to proceed: ").strip()
        if typed != f"{word} {len(ids)}":
            sys.exit("Confirmation did not match; aborting.")

    if args.permanent:
        creds = gmail_credentials(args.credentials, SCOPE_FULL, TOKEN_FULL)
    else:
        creds = gmail_credentials(args.credentials, SCOPE_MODIFY, TOKEN_MODIFY)
    gmail = ThreadLocalGmail(creds)
    configure_gmail_rate(db, args)
    column = "deleted_at" if args.permanent else "trashed_at"

    def remove(msg_id):
        messages = gmail.get().users().messages()
        if args.permanent:
            gmail_call(messages.delete(userId="me", id=msg_id))
        else:
            gmail_call(messages.trash(userId="me", id=msg_id))

    progress = Progress(len(ids), "Cleanup")
    done = gone = failed = 0
    results = run_parallel(remove, ids, args.workers, deadline_for(args))
    try:
        for i, (msg_id, _, err) in enumerate(results, 1):
            if err is None:
                db.execute(f"UPDATE messages SET {column}=? WHERE id=?", (now(), msg_id))
                done += 1
            elif isinstance(err, HttpError) and err.resp.status == 404:
                # Already deleted from Gmail; nothing left to remove.
                db.execute(f"UPDATE messages SET {column}=?, error=? WHERE id=?",
                           (now(), NOT_FOUND, msg_id))
                gone += 1
            else:
                failed += 1
                log.error("Cleanup failed %s: %s", msg_id, err)
            if i % 200 == 0:
                db.commit()
            progress.log(i, failed)
    finally:
        results.close()  # stop the worker pool
        db.commit()
        save_gmail_rate(db)

    log.info("Cleanup finished: %d %s, %d already gone from Gmail, %d failed",
             done, "deleted" if args.permanent else "trashed", gone, failed)
    print_summary(db)
    if failed:
        sys.exit(1)


# --------------------------------------------------------------------------- #
# status
# --------------------------------------------------------------------------- #

# S3 list prices in USD for us-east-1 (check https://aws.amazon.com/s3/pricing/).
# storage: per GB-month; put/get: per 1,000 requests; retrieval: per GB read;
# min_size: smallest billable object size in bytes.
S3_PRICES = {
    "STANDARD":            dict(storage=0.023,   put=0.005, get=0.0004, retrieval=0,    min_size=0),
    "INTELLIGENT_TIERING": dict(storage=0.023,   put=0.005, get=0.0004, retrieval=0,    min_size=0),
    "STANDARD_IA":         dict(storage=0.0125,  put=0.01,  get=0.001,  retrieval=0.01, min_size=128 * 1024),
    "ONEZONE_IA":          dict(storage=0.01,    put=0.01,  get=0.001,  retrieval=0.01, min_size=128 * 1024),
    "GLACIER_IR":          dict(storage=0.004,   put=0.02,  get=0.01,   retrieval=0.03, min_size=128 * 1024),
    "DEEP_ARCHIVE":        dict(storage=0.00099, put=0.05,  get=0.0004, retrieval=0,    min_size=0),
}
# Intelligent-Tiering monitoring fee per 1,000 objects of 128 KB or more, per month.
INTELLIGENT_TIERING_MONITORING = 0.0025
GB = 1024 ** 3


def human_bytes(n):
    for unit in ("B", "KB", "MB", "GB"):
        if n < 1024:
            return f"{n:.0f} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.2f} TB"


def estimate_cost(db):
    """Estimated S3 cost: (storage per month, one-time request cost so far, objects, reads).

    Counts each uploaded object once (duplicates aren't uploaded). Reads are the
    "already in S3" check on upload plus one verify download per verified object.
    Excludes data transfer, which is free for the first 100 GB a month.
    """
    monthly = requests = 0.0
    objects = reads = 0
    for r in db.execute(
        "SELECT COALESCE(storage_class, 'STANDARD') AS cls, COUNT(*) AS n, "
        "COALESCE(SUM(size), 0) AS bytes, "
        "COALESCE(SUM(CASE WHEN size >= 131072 THEN 1 ELSE 0 END), 0) AS large, "
        "COALESCE(SUM(CASE WHEN verified_at IS NOT NULL THEN 1 ELSE 0 END), 0) AS verified, "
        "COALESCE(SUM(CASE WHEN verified_at IS NOT NULL THEN size ELSE 0 END), 0) AS verified_bytes "
        "FROM messages WHERE archived_at IS NOT NULL AND duplicate_of IS NULL "
        "GROUP BY cls"
    ):
        price = S3_PRICES.get(r["cls"], S3_PRICES["STANDARD"])
        billable = r["bytes"]
        if price["min_size"]:
            billable = db.execute(
                "SELECT COALESCE(SUM(MAX(size, ?)), 0) FROM messages WHERE archived_at IS NOT NULL "
                "AND duplicate_of IS NULL AND COALESCE(storage_class, 'STANDARD') = ?",
                (price["min_size"], r["cls"]),
            ).fetchone()[0]
        monthly += billable / GB * price["storage"]
        if r["cls"] == "INTELLIGENT_TIERING":
            monthly += r["large"] / 1000 * INTELLIGENT_TIERING_MONITORING
        n_reads = r["n"] + r["verified"]
        requests += (r["n"] * price["put"] + n_reads * price["get"]) / 1000
        requests += r["verified_bytes"] / GB * price["retrieval"]
        objects += r["n"]
        reads += n_reads
    for r in db.execute(
        "SELECT COALESCE(storage_class, 'STANDARD') AS cls, COUNT(*) AS n, "
        "COALESCE(SUM(size), 0) AS bytes FROM attachments GROUP BY cls"
    ):
        price = S3_PRICES.get(r["cls"], S3_PRICES["STANDARD"])
        billable = r["bytes"]
        if price["min_size"]:
            billable = db.execute(
                "SELECT COALESCE(SUM(MAX(size, ?)), 0) FROM attachments "
                "WHERE COALESCE(storage_class, 'STANDARD') = ?",
                (price["min_size"], r["cls"]),
            ).fetchone()[0]
        monthly += billable / GB * price["storage"]
        requests += r["n"] * (price["put"] + price["get"]) / 1000
        objects += r["n"]
        reads += r["n"]
    return monthly, requests, objects, reads


def usd(x):
    return f"${x:,.2f}" if x >= 0.01 or x == 0 else f"${x:.4f}"


def print_summary(db):
    q = lambda sql: db.execute(sql).fetchone()[0]  # noqa: E731
    in_s3 = q("SELECT COALESCE(SUM(size), 0) FROM messages "
              "WHERE archived_at IS NOT NULL AND duplicate_of IS NULL")
    monthly, requests, objects, reads = estimate_cost(db)
    print(
        "\nState summary\n"
        f"  listed:         {q('SELECT COUNT(*) FROM messages')}\n"
        f"  archived:       {q('SELECT COUNT(*) FROM messages WHERE archived_at IS NOT NULL')}\n"
        f"    duplicates:   {q('SELECT COUNT(*) FROM messages WHERE duplicate_of IS NOT NULL')}\n"
        f"    from Takeout: {q("SELECT COUNT(*) FROM messages WHERE source = 'takeout'")}\n"
        f"  archive errors: {q('SELECT COUNT(*) FROM messages WHERE archived_at IS NULL AND error IS NOT NULL')}\n"
        f"  verified:       {q('SELECT COUNT(*) FROM messages WHERE verified_at IS NOT NULL')}\n"
        f"  verify errors:  {q('SELECT COUNT(*) FROM messages WHERE verify_error IS NOT NULL')}\n"
        f"  trashed:        {q('SELECT COUNT(*) FROM messages WHERE trashed_at IS NOT NULL')}\n"
        f"  deleted:        {q('SELECT COUNT(*) FROM messages WHERE deleted_at IS NOT NULL')}\n"
        f"  attachments extracted: {q('SELECT COUNT(*) FROM messages WHERE attachments_at IS NOT NULL')} messages, "
        f"{q('SELECT COUNT(*) FROM attachments')} files "
        f"({human_bytes(q('SELECT COALESCE(SUM(size), 0) FROM attachments'))})\n"
        f"  attachment errors: {q('SELECT COUNT(*) FROM messages WHERE attachments_at IS NULL AND attachments_error IS NOT NULL')}\n"
        f"  photos library: {q('SELECT COUNT(DISTINCT s3_key) FROM photos')} files "
        f"({human_bytes(q('SELECT COALESCE(SUM(size), 0) FROM (SELECT MAX(size) size FROM photos GROUP BY s3_key)'))}), "
        f"{q('SELECT COUNT(*) FROM photos WHERE taken IS NULL')} undated\n"
        f"  bytes in S3:    {in_s3} ({human_bytes(in_s3)})\n"
        "\nEstimated AWS cost (S3 list prices, us-east-1)\n"
        f"  storage:        {usd(monthly)} per month\n"
        f"  requests:       {usd(requests)} so far ({objects} uploads, {reads} reads)\n"
        f"  total so far:   {usd(requests + monthly)} (requests + one month of storage)"
    )


def cmd_login(args):
    scopes = [(SCOPE_READONLY, TOKEN_READONLY), (SCOPE_MODIFY, TOKEN_MODIFY)]
    if args.permanent:
        scopes.append((SCOPE_FULL, TOKEN_FULL))
    for scope, token_file in scopes:
        print(f"Authorizing {scope.rsplit('/', 1)[-1]} -> {token_file}")
        gmail_credentials(args.credentials, scope, token_file)
    print("Done. For GitHub Actions, store each file's contents as a repository secret.")


def cmd_status(args):
    print_summary(open_db(args.db))


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #

def parse_args(argv=None):
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--mode", required=True, choices=["archive", "verify", "attachments", "prune", "sort-media", "cleanup",
                            "status", "login", "import", "photos-import"])
    p.add_argument("--bucket", help="S3 bucket name (required for archive, verify and import)")
    p.add_argument("--region", default=None, help="AWS region, e.g. us-east-1")
    p.add_argument("--profile", default=None, help="AWS CLI profile name")
    p.add_argument("--prefix", default="gmail", help="S3 key prefix (default: gmail)")
    p.add_argument("--attachments-prefix", default="attachments",
                   help="attachments: S3 key prefix for extracted attachments (default: attachments)")
    p.add_argument("--photos-prefix", default="photos",
                   help="S3 key prefix for image attachments (default: photos)")
    p.add_argument("--videos-prefix", default="videos",
                   help="S3 key prefix for video attachments (default: videos)")
    p.add_argument("--audio-prefix", default="audio",
                   help="S3 key prefix for audio attachments (default: audio)")
    p.add_argument("--photos-library-prefix", default="photos-library",
                   help="photos-import: S3 key prefix for the Google Photos library "
                        "(default: photos-library)")
    p.add_argument("--delete-takeout", action="store_true",
                   help="photos-import: delete each Takeout .zip once all its files are in S3")
    p.add_argument("--db", default="archive_state.sqlite3", help="Local state database")
    p.add_argument("--credentials", default="credentials.json", help="Google OAuth client file")
    p.add_argument("--query", default="",
                   help="Gmail search query to restrict messages, e.g. 'before:2020/01/01'. "
                        "Spam and Trash are always excluded.")
    p.add_argument("--limit", type=int, default=0, help="Process at most N messages this run")
    p.add_argument("--workers", type=int, default=8,
                   help="Parallel Gmail/S3 requests for archive/verify/cleanup (default 8). Gmail allows "
                        "roughly 50 message downloads per second per user.")
    p.add_argument("--rate", type=float, default=20,
                   help="Max Gmail requests per second across all workers (default 20). "
                        "The script lowers it automatically to fit your Gmail quota and "
                        "remembers the rate that worked for the next run.")
    p.add_argument("--storage-class", default=None,
                   help="S3 storage class, e.g. STANDARD_IA, GLACIER_IR, DEEP_ARCHIVE")
    p.add_argument("--kms-key-id", default=None, help="Use SSE-KMS with this key (default SSE-S3)")
    p.add_argument("--no-dedupe-message-id", action="store_true",
                   help="archive: only treat byte-identical messages as duplicates, not "
                        "messages that share a Message-ID header")
    p.add_argument("--takeout", nargs="+", metavar="PATH",
                   help="import: Takeout .mbox files, .zip/.tgz archives or folders; "
                        "photos-import: Google Photos Takeout .zip files or folders")
    p.add_argument("--allow-unmatched", action="store_true",
                   help="import: continue even if Takeout IDs don't match the state database")
    p.add_argument("--sync-state", action="store_true",
                   help="download the state database from s3://BUCKET/state/ before the run "
                        "and upload it afterwards (keeps local runs in step with the workflows)")
    p.add_argument("--relist", action="store_true",
                   help="archive: list every message again instead of only new mail")
    p.add_argument("--reverify", action="store_true", help="verify: re-check already verified objects")
    p.add_argument("--confirm", action="store_true", help="cleanup: required to modify Gmail")
    p.add_argument("--older-than", type=int, default=None, metavar="DAYS",
                   help="cleanup: only remove mail older than DAYS days (default 0 = all "
                        "verified mail); prune: the age cutoff (default 1095 = 3 years)")
    p.add_argument("--newer-than", type=int, default=0, metavar="DAYS",
                   help="archive: only archive mail received in the last DAYS days "
                        "(e.g. 1095 = 3 years; default 0 = all mail)")
    p.add_argument("--permanent", action="store_true",
                   help="cleanup: permanently delete instead of moving to Trash, freeing "
                        "space immediately (needs the full mail scope, token_full.json); "
                        "login: also authorize that scope")
    p.add_argument("--yes", action="store_true",
                   help="cleanup: skip the typed confirmation (for automation; needs --confirm)")
    p.add_argument("--max-runtime", type=int, default=0,
                   help="archive/verify/cleanup: stop cleanly after N minutes (resume later)")
    p.add_argument("--dry-run", action="store_true",
                   help="cleanup: show what would be trashed; import: report what would be imported")
    p.add_argument("--allow-unextracted", action="store_true",
                   help="cleanup: also remove messages whose attachments were not extracted")
    p.add_argument("--allow-partial", action="store_true",
                   help="cleanup: proceed even if some archived messages are unverified")
    p.add_argument("-v", "--verbose", action="store_true")
    args = p.parse_args(argv)
    if args.mode in ("archive", "verify", "attachments", "prune", "sort-media",
                     "photos-import") and not args.bucket:
        p.error("--bucket is required for archive, verify, attachments, prune, sort-media "
                "and photos-import modes")
    prefixes = [x.strip("/") for x in (args.attachments_prefix, args.photos_prefix,
                                       args.videos_prefix, args.audio_prefix,
                                       args.photos_library_prefix)]
    if any(not x for x in prefixes) or len(set(prefixes)) < len(prefixes):
        p.error("--attachments-prefix, --photos-prefix, --videos-prefix, --audio-prefix and "
                "--photos-library-prefix must be different and not empty")
    if args.mode == "photos-import":
        if not args.takeout:
            p.error("--takeout is required for photos-import")
        # Google Photos is a backup you rarely open: Glacier Instant Retrieval by default.
        args.storage_class = args.storage_class or "GLACIER_IR"
    if args.older_than is None:
        args.older_than = 1095 if args.mode == "prune" else 0
    if args.mode == "prune" and args.older_than < 1:
        p.error("prune needs --older-than of at least 1 day")
    if args.mode == "import" and not args.takeout:
        p.error("--takeout is required for import mode")
    if args.mode == "import" and not args.dry_run and not args.bucket:
        p.error("--bucket is required for import (except with --dry-run)")
    if args.sync_state and not args.bucket:
        p.error("--sync-state requires --bucket")
    if args.yes and not args.confirm:
        p.error("--yes requires --confirm")
    if not 0 < args.rate <= 50:
        p.error("--rate must be more than 0 and at most 50")
    if not 1 <= args.workers <= 64:
        p.error("--workers must be between 1 and 64")
    if args.limit < 0 or args.max_runtime < 0 or args.older_than < 0 or args.newer_than < 0:
        p.error("--limit, --max-runtime, --older-than and --newer-than must be 0 or more")
    return args


STATE_KEY = "state/archive_state.sqlite3"


def sync_state_down(args):
    """Download the shared state database from S3, keeping a backup of the local copy."""
    s3 = s3_client(args)
    try:
        s3.head_object(Bucket=args.bucket, Key=STATE_KEY)
    except ClientError as e:
        if e.response.get("Error", {}).get("Code") in ("404", "NoSuchKey", "NotFound"):
            log.warning("No state database at s3://%s/%s yet; using the local one.",
                        args.bucket, STATE_KEY)
            return
        sys.exit(f"Cannot read s3://{args.bucket}/{STATE_KEY}: {e}")
    if os.path.exists(args.db):
        os.replace(args.db, args.db + ".bak")
        log.info("Backed up local state database to %s.bak", args.db)
    s3.download_file(args.bucket, STATE_KEY, args.db)
    log.info("Downloaded state database from s3://%s/%s", args.bucket, STATE_KEY)


def sync_state_up(args):
    if not os.path.exists(args.db):
        return
    check = sqlite3.connect(args.db).execute("PRAGMA integrity_check").fetchone()[0]
    if check != "ok":
        log.error("State database failed its integrity check (%s); not uploading.", check)
        return
    s3_client(args).upload_file(args.db, args.bucket, STATE_KEY)
    log.info("Uploaded state database to s3://%s/%s", args.bucket, STATE_KEY)


def _raise_interrupt(signum, frame):
    raise KeyboardInterrupt


def main(argv=None):
    args = parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    # The Gmail client logs every rate-limit response itself; gmail_call reports them.
    logging.getLogger("googleapiclient.http").setLevel(logging.ERROR)

    # GitHub Actions cancels and timeouts send SIGTERM; handle it like Ctrl+C so
    # progress is committed before exiting.
    signal.signal(signal.SIGTERM, _raise_interrupt)
    modifies_state = (args.mode in ("archive", "verify", "attachments", "prune", "sort-media",
                                    "cleanup", "import", "photos-import") and not args.dry_run)
    if args.sync_state:
        sync_state_down(args)
    try:
        {"archive": cmd_archive, "verify": cmd_verify, "attachments": cmd_attachments,
         "prune": cmd_prune, "sort-media": cmd_sort_media, "cleanup": cmd_cleanup,
         "photos-import": cmd_photos_import,
         "status": cmd_status, "login": cmd_login, "import": cmd_import}[args.mode](args)
    except KeyboardInterrupt:
        log.warning("Interrupted; progress so far is saved. Run the same command to continue.")
        sys.exit(130)
    finally:
        # Runs after errors and interrupts too, so the shared copy keeps all progress.
        if args.sync_state and modifies_state:
            sync_state_up(args)


if __name__ == "__main__":
    main()
