# Gmail-to-Amazon Archive

Keep your Gmail account lean, with a private Amazon S3 bucket as the archive:

- **Recent mail** (the last 3 years by default) is archived to S3 in full and verified.
- **Older mail** has its attachments saved to S3 by year and month, and is then
  deleted from Gmail. The old emails themselves are not kept.

Python · Gmail API · Boto3 · SQLite · AWS S3

> **Status:**
>
> - **Tested with real Gmail and S3:**
>   - `archive` from a Mac.
>   - The **Ingest Gmail to S3** workflow on GitHub Actions, using access keys:
>     6,010 messages (495 MB) archived and verified with 0 failures, the adaptive
>     rate limiter settling at the default Gmail quota (about 1.5 messages per
>     second), and the state database round trip through S3.
> - **Tested offline only** (fake Gmail and S3): Takeout `import` (`.mbox`, `.zip`
>   and `.tgz`), duplicate handling, `cleanup`, `--max-runtime`, interrupt handling,
>   and the OIDC role sign-in.
>
> Start each new stage with a small `--limit` run. In particular, run the cleanup
> workflow as a dry run before the first real cleanup.

## How it works

The migration runs in separate, resumable stages:

| Mode | Gmail access | What it does |
| --- | --- | --- |
| `archive` | read-only | Downloads each message in raw RFC 822 form (headers, body and attachments) and uploads it to S3 as a `.eml` file. Records its SHA-256 checksum. |
| `verify` | none | Downloads every archived object from S3 and compares its SHA-256 and size with the local manifest. |
| `attachments` | none | Reads each verified `.eml` from S3 and saves its attachments as separate files under `attachments/YYYY/MM/<gmail-message-id>/`. |
| `prune` | full (modify with Trash) | For emails older than `--older-than` days (default 1095 = 3 years): saves their attachments under `attachments/YYYY/MM/<gmail-message-id>/`, then deletes the emails from Gmail. Emails whose attachments fail to save are kept. **This is the main cleanup.** |
| `sort-media` | none | Moves photos, videos and audio already saved under `attachments/` into `photos/`, `videos/` and `audio/` (same `YYYY/MM/<gmail-message-id>/` layout). `--dry-run` shows what would move. |
| `photos-import` | none | Uploads a Google Photos library from Takeout `.zip` files to `photos-library/YYYY/MM/` (by date taken), in Glacier Instant Retrieval. See [Move Google Photos to S3](#move-google-photos-to-s3-photos-import). |
| `cleanup` | modify (full for `--permanent`) | Moves **verified** messages to Gmail Trash, or with `--permanent` deletes them to free space immediately. `--older-than DAYS` keeps recent mail in Gmail. Only removes messages whose attachments were extracted. |
| `status` | none | Prints counts of listed, archived, verified and trashed messages. |
| `import` | none | Imports a Google Takeout export (`.mbox`, or the `.zip`/`.tgz` archives) into S3 without using the Gmail API quota. See [Bulk import with Google Takeout](#bulk-import-with-google-takeout). |
| `login` | all | Authorizes the read-only and modify scopes (plus full access with `--permanent`) in a browser and saves the token files, e.g. for GitHub Actions secrets. |

Objects are stored as:

```text
s3://YOUR_BUCKET/gmail/YYYY/MM/<gmail-message-id>.eml
s3://YOUR_BUCKET/attachments/YYYY/MM/<gmail-message-id>/<filename>   documents and other files
s3://YOUR_BUCKET/photos/YYYY/MM/<gmail-message-id>/<filename>        images
s3://YOUR_BUCKET/videos/YYYY/MM/<gmail-message-id>/<filename>        videos
s3://YOUR_BUCKET/audio/YYYY/MM/<gmail-message-id>/<filename>         audio
```

An attachment's type comes from its MIME type (`image/*`, `video/*`, `audio/*`). When
the sender used a generic type such as `application/octet-stream`, the file
extension decides (e.g. `.heic`, `.mov`, `.m4a`).

Each object is encrypted at rest (SSE-S3 by default, or SSE-KMS). It carries metadata
for the Gmail message ID, thread ID, internal date, labels and SHA-256.

Progress is tracked in a local SQLite database (`archive_state.sqlite3`), so you can
interrupt any stage and re-run it to resume where it stopped.

### Duplicates

`archive` skips duplicates, so each email is stored in S3 only once:

| Duplicate | How it's detected | What happens |
| --- | --- | --- |
| Already archived | Same Gmail message ID in the state database | Skipped without downloading |
| Identical copy | Another Gmail message with the same SHA-256 (byte-for-byte identical) | Not uploaded |
| Same email, different copy | Another Gmail message with the same `Message-ID` header. Copies from imports, forwards or mailing lists can differ slightly in headers such as `Received`. | Not uploaded. Use `--no-dedupe-message-id` to turn this check off. |
| Already in S3 | An object at the same key with the same SHA-256, e.g. after the state database was lost | Not uploaded again. This also avoids extra versions in a versioned bucket. |

How duplicates are handled after archiving:

- **Recorded, not uploaded.** A duplicate is recorded in the state database with
  `duplicate_of` set to the original message and points to the original's S3 object.
- **Verified with the original.** `verify` checks only the originals. Each duplicate
  is marked verified when its original is.
- **Trashed by cleanup.** `cleanup` moves duplicates to Trash too, because their
  content is already archived.
- **Re-queued if the original fails.** If the original's upload fails, its
  duplicates go back in the queue and are archived on the next run.
- **Corrupted objects are always replaced.** A message whose S3 object failed
  verification is always re-uploaded, even though an object exists at its key.

## Files

| File | Purpose |
| --- | --- |
| `archive.py` | Archive, import, verify, attachments, gated cleanup, status and login modes |
| `requirements.txt` | Python dependencies |
| `.github/workflows/ingest.yml` | GitHub Actions workflow, manually triggered: archive recent mail + verify + cleanup preview |
| `.github/workflows/cleanup.yml` | Manually triggered GitHub Actions workflow: save attachments of old mail, then delete it from Gmail (`prune`) |
| `aws/` | IAM trust and permissions policies for the GitHub Actions role, and the S3 lifecycle rule |
| `PRIVACY.md` | Privacy policy, linked from the Google OAuth consent screen |
| `.gitignore` | Keeps credentials, OAuth tokens and local state out of git |

## Setup

### 1. Python environment

Requires Python 3.9+.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

### 2. Google OAuth client

1. In [Google Cloud Console](https://console.cloud.google.com/), create or pick a project.
2. Enable the **Gmail API** (APIs & Services → Library).
3. Configure the OAuth consent screen (**Google Auth Platform**):
   - Choose **External**.
   - Under **Audience → Test users**, add the Gmail address you are archiving.
4. Create credentials: **OAuth client ID → Desktop app**. Don't use a service
   account key: service accounts can't access a personal Gmail mailbox.
5. Download the JSON file and save it in this folder as `credentials.json`. It should
   have a single top-level key, `installed`.

On the first run, a browser window opens so you can authorize access. Google shows
"Google hasn't verified this app". That's expected for your own app, so click
**Continue**.

- `archive` requests the read-only scope `gmail.readonly` and saves the token to `token_readonly.json`.
- `cleanup` requests `gmail.modify` and saves the token to a separate `token_modify.json`.
  The read-only token can never be used to trash mail.
- `cleanup --permanent` requests full access (`https://mail.google.com/`), the only
  scope that can permanently delete mail, and saves it to `token_full.json`.
- `python archive.py --mode login` authorizes the read-only and modify scopes up
  front; add `--permanent` to authorize full access too.

While the app is in **Testing** mode, tokens expire after 7 days. Then you must
delete `token_*.json` and sign in again. To avoid this, publish the app to
**In production** (see [GitHub Actions](#github-actions)).

### 3. AWS credentials and bucket

Configure AWS CLI credentials, using an existing profile or IAM Identity Center:

```bash
aws configure            # or: aws configure sso
aws sts get-caller-identity
```

Create a private bucket with public access blocked, default encryption and versioning enabled:

```bash
BUCKET=your-gmail-archive-bucket
REGION=us-east-1

aws s3api create-bucket --bucket "$BUCKET" --region "$REGION"
# For regions other than us-east-1, add:
#   --create-bucket-configuration LocationConstraint="$REGION"

aws s3api put-public-access-block --bucket "$BUCKET" \
  --public-access-block-configuration \
  BlockPublicAcls=true,IgnorePublicAcls=true,BlockPublicPolicy=true,RestrictPublicBuckets=true

aws s3api put-bucket-versioning --bucket "$BUCKET" \
  --versioning-configuration Status=Enabled

aws s3api put-bucket-encryption --bucket "$BUCKET" \
  --server-side-encryption-configuration \
  '{"Rules":[{"ApplyServerSideEncryptionByDefault":{"SSEAlgorithm":"AES256"}}]}'
```

Add a lifecycle rule so overwritten versions don't keep costing money:

```bash
aws s3api put-bucket-lifecycle-configuration --bucket "$BUCKET" \
  --lifecycle-configuration file://aws/s3-lifecycle.json
```

The rule in `aws/s3-lifecycle.json` applies to the whole bucket:

- **Old versions** are deleted 30 days after they are overwritten or deleted. This
  includes old copies of the state database, which is re-uploaded on every
  workflow run.
- **Leftover delete markers** are removed automatically.
- **Unfinished multipart uploads** are cleaned up after 7 days. Large uploads, such
  as `aws s3 cp` of the state database, use multipart.

Current objects are never deleted. The trade-off is that an object overwritten or
deleted by mistake can only be recovered within those 30 days.

Note that `put-bucket-lifecycle-configuration` **replaces** any lifecycle rules the
bucket already has. Check first with
`aws s3api get-bucket-lifecycle-configuration --bucket "$BUCKET"`.

The IAM identity running the script needs these permissions on the bucket:

- `s3:ListBucket`
- `s3:PutObject` and `s3:GetObject` on `arn:aws:s3:::YOUR_BUCKET/*`
- `s3:DeleteObject` on `arn:aws:s3:::YOUR_BUCKET/*`, for `sort-media` (it removes the
  original after moving a file)
- KMS permissions for the key, if you use `--kms-key-id`

## Usage

### Step 1: Archive (read-only)

Start with a small trial run:

```bash
python archive.py --mode archive --bucket YOUR_BUCKET --region us-east-1 --limit 20
```

Then try a bigger batch and check the speed and estimated time left in the
progress lines:

```bash
python archive.py --mode archive --bucket YOUR_BUCKET --region us-east-1 --limit 2000
```

Then archive everything. `caffeinate -i` keeps your Mac awake:

```bash
caffeinate -i python archive.py --mode archive --bucket YOUR_BUCKET --region us-east-1 --sync-state
```

Speed is limited by the Gmail quota, not by `--workers`: at the default quota
expect about 1.5 messages per second, or roughly 5,000 an hour. For a mailbox
with more than a few tens of thousands of messages, use
[Google Takeout](#bulk-import-with-google-takeout) for the bulk and `archive` for
new mail.

The first run lists every message ID, which takes a few minutes for a large
mailbox. Later runs only look for new mail, newest first, and stop at the first page
with nothing new. If you import old mail into Gmail, run once with `--relist`:
Gmail lists imported mail by its original date, so the quick check can miss it.

You can stop a run at any time with Ctrl+C. GitHub cancels and timeouts are also
handled. Progress is saved, and the next run continues where this one stopped.

Choose your storage class before the full run. `--storage-class` only applies to
new uploads.

Archive only part of your mailbox with a Gmail search query:

```bash
python archive.py --mode archive --bucket YOUR_BUCKET --region us-east-1 \
  --query "before:2020/01/01"
```

### Step 2: Verify

```bash
python archive.py --mode verify --bucket YOUR_BUCKET --region us-east-1
```

This downloads each archived object and compares its SHA-256 checksum and size with
the local manifest. The command exits non-zero if any object fails.

- Review every failure before going further.
- Re-run `archive` to retry messages that failed to upload or failed verification.
- Use `--reverify` to re-check objects that already passed.

### Step 3: Spot-check the archive

Before you remove anything from Gmail, download a few objects and open them in a
mail client:

```bash
aws s3 ls s3://YOUR_BUCKET/gmail/ --recursive | head
aws s3 cp s3://YOUR_BUCKET/gmail/2019/06/<id>.eml .
open <id>.eml    # opens in Apple Mail
```

Pick some messages that have attachments. Check that the attachments open.

### Step 4 (optional): Extract attachments of archived mail

`prune` saves attachments of old mail automatically. To also save the attachments
of recent, archived mail as separate files, so you can browse them without opening
the emails:

```bash
python archive.py --mode attachments --bucket YOUR_BUCKET --region us-east-1
```

Attachments are stored by the month the email was received:

```text
s3://YOUR_BUCKET/attachments/2019/06/<gmail-message-id>/report.pdf
s3://YOUR_BUCKET/photos/2019/06/<gmail-message-id>/IMG_0042.jpg
```

How extraction works:

- **No Gmail access.** It reads the archived `.eml` files from S3, so it uses no
  Gmail quota and works for messages already removed from Gmail.
- **Only verified messages.** Each `.eml` is checked against its SHA-256 before
  extraction.
- **What counts as an attachment.** Any part with a file name or an "attachment"
  disposition, including inline images with a file name (e.g. signature logos)
  and the attachments of forwarded emails.
- **Safe, unique names.** Slashes and control characters are replaced with `_`;
  two attachments with the same name in one email become `report.pdf` and
  `report-2.pdf`. A part without a name is saved as `attachment-N.<ext>`.
- **Encrypted and checksummed** the same way as the emails, with the same
  `--storage-class` and `--kms-key-id` options.
- **Indexed.** The state database lists every file in the `attachments` table
  (message ID, S3 key, file name, type, size, SHA-256).
- **Resumable.** Re-runs skip messages already done. Duplicates are marked done
  with their original.

The emails in `gmail/` keep their attachments too, so attachment bytes are stored
twice. The `status` cost estimate includes them.

### Step 5: Clean up old mail (prune)

`prune` frees space by removing old mail from Gmail, keeping only its attachments.
For every email in Gmail older than `--older-than` days (default 1095, 3 years):

1. If it has attachments, they're saved to
   `s3://YOUR_BUCKET/attachments/YYYY/MM/<gmail-message-id>/`, or `photos/`,
   `videos/` or `audio/` for media. The S3 archive copy
   is used when there's a good one; otherwise the email is downloaded from Gmail.
2. Then the email is deleted from Gmail. It is **not** archived.

Archive only recent mail in full, so the two stages don't overlap:

```bash
python archive.py --mode archive --bucket YOUR_BUCKET --newer-than 1095 --sync-state
```

Preview, then run (the dry run only needs read access):

```bash
python archive.py --mode prune --dry-run --bucket YOUR_BUCKET --sync-state
python archive.py --mode login --permanent      # one time: authorizes full access
python archive.py --mode prune --permanent --confirm --bucket YOUR_BUCKET --sync-state
```

How prune behaves:

- **Gmail is the source of truth.** Each run lists Gmail again (`older_than:` and
  `older_than: has:attachment` searches), so it covers all old mail, archived or not.
- **Attachments first.** An email is only deleted after its attachments are saved.
  If saving fails, the email is kept and retried on the next run.
- **Fast deletion.** `--permanent` deletes 1,000 emails per request. Without it,
  emails go to Trash one by one, and Gmail empties Trash after 30 days.
  If Gmail rejects a batch (HTTP 400, e.g. "Precondition check failed"), it is split
  and retried in smaller batches; any email Gmail still refuses is logged, kept, and
  counted as a failure, and the rest are deleted.
- **Only old emails with attachments are downloaded**, at about 5,000 an hour (the
  Gmail quota). Use `--max-runtime` and run again to continue; each run deletes
  what's ready.
- **What counts as an attachment** is decided by Gmail's `has:attachment` search.
  Inline images such as signature logos usually don't count, so those emails are
  deleted without saving them.
- Confirm by typing `DELETE <count>` (or `TRASH <count>`), or pass `--yes`.

Deleted emails can't be recovered from Gmail, and only their attachments are kept.
Start with `--limit 100` and check the files under `attachments/`.

### Sort photos, videos and audio (sort-media)

Earlier versions saved every attachment under `attachments/`. To move the photos,
videos and audio among them into their own prefixes:

```bash
python archive.py --mode sort-media --dry-run --bucket YOUR_BUCKET   # preview
python archive.py --mode sort-media --bucket YOUR_BUCKET
```

Each file is copied inside S3 (no download), checked against its size and
SHA-256, and only then removed from `attachments/`. The state database's
`attachments` table is updated to the new keys. Re-running is safe: files already
moved are skipped. With bucket versioning, the removed originals remain as old
versions until the lifecycle rule expires them. The cleanup workflow runs this step
after every run.

### Move Google Photos to S3 (photos-import)

Gmail, Google Photos and Google Drive share one Google storage quota. When Google
Photos fills it, Gmail stops receiving mail. `photos-import` moves the Photos
library to S3 so you can delete it from Google Photos.

Google's Photos API no longer lets apps read a whole library, so the export goes
through Google Takeout:

1. **Request the export.** At [takeout.google.com](https://takeout.google.com) click
   **Deselect all**, select only **Google Photos**, then **Next step**. Choose
   **Export once**, file type **.zip**, and a file size that fits your free disk
   space (e.g. **10 GB**). Google emails you when the files are ready (hours to days),
   and the download links expire after about a week.
2. **Preview** the first files (nothing is uploaded):

   ```bash
   python archive.py --mode photos-import --dry-run --bucket YOUR_BUCKET \
     --takeout ~/Downloads/takeout-*.zip
   ```

3. **Upload**, deleting each zip once all its files are safely in S3, so the disk
   has room for the next downloads:

   ```bash
   python archive.py --mode photos-import --sync-state --delete-takeout \
     --bucket YOUR_BUCKET --region us-east-1 --takeout ~/Downloads/takeout-*.zip
   ```

   Download a few zips, run the command, and repeat until every zip is done. Each
   run skips files already uploaded. `--sync-state` keeps the shared state database
   in S3 up to date; don't run a workflow at the same time.
4. **Check** the result: the last log line gives the number of files in
   `photos-library/`, and `--mode status` shows the totals.
5. **Delete the photos in Google Photos** yourself (no app can bulk-delete them):
   select them at [photos.google.com](https://photos.google.com), move them to Trash
   and empty it. Google's storage page under **Large photos and videos** is a good
   place to start. Space is freed once Trash is emptied.

How it works:

- **Layout.** `s3://YOUR_BUCKET/photos-library/YYYY/MM/<file name>`, by the date
  taken from Takeout's JSON sidecars (including truncated sidecar names, `IMG(1).jpg`
  copies, `-edited` versions and Live Photo videos). Two different files with the
  same name in a month become `IMG_0001.JPG` and `IMG_0001-<hash>.JPG`.
- **Sidecars in another zip.** Takeout can put a photo and its sidecar in different
  zips. A photo uploaded before its sidecar is seen goes under
  `photos-library/undated/<album>/`, and is moved to its dated place by the run that
  processes the zip with its sidecar.
- **Albums.** A photo that is in several albums is stored once (matched by SHA-256).
- **Storage class.** Glacier Instant Retrieval by default: about $0.004 per GB-month,
  with files readable at once. It has a 90-day minimum storage charge and a fee per
  GB read. Pass `--storage-class` to choose another, e.g. `DEEP_ARCHIVE`.
- **Checked.** Each upload carries a SHA-256 checksum that S3 verifies, and its size
  is checked afterwards. A zip is only deleted (`--delete-takeout`) when every one of
  its files is recorded as uploaded.
- **Resumable.** The state database's `photos` table lists every file (Takeout path,
  S3 key, SHA-256, size, date taken).

### Alternative: clean up archived mail (cleanup)

`cleanup` removes only mail that is archived in full and verified in S3, so nothing
is lost. Use it instead of `prune` if you want to keep complete copies of old mail.

Only run this after verification and attachment extraction. Use `--older-than` to keep recent mail
in Gmail and remove only older mail that is safely in S3. First preview what
would be removed, and how much space it frees:

```bash
python archive.py --mode cleanup --dry-run --older-than 365
```

Then move it to Trash:

```bash
python archive.py --mode cleanup --confirm --older-than 365
```

Trashed mail still counts against your Gmail storage until Gmail empties Trash
after 30 days. To free the space **now**, delete the messages permanently instead.
This also deletes messages an earlier cleanup moved to Trash:

```bash
python archive.py --mode login --permanent      # one time: authorizes full access
python archive.py --mode cleanup --dry-run --older-than 365 --permanent
python archive.py --mode cleanup --confirm --older-than 365 --permanent
```

Permanent deletion can't be undone in Gmail: the S3 archive becomes the only
copy. Do the spot-check in Step 3 first.

Cleanup has these safeguards:

- It refuses to run while any archived message is unverified. Use `--allow-partial` to override.
- It requires `--confirm`, plus typing `TRASH <count>` (or `DELETE <count>` with
  `--permanent`) at the prompt. For automation, `--yes` replaces the prompt.
- It only removes messages that are recorded as verified in the local database.
- It skips messages whose attachments were not extracted, and says how many it
  skipped. Use `--allow-unextracted` to override.
- With `--older-than`, messages with an unknown date are never removed.
- Without `--permanent` it never empties Trash. Gmail permanently deletes Trash items after 30 days.
- The full-access token used by `--permanent` is kept in its own file
  (`token_full.json`), so normal runs never hold delete rights.

Before emptying Trash yourself, check two things:

- The archived messages and attachments can be retrieved from S3.
- Your Gmail storage has decreased as expected.

### Bulk import with Google Takeout

The Gmail API quota allows only about 1.5 full message downloads per second (see
Important notes), so archiving a large mailbox through the API takes days. A
Google Takeout export avoids the quota: it has every message in one `.mbox` file,
which `import` uploads as fast as your connection allows. Use Takeout for the
bulk of the mailbox; `archive` and the ingest workflow then pick up new mail.

**1. Export your mail.**

1. Go to <https://takeout.google.com> and click **Deselect all**.
2. Select **Mail**. Optionally, under **All Mail data included**, choose specific labels.
3. Click **Next step** and choose these options:
   - Transfer **Send download link via email**
   - Frequency **Export once**
   - File type **.zip** or **.tgz**
   - Size **50 GB**, so the mailbox fits in as few files as possible
4. Click **Create export**. Google emails a link when it's ready, which can take
   hours or a day. Download the files; you don't need to extract them.

**2. Do a dry run.** It downloads the current state database from S3 and reports
what would be imported, without uploading anything:

```bash
python archive.py --mode import --takeout ~/Downloads/takeout-*.zip \
  --bucket YOUR_BUCKET --region us-east-1 --sync-state --dry-run
```

Check the **match rate**. Takeout identifies each message by its Gmail message
ID, which the import converts to the ID the Gmail API uses. A high match rate
confirms the export lines up with the state database, so `cleanup` and the API
workflow treat imported messages correctly. Messages that arrived after the API
listing show as "not listed"; that's expected.

**3. Run the import.** Don't run the GitHub workflows while it runs, because both
would update the shared state database.

```bash
caffeinate -i python archive.py --mode import --takeout ~/Downloads/takeout-*.zip \
  --bucket YOUR_BUCKET --region us-east-1 --sync-state --workers 16
```

What the import does:

- It skips Spam, Trash and Chat (like the API listing), messages already archived,
  and duplicates (same `Message-ID`).
- Before uploading anything, it checks that the first 2,000 messages match the
  state database. If fewer than 90% match, it stops. This guards against using the
  wrong state database, which would store messages under IDs that `cleanup` can't use.
- Progress shows the percentage of the export read and an ETA. You can stop with
  Ctrl+C and run the same command again; finished messages are skipped.
- `--sync-state` uploads the state database at the end, even after an error or
  Ctrl+C.

Takeout messages are stored with two extra headers Google adds, `X-GM-THRID` and
`X-Gmail-Labels`, so their checksums differ from API downloads of the same message.
The `Message-ID` duplicate check still recognises them.

**4. Verify.** Run the ingest workflow with a small limit; its verify step checks
every message the import uploaded:

```bash
gh workflow run ingest.yml -f limit=1
```

### Check progress at any time

```bash
python archive.py --mode status
```

The summary ends with an estimated AWS cost:

```text
Estimated AWS cost (S3 list prices, us-east-1)
  storage:        $0.31 per month
  requests:       $1.57 so far (270000 uploads, 540000 reads)
  total so far:   $1.88 (requests + one month of storage)
```

How the estimate is calculated:

- **Storage:** the bytes stored in S3, priced by the storage class each message was
  uploaded with. It includes the 128 KB minimum object size for `STANDARD_IA` and
  `GLACIER_IR`.
- **Requests:** uploads, plus the "already in S3" checks and verify downloads.
- **Not included:** data transfer (the first 100 GB a month is free), KMS, and old
  object versions.

Prices are hard-coded us-east-1 list prices in `S3_PRICES` in `archive.py`.
Check your AWS bill for actual charges.

## Options

| Option | Default | Description |
| --- | --- | --- |
| `--mode` | (required) | `archive`, `import`, `verify`, `attachments`, `prune`, `cleanup`, `status` or `login` |
| `--bucket` | (none) | S3 bucket. Required for `archive`, `verify`, `attachments` and `import` (except an `import` dry run without `--sync-state`). |
| `--region` | AWS config | AWS region, e.g. `us-east-1` |
| `--profile` | AWS default | AWS CLI profile name |
| `--prefix` | `gmail` | S3 key prefix |
| `--db` | `archive_state.sqlite3` | Local state database |
| `--credentials` | `credentials.json` | Google OAuth client file |
| `--query` | (all mail) | Gmail search query. Spam and Trash are always excluded. |
| `--limit` | 0 (no limit) | Process at most N messages in this run |
| `--rate` | 20 | Maximum Gmail requests per second, shared by all workers. The script lowers it automatically to fit your Gmail quota and remembers the rate that worked. |
| `--workers` | 8 | Parallel requests for `archive`, `import`, `verify` and `cleanup`. For `archive`, the Gmail quota limits speed more than workers do. For `import` and `verify`, more workers mean faster S3 transfers. |
| `--storage-class` | `STANDARD` (`GLACIER_IR` for `photos-import`) | e.g. `STANDARD_IA`, `GLACIER_IR`, `INTELLIGENT_TIERING`, `DEEP_ARCHIVE` |
| `--kms-key-id` | (SSE-S3) | Encrypt with SSE-KMS using this key |
| `--takeout` | | `import`: Takeout `.mbox` files, `.zip`/`.tgz` archives or folders. `photos-import`: Google Photos Takeout `.zip` files, folders of them, or an extracted Takeout folder. Archives are read without extracting. |
| `--allow-unmatched` | off | `import`: continue even if Takeout IDs don't match the state database |
| `--sync-state` | off | Download the state database from `s3://BUCKET/state/` before the run and upload it afterwards. Use it for every local run once the workflows are in use. |
| `--relist` | off | `archive`: list every message again instead of only new mail |
| `--no-dedupe-message-id` | off | `archive`: only treat byte-identical messages as duplicates, not messages sharing a `Message-ID` |
| `--reverify` | off | `verify`: re-check objects that already passed |
| `--dry-run` | off | `prune`, `sort-media`, `cleanup`, `import` and `photos-import`: report what would happen, change nothing |
| `--confirm` | off | `prune` and `cleanup`: required to modify Gmail |
| `--attachments-prefix` | `attachments` | S3 key prefix for documents and other attachments |
| `--photos-prefix` | `photos` | S3 key prefix for image attachments |
| `--videos-prefix` | `videos` | S3 key prefix for video attachments |
| `--audio-prefix` | `audio` | S3 key prefix for audio attachments |
| `--photos-library-prefix` | `photos-library` | `photos-import`: S3 key prefix for the Google Photos library |
| `--delete-takeout` | off | `photos-import`: delete each Takeout `.zip` once all its files are in S3 |
| `--allow-unextracted` | off | `cleanup`: also remove messages whose attachments were not extracted |
| `--older-than` | 0 (all); 1095 for `prune` | `cleanup`: only remove mail older than N days. `prune`: the age cutoff. |
| `--newer-than` | 0 (all) | `archive`: only archive mail received in the last N days (e.g. 1095) |
| `--permanent` | off | `prune` and `cleanup`: permanently delete instead of moving to Trash, freeing space now. Includes mail already in Trash. Needs `token_full.json`. `login`: also authorize full access. |
| `--yes` | off | `cleanup`: skip the typed confirmation, for automation. Requires `--confirm`. |
| `--max-runtime` | 0 (no limit) | Stop `archive`, `verify`, `attachments`, `prune` or `cleanup` cleanly after N minutes. Run again to continue. |
| `--allow-partial` | off | `cleanup`: proceed even if some messages are unverified |
| `-v`, `--verbose` | off | Debug logging |

Storage class notes:

- `GLACIER_IR` and `STANDARD_IA` are good fits for mail you rarely open.
- `DEEP_ARCHIVE` is cheapest, but retrieval takes hours. `verify` cannot read those objects until they are restored.

## Important notes

- **Spam and Trash are excluded.** The migration covers every other message Gmail
  returns, including archived mail (not in the Inbox).
- **Back up `archive_state.sqlite3`.** It is the manifest of what was archived, the
  checksums, and what was verified and trashed. Store a copy securely alongside the
  archive. For example:

  ```bash
  aws s3 cp archive_state.sqlite3 s3://YOUR_BUCKET/state/archive_state.sqlite3
  ```

  This is the same location the GitHub Actions workflows use.

- **Never commit secrets.** `credentials.json`, `token_*.json` and the database are
  excluded by `.gitignore`.
- **Gmail quota.** Gmail limits each user to a number of quota units per minute.
  New projects get **6,000**; older ones had 15,000. Downloading a full message
  costs far more units than other calls: in practice about **1.5 messages per
  second** at 6,000 units. All workers share one adaptive rate limit, which
  handles this automatically:
  - On a quota error, every worker pauses together and the rate drops by 30%.
    Errors from requests already in flight count as the same event.
  - The rate rises by 5% after each minute without errors, up to `--rate`.
  - The rate a run ends at is saved in the state database. The next run starts
    there, including runs on GitHub Actions.
  - A message is only marked failed after 12 quota errors.

  To go faster, raise the quota: in Google Cloud Console, open **APIs & Services →
  Gmail API → Quotas & System Limits**, choose ⋮ → **Edit quota** on **Units per
  minute per user**, and request a higher value, for example 15,000. The script
  speeds up on its own once the new quota applies.
- **Network errors.** 5xx errors, timeouts and dropped connections are retried with
  exponential backoff. S3 requests use the AWS SDK's adaptive retries.
- **Large mailboxes take hours.** Runs can be stopped and resumed at any time.
  Progress is saved every 100 messages.

## Recovery

| Situation | What to do |
| --- | --- |
| Script interrupted | Re-run the same command. Completed messages are skipped. |
| Some messages failed to archive | Check `status`, then re-run `archive`. Messages deleted from Gmail after listing are recorded as `not found in Gmail` and are not retried. |
| Verification failures | Fix the cause, then re-run `archive`. Messages that failed verification are re-uploaded. Then run `verify` again. |
| Revoke OAuth access | Delete `token_*.json` and remove the app at <https://myaccount.google.com/permissions>. |
| Restore a message to Gmail | Within 30 days, move it out of Trash in Gmail. After that, import the `.eml` from S3 using a mail client. |
| Workflow stopped at `max_runtime` | Run the workflow again. It continues from the state database in S3. |
| Lost `archive_state.sqlite3` | Objects in S3 still carry the Gmail ID and SHA-256 in their metadata. Do not run `cleanup` without a valid manifest. |

## Troubleshooting

| Error | Cause and fix |
| --- | --- |
| `ModuleNotFoundError: No module named 'google'` | The virtual environment isn't active. Run `source .venv/bin/activate`, or run `.venv/bin/python archive.py ...`. |
| `... is not a Desktop OAuth client (found: service_account)` | `credentials.json` is a service account key. Create an **OAuth client ID → Desktop app** instead. Delete the service account key in Cloud Console. |
| `Error 403: access_denied` ("can only be accessed by developer-approved testers") | Your Gmail address isn't a test user. Add it under **Google Auth Platform → Audience → Test users**, in the project that owns `credentials.json`. |
| `Gmail token ... could not be refreshed` / `invalid_grant` | The token expired (7 days in Testing mode) or access was revoked. Run `python archive.py --mode login`. Update the GitHub secrets if you use the workflows. |
| `Cannot access bucket` | Check the bucket name, the `--region`, and your AWS credentials (`aws sts get-caller-identity`). |
| `Gmail quota reached; pausing all workers` warnings | Expected a few times per run while the script finds your quota. A steady rate of about 1.5 messages a second means you are at the default 6,000 units-per-minute quota. Request a higher quota to go faster (see Important notes). |
| `No valid Gmail token ... no browser is available in CI` | The `GMAIL_TOKEN_READONLY`, `GMAIL_TOKEN_MODIFY` or `GMAIL_TOKEN_FULL` secret is missing or invalid. |

## GitHub Actions

Two workflows run the tool from GitHub. Both are triggered manually from the
**Actions** tab (**Run workflow**) or with `gh workflow run`; neither runs on a schedule:

| Workflow | Gmail access | What it does |
| --- | --- | --- |
| **Ingest Gmail to S3** (`ingest.yml`) | read-only | Runs `archive --newer-than` (only mail from the last `retention_days`, default 3 years), then `verify`, then a `prune` **dry run** whose result appears in the job summary. Manual trigger only. Inputs: `query`, `limit`, `workers`, `storage_class`, `max_runtime`, `run_verify`, `retention_days`. |
| **Clean up Gmail mailbox** (`cleanup.yml`) | full (modify for Trash) | Runs `prune`: saves attachments of emails older than `older_than_days` (default 1095), then deletes those emails. Then runs `sort-media`, moving photos, videos and audio still under `attachments/` into their own prefixes (a dry run only reports it). `permanent` is checked by default. Defaults to a dry run. A real run needs `dry_run` unchecked and `confirm` set to exactly `DELETE` (or `TRASH` with `permanent` unchecked). Never runs on a schedule. |

How the workflows behave:

- **Configuration is checked first.** The **Check configuration** step lists every
  missing setting before anything else runs.
- **State is shared through S3.** Each run downloads
  `s3://YOUR_BUCKET/state/archive_state.sqlite3`, works on it, and uploads it
  again, even if the run fails part-way. If the download fails, the upload is
  skipped, so a blank database never overwrites real progress. Bucket versioning
  keeps older copies.
- **Runs never overlap.** Both workflows share one concurrency group, so a second
  run waits for the first to finish.
- **Long jobs stop cleanly.** GitHub-hosted jobs are limited to 6 hours. Each run
  stops after `max_runtime` minutes and saves its progress. A cancelled run also
  saves its progress. Run the workflow again to continue. At the default Gmail
  quota a run archives about 5,000 messages an hour, so for the first full
  migration of a large mailbox use [Google Takeout](#bulk-import-with-google-takeout)
  instead.

### Required settings

Add these under **Settings → Secrets and variables → Actions**:

| Setting | Type | Needed by | Value |
| --- | --- | --- | --- |
| `AWS_REGION` | variable or secret | both | Bucket region, e.g. `us-east-1` |
| `S3_BUCKET` | variable or secret | both | Bucket name, e.g. `gmailstore` |
| `AWS_ACCESS_KEY_ID` + `AWS_SECRET_ACCESS_KEY` | secrets | both | IAM user access keys (option A below) |
| `AWS_ROLE_ARN` | secret | both | IAM role for OIDC (option B below). If set, it is used instead of access keys. |
| `GMAIL_TOKEN_READONLY` | secret | ingest, cleanup dry runs | Contents of `token_readonly.json` |
| `GMAIL_TOKEN_MODIFY` | secret | cleanup (real Trash runs) | Contents of `token_modify.json`. Can be a repository secret or a `mailbox-cleanup` environment secret. |
| `GMAIL_TOKEN_FULL` | secret | cleanup (real `permanent` runs, the default) | Contents of `token_full.json`. Store it only as a `mailbox-cleanup` environment secret. |
| `RETENTION_DAYS` | variable (optional) | ingest | Mail newer than this is archived in full; the ingest run's cleanup preview counts older mail. Default `1095` (3 years). Use the same value for the cleanup workflow's `older_than_days`. |

### 1. Create the Gmail tokens

While the OAuth app is in **Testing** mode, Google expires its tokens after 7 days.
That would break the workflows. Publish the app first:

1. Open the consent screen settings. In newer consoles, go to **Google Auth Platform → Audience**.
2. Click **Publish app** and set the status to **In production**.

For personal use you don't need Google's verification. You'll still see the
"Google hasn't verified this app" warning when you sign in.

Then create both token files on your Mac and store them as secrets:

```bash
python archive.py --mode login     # browser opens twice: read-only, then modify
gh secret set GMAIL_TOKEN_READONLY < token_readonly.json
gh secret set GMAIL_TOKEN_MODIFY < token_modify.json
```

To use permanent deletion from GitHub, also create the full-access token and
store it only in the protected environment (see step 3):

```bash
python archive.py --mode login --permanent   # browser opens a third time: full access
gh secret set GMAIL_TOKEN_FULL --env mailbox-cleanup < token_full.json
```

If you published the app *after* creating the tokens, delete `token_*.json` and
run `--mode login` again. Tokens issued in Testing mode still expire after 7 days.

### 2. Give GitHub access to AWS

Choose one option.

#### Option A: access keys (simplest)

Create an IAM user with the permissions in `aws/github-s3-policy.json` (edit the
bucket name if yours differs). Then store its keys and the other settings:

```bash
gh secret set AWS_ACCESS_KEY_ID          # paste when prompted
gh secret set AWS_SECRET_ACCESS_KEY      # paste when prompted
gh secret set AWS_REGION --body us-east-1
gh secret set S3_BUCKET --body gmailstore
```

Access keys don't expire, so treat them like a password. Rotate them
periodically, or move to option B.

#### Option B: OIDC role (recommended)

GitHub signs in to an IAM role with short-lived credentials. No AWS keys are
stored in GitHub.

```bash
ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)

# One time per AWS account (skip if the GitHub OIDC provider already exists)
aws iam create-open-id-connect-provider \
  --url https://token.actions.githubusercontent.com \
  --client-id-list sts.amazonaws.com

sed "s/ACCOUNT_ID/$ACCOUNT_ID/" aws/github-oidc-trust.json > /tmp/gmail-archive-trust.json
aws iam create-role --role-name gmail-archive-github \
  --assume-role-policy-document file:///tmp/gmail-archive-trust.json \
  --max-session-duration 21600
aws iam put-role-policy --role-name gmail-archive-github \
  --policy-name gmail-archive-s3 \
  --policy-document file://aws/github-s3-policy.json

gh secret set AWS_ROLE_ARN --body "arn:aws:iam::$ACCOUNT_ID:role/gmail-archive-github"
gh secret set AWS_REGION --body us-east-1
gh secret set S3_BUCKET --body gmailstore
```

About these policies:

- **Trust policy:** only allows runs from the `main` branch and from the
  `mailbox-cleanup` environment of `shehuj/Gmail-to-Amazon_Archive`.
- **Permissions policy:** only allows listing the bucket and reading and writing
  its objects.
- **Session length:** `--max-session-duration 21600` lets a run keep its AWS
  credentials for up to 6 hours.

Once `AWS_ROLE_ARN` is set, the workflows use it automatically. You can then
delete the access key secrets and deactivate the IAM user's keys.

### 3. Protect the cleanup workflow (optional)

The cleanup job runs in the `mailbox-cleanup` environment. GitHub creates it on
the first run, or you can create it yourself:

```bash
gh api -X PUT repos/shehuj/Gmail-to-Amazon_Archive/environments/mailbox-cleanup
```

Then go to **Settings → Environments → mailbox-cleanup** and set it up:

- **Required reviewer:** add yourself. Every cleanup run then waits for your
  approval before it can touch the mailbox. This is available on public
  repositories and on paid plans for private ones.
- **Modify token:** move `GMAIL_TOKEN_MODIFY` from the repository secrets into this
  environment, so only the cleanup job can read it:

  ```bash
  gh secret set GMAIL_TOKEN_MODIFY --env mailbox-cleanup < token_modify.json
  gh secret delete GMAIL_TOKEN_MODIFY
  ```

### 4. Seed the state database

If you have already archived from your Mac, upload your local state so the
workflows continue from it instead of listing and archiving from scratch:

```bash
aws s3 cp archive_state.sqlite3 s3://gmailstore/state/archive_state.sqlite3
```

From then on, the S3 copy is the source of truth. If you also run the script
locally:

- Add `--sync-state` to every local run. It downloads the state database from S3
  before the run (keeping the old local copy as `archive_state.sqlite3.bak`) and
  uploads it afterwards.
- Never run locally while a workflow is running.

### 5. Run the workflows

Both workflows run only when you trigger them; nothing runs on a schedule. Runs
never overlap: a second run waits for the first to finish.

#### Archive recent mail (ingest)

Run it whenever you want new mail backed up to S3. It only reads Gmail.

1. Open the repository's **Actions** tab and choose **Ingest Gmail to S3**.
2. Click **Run workflow**. Leave the defaults, or set `limit`, `workers`,
   `retention_days` (default 3 years), etc.
3. Click the green **Run workflow** button, then open the run to follow it.
4. When it finishes, the run's summary page shows the archive state and a
   **cleanup preview**: how many emails are older than 3 years and would be removed.

```bash
gh workflow run ingest.yml                       # defaults: last 3 years, verify on
gh workflow run ingest.yml -f limit=5000 -f workers=4
```

#### Clean up old mail (cleanup)

Run it when the preview shows old mail to remove. It saves the attachments of every
email older than `older_than_days` (photos, videos and audio to their own prefixes),
deletes those emails from Gmail, then moves any media still under `attachments/`
into `photos/`, `videos/` and `audio/`.

1. **Dry run first.** In **Actions**, choose **Clean up Gmail mailbox**, click
   **Run workflow** and keep `dry_run` checked. Nothing is changed.
2. **Check the result.** The run's summary page lists how many emails would be
   deleted, how many have attachments to save, and how many files would move to
   `photos/`, `videos/` and `audio/`.
3. **Optional trial.** Run again with `dry_run` unchecked, `confirm` set to
   `DELETE` and `limit` set to `100`, then check the new files in S3.
4. **Real run.** Run again with `dry_run` unchecked and `confirm` set to exactly
   `DELETE` (leave `limit` at `0`). Deleted emails can't be recovered from Gmail;
   only their attachments are kept.
5. **Check the result.** The summary shows the files saved, the emails deleted, the
   files moved and any failures. Emails whose attachments failed to save are kept;
   run the workflow again to retry them.

```bash
gh workflow run cleanup.yml                                                  # 1. dry run
gh workflow run cleanup.yml -f dry_run=false -f confirm=DELETE -f limit=100  # 3. trial
gh workflow run cleanup.yml -f dry_run=false -f confirm=DELETE               # 4. real run
```

To move emails to Trash instead of deleting them, uncheck `permanent` and type
`TRASH` (`-f permanent=false -f confirm=TRASH`).

#### Follow a run

```bash
gh run list --limit 5          # recent runs and their status
gh run watch                   # follow the latest run live
gh run view <run-id> --log     # full log of a finished run
```

Each run writes the archive state summary to the run's summary page.

### Workflow troubleshooting

| Error | Fix |
| --- | --- |
| `Check configuration`: `Missing ...` | Add each listed setting (see [Required settings](#required-settings)). |
| `Input required and not supplied: aws-region` | The run used an older workflow version. Push the latest workflows to `main` and run again. |
| `Could not assume role` / `Not authorized to perform sts:AssumeRoleWithWebIdentity` | The OIDC trust policy doesn't match the repository, branch or environment. Run from `main`, and check `aws/github-oidc-trust.json`. |
| `Cannot access bucket` / `AccessDenied` | Check `S3_BUCKET` and `AWS_REGION`, and that the IAM user or role has the permissions in `aws/github-s3-policy.json`. |
| `Gmail token ... could not be refreshed` | The token expired or was revoked. Publish the app to **In production**, run `--mode login`, and update the token secrets. |
| `No state database at ...` (cleanup) | Run the ingest workflow first, or seed the state database (step 4). |
| Run stopped with `--max-runtime reached` | Expected for long runs. Run the workflow again to continue. |
