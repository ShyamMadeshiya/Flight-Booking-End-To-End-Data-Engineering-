"""Read Shyam Madeshiya's source CSV using GitHub REST API; write incremental Bronze CSV."""
import csv
import io
import json
import logging
import os
import re
import time
import hashlib
from urllib.parse import urlencode
from email.utils import parsedate_to_datetime
from datetime import datetime, timezone

import requests

FIELDS = "num_passengers sales_channel trip_type purchase_lead length_of_stay flight_hour flight_day route booking_origin wants_extra_baggage wants_preferred_seat wants_in_flight_meals flight_duration booking_complete booking_id updated_at change_id".split()
LOG = logging.getLogger(__name__)
SOURCE_REPO = "ShyamMadeshiya/ShyamMadeshiya"
SOURCE_FILE = "flight_booking.csv"


def get(url, accept="application/vnd.github+json", token=None):
    """Initial request + four retries, respecting GitHub throttling headers."""
    headers = {"Accept": accept}
    if token and url.startswith("https://api.github.com/"):
        headers["Authorization"] = f"Bearer {token}"
    for attempt in range(5):
        try:
            response = requests.get(url, headers=headers, timeout=(10, 60))
        except (requests.Timeout, requests.ConnectionError):
            if attempt == 4:
                raise
            delay = 2 ** attempt
        else:
            h = response.headers
            throttled = response.status_code == 429 or (
                response.status_code == 403 and (
                    h.get("X-RateLimit-Remaining") == "0" or "Retry-After" in h
                    or "rate limit" in response.text.lower()))
            if not throttled and not 500 <= response.status_code < 600:
                response.raise_for_status()
                return response
            if attempt == 4:
                response.raise_for_status()
            delay = 2 ** attempt
            if throttled:
                # GitHub recommends at least one minute for secondary limits
                # when no explicit wait or primary reset is supplied.
                delay = max(delay, 60 if not h.get("Retry-After") and h.get("X-RateLimit-Remaining") != "0" else 0)
                if h.get("X-RateLimit-Remaining") == "0":
                    if not h.get("X-RateLimit-Reset"):
                        raise RuntimeError("Missing GitHub rate-limit reset time")
                    delay = max(delay, int(h["X-RateLimit-Reset"]) - time.time() + 1)
            if h.get("Retry-After"):
                try:
                    seconds = int(h["Retry-After"])
                except ValueError:
                    seconds = (parsedate_to_datetime(h["Retry-After"]) - datetime.now(timezone.utc)).total_seconds()
                delay = max(delay, seconds)
        if delay > 900:
            raise RuntimeError("Rate-limit wait exceeds 15 minutes; retry the DAG after reset")
        LOG.warning("Temporary HTTP error; retry %s after %.1f seconds", attempt + 1, delay)
        time.sleep(delay)
    raise RuntimeError("Retry exhausted")


def read_csv(text):
    reader = csv.DictReader(io.StringIO(text.lstrip("\ufeff"), newline=""))
    if len(reader.fieldnames or []) != len(FIELDS) or set(reader.fieldnames or []) != set(FIELDS):
        raise ValueError("Expected the original 14 fields plus booking_id, updated_at, change_id")
    rows = list(reader)
    if any(None in r or any(v is None for v in r.values()) for r in rows):
        raise ValueError("Malformed CSV record")
    return rows


def csv_text(rows):
    buf = io.StringIO(newline="")
    writer = csv.DictWriter(buf, fieldnames=FIELDS)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()


def fetch_changes(repo, after, previous_revision="", token=None, ref="main"):
    """Paginate real file commit history; fetch only the latest pinned CSV revision.

    GitHub does not paginate CSV rows. On a changed revision the complete snapshot
    is transferred in memory; only new change IDs are returned to Bronze.
    """
    if previous_revision.startswith("release:"):
        raise ValueError("Source mode changed; use a fresh dataset")
    base = f"https://api.github.com/repos/{repo}"
    url = f"{base}/commits?" + urlencode({"sha": ref, "path": SOURCE_FILE, "per_page": 2})
    latest = None
    found_previous = not previous_revision
    pages = 0
    while url:
        response = get(url, token=token)
        commits = response.json()
        pages += 1
        if commits and latest is None:
            latest = commits[0]["sha"]
        if previous_revision and any(c["sha"] == previous_revision for c in commits):
            found_previous = True
            break
        url = response.links.get("next", {}).get("url")
    if not latest:
        raise ValueError("No commits found for source CSV; verify repository, branch and access")
    if not found_previous:
        raise ValueError("Previous source revision is absent from history; check branch or history rewrite")
    LOG.info("GitHub commit-list pages=%d latest=%s", pages, latest)
    if latest == previous_revision:
        LOG.info("Unchanged source revision: CSV download skipped")
        return [], after, pages, latest
    # Pin the content to the commit selected above, not the moving branch HEAD.
    url = f"{base}/contents/{SOURCE_FILE}?" + urlencode({"ref": latest})
    response = get(url, accept="application/vnd.github.raw+json", token=token)
    rows = read_csv(response.content.decode("utf-8-sig"))
    rows.sort(key=lambda row: int(row["change_id"]))
    ids = [int(row["change_id"]) for row in rows]
    if ids != list(range(1, len(rows)+1)) or not rows:
        raise ValueError("Expected nonempty append-only history with contiguous change IDs starting at 1")
    upper = len(rows)
    if upper < after:
        raise ValueError("Source change log was truncated")
    if previous_revision and upper == after:
        raise ValueError("Source changed without a new change_id; append versions instead of editing old rows")
    changes = [row for row in rows if int(row["change_id"]) > after]
    LOG.info("Snapshot rows downloaded=%d; incremental rows=%d; before=%d upper=%d",
             len(rows), len(changes), after, upper)
    return changes, upper, pages, latest


def fetch_release_changes(repo, after, previous_revision="", token=None, tag="flight-data"):
    """Real GitHub API pagination of asset metadata; download only new data batches."""
    base = f"https://api.github.com/repos/{repo}"
    release = get(f"{base}/releases/tags/{tag}", token=token).json()
    revision = f"release:{release['id']}"
    if previous_revision and previous_revision != revision:
        raise ValueError("Source mode or release changed; use a fresh dataset")
    url = f"{base}/releases/{release['id']}/assets?per_page=2"
    assets = {}
    pages = 0
    while url:
        response = get(url, token=token)
        pages += 1
        for asset in response.json():
            match = re.fullmatch(r"flight_(\d+)_(\d+)\.csv", asset["name"])
            if match and asset["state"] == "uploaded":
                lo, hi = map(int, match.groups())
                if hi < lo or lo < 1:
                    raise ValueError("Invalid source batch range")
                if lo in assets and assets[lo][1]["id"] != asset["id"]:
                    raise ValueError("Overlapping source batches")
                assets[lo] = (hi, asset)
        url = response.links.get("next", {}).get("url")
    LOG.info("GitHub asset-list pages=%s", pages)
    if not assets:
        raise ValueError("No flight source assets found")
    # Check the whole append-only manifest, not just newly downloaded assets.
    expected = 1
    for lo, (hi, _) in sorted(assets.items()):
        if lo != expected:
            raise ValueError(f"Missing or overlapping source batch at change {expected}")
        expected = hi + 1
    upper = expected - 1
    if upper < after:
        raise ValueError("Source history was reset")
    rows = []
    for lo, (hi, asset) in sorted(assets.items()):
        if hi <= after:
            continue
        if lo <= after:
            raise ValueError("Watermark must be at an immutable batch boundary")
        response = get(asset["url"], "application/octet-stream", token)
        if response.headers.get("Content-Type", "").startswith("application/json"):
            # Public release download fallback when GitHub returns metadata.
            response = get(asset["browser_download_url"], "application/octet-stream")
        batch = read_csv(response.content.decode("utf-8-sig"))
        if [int(r["change_id"]) for r in batch] != list(range(lo, hi+1)):
            raise ValueError(f"Wrong change IDs in {asset['name']}")
        rows.extend(batch)
    if len(rows) != upper - after:
        raise ValueError("Source count mismatch")
    return rows, upper, pages, revision


def ingest(env, project, dataset, bucket, source_repo=SOURCE_REPO, source_ref="main", source_tag="", location="us-central1", **context):
    """Airflow PythonOperator callable. Watermark is advanced only by Spark publish."""
    from google.cloud import bigquery, storage
    bq = bigquery.Client(project=project)
    base = f"{project}.{dataset}"
    run = hashlib.sha256(f"{env}:{context['run_id']}".encode()).hexdigest()[:24]
    def query(sql, **params):
        config = bigquery.QueryJobConfig(query_parameters=[bigquery.ScalarQueryParameter(k, "INT64" if isinstance(v, int) else "STRING", v) for k,v in params.items()])
        return bq.query(sql, location=location, job_config=config).result()
    # Initial setup is idempotent; the dataset itself is created once in GCP.
    query(f"""CREATE TABLE IF NOT EXISTS `{base}.pipeline_watermark` (last_change_id INT64, source_revision STRING);
        MERGE `{base}.pipeline_watermark` T USING (SELECT 0 AS last_change_id) S
        ON TRUE WHEN NOT MATCHED THEN INSERT (last_change_id,source_revision) VALUES (S.last_change_id,'');
        CREATE TABLE IF NOT EXISTS `{base}.pipeline_run_log` (run_id STRING, status STRING,
        started_at TIMESTAMP, ended_at TIMESTAMP, watermark_before INT64, watermark_after INT64, revision_before STRING, revision_after STRING,
        api_pages INT64, source_count INT64, rejected_count INT64, duplicate_count INT64,
        inserted_count INT64, updated_count INT64, unchanged_count INT64, target_count INT64, error_message STRING);""")
    old = list(query(f"SELECT watermark_before,revision_before FROM `{base}.pipeline_run_log` WHERE run_id=@run", run=run))
    checkpoint = list(query(f"SELECT last_change_id,source_revision FROM `{base}.pipeline_watermark`"))[0]
    before = old[0].watermark_before if old else checkpoint.last_change_id
    previous_revision = (old[0].revision_before if old else checkpoint.source_revision) or ""
    query(f"""MERGE `{base}.pipeline_run_log` T USING (SELECT @run AS run_id) S ON T.run_id=S.run_id
        WHEN NOT MATCHED THEN INSERT (run_id,status,started_at,watermark_before,revision_before)
        VALUES (S.run_id,'RUNNING',CURRENT_TIMESTAMP(),@before,@revision)""", run=run, before=before, revision=previous_revision)
    path = f"source-{env}/run={run}/flight_booking.csv"
    blob = storage.Client(project=project).bucket(bucket).blob(path)
    try:
        if blob.exists():
            blob.reload()
            meta = json.loads(blob.metadata["batch"])
            if meta["before"] != before or meta["previous_revision"] != previous_revision:
                raise ValueError("Raw batch watermark mismatch")
        else:
            from airflow.models import Variable
            token = os.getenv("GITHUB_TOKEN") or Variable.get("github_source_token", default_var="")
            if source_tag:
                rows, upper, pages, revision = fetch_release_changes(source_repo, before, previous_revision, token, source_tag)
            else:
                rows, upper, pages, revision = fetch_changes(source_repo, before, previous_revision, token, source_ref)
            meta = dict(before=before, upper=upper, pages=pages, source_count=len(rows),
                        previous_revision=previous_revision, revision=revision)
            blob.metadata = {"batch": json.dumps(meta)}
            # Atomic create; retries cannot overwrite a completed Bronze object.
            blob.upload_from_string(csv_text(rows), content_type="text/csv", if_generation_match=0)
        LOG.info("Raw batch %s: %s", path, meta)
        return dict(meta, run_id=run, path=path, uri=f"gs://{bucket}/{path}")
    except Exception as exc:
        try:
            query(f"""UPDATE `{base}.pipeline_run_log` SET status='FAILED',ended_at=CURRENT_TIMESTAMP(),error_message=@error
                WHERE run_id=@run AND status!='SUCCESS'""", error=str(exc)[:2000], run=run)
        except Exception:
            LOG.exception("Could not write failure audit")
        raise


def self_test():
    """Offline tests only: no CSV on disk, no API calls and no GCP required."""
    from unittest.mock import patch, Mock
    def row(i):
        return dict.fromkeys(FIELDS, "") | {"change_id": str(i), "booking_id": "B1"}
    def resp(body=None, next_url=None, data=b""):
        r = Mock(); r.json.return_value = body; r.content = data
        r.links = {"next": {"url": next_url}} if next_url else {}
        return r
    latest, old = "b"*40, "a"*40
    snapshot = csv_text([row(i) for i in range(1, 4)]).encode()
    with patch(__name__+".get", side_effect=[resp([{"sha": latest}], "https://api.github.com/next"),
            resp([{"sha": old}]), resp(data=snapshot)]) as mocked:
        rows, upper, pages, rev = fetch_changes(SOURCE_REPO, 2, old)
        assert (len(rows), upper, pages, rev) == (1, 3, 2, latest)
        assert "ref="+latest in mocked.call_args.args[0]
    with patch(__name__+".get", return_value=resp([{"sha": latest}])) as mocked:
        assert fetch_changes(SOURCE_REPO, 3, latest) == ([], 3, 1, latest)
        assert mocked.call_count == 1
    with patch(__name__+".get", side_effect=[resp([{"sha": latest}], "https://api.github.com/next"),
            resp([{"sha": old}]), resp(data=snapshot)]):
        assert len(fetch_changes(SOURCE_REPO, 0)[0]) == 3
    with patch(__name__+".get", side_effect=[resp([{"sha": latest}]), resp(data=snapshot)]):
        try: fetch_changes(SOURCE_REPO, 4)
        except ValueError: pass
        else: raise AssertionError("Truncation was not rejected")
    with patch(__name__+".get", return_value=resp([{"sha": latest}])):
        try: fetch_changes(SOURCE_REPO, 2, old)
        except ValueError: pass
        else: raise AssertionError("Missing revision was not rejected")
    r1=Mock(status_code=429, headers={"Retry-After":"3"}); r2=Mock(status_code=503,headers={}); r3=Mock(status_code=200,headers={})
    with patch("requests.get", side_effect=[r1,r2,r3]), patch("time.sleep") as wait:
        assert get("https://api.github.com/example") is r3
        assert [c.args[0] for c in wait.call_args_list] == [3,2]
    def asset(i):
        return {"name": f"flight_{i:08d}_{i:08d}.csv", "state":"uploaded", "id":i,
                "url":f"https://api.github.com/assets/{i}"}
    new_asset = resp(data=csv_text([row(3)]).encode()); new_asset.headers = {"Content-Type":"application/octet-stream"}
    with patch(__name__+".get", side_effect=[resp({"id": 7}),
            resp([asset(1),asset(2)], "https://api.github.com/next"), resp([asset(3)]), new_asset]) as mocked:
        rows, upper, pages, revision = fetch_release_changes(SOURCE_REPO,2,"release:7")
        assert (len(rows), upper, pages, revision) == (1,3,2,"release:7")
        assert mocked.call_args.args[0] == "https://api.github.com/assets/3"
        assert mocked.call_count == 4
    with patch(__name__+".get", side_effect=[resp({"id":7}), resp([asset(1),asset(2)], "https://api.github.com/next"), resp([asset(3)])]) as mocked:
        assert fetch_release_changes(SOURCE_REPO,3,"release:7") == ([],3,2,"release:7")
        assert mocked.call_count == 3
    print("8 offline checks passed (direct and optional batch modes, pagination, retry and safety)")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser(description="Preview the original GitHub flight CSV without copying it into the pipeline repository")
    parser.add_argument("--preview", action="store_true")
    parser.add_argument("--self-test", action="store_true")
    parser.add_argument("--repo", default=SOURCE_REPO)
    parser.add_argument("--ref", default="main")
    parser.add_argument("--tag", default="", help="Optional paginated assets in the SAME source repository")
    parser.add_argument("--after", type=int, default=0)
    parser.add_argument("--revision", default="")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    if args.self_test:
        self_test()
    elif args.preview:
        if args.tag:
            rows, upper, pages, revision = fetch_release_changes(args.repo, args.after, args.revision, os.getenv("GITHUB_TOKEN"), args.tag)
        else:
            rows, upper, pages, revision = fetch_changes(args.repo, args.after, args.revision, os.getenv("GITHUB_TOKEN"), args.ref)
        print(f"Pages={pages}, incremental_rows={len(rows)}, upper={upper}, revision={revision}")
    else:
        parser.error("Choose --preview or --self-test")
