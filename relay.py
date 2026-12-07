"""A small, durable webhook outbox. Python 3.11+, standard library only."""
import argparse
import email.utils
import json
import math
import os
import sqlite3
import time
import urllib.error
import urllib.parse
import urllib.request


def connect(path):
    db = sqlite3.connect(path, timeout=35)
    db.row_factory = sqlite3.Row
    db.executescript('''
    CREATE TABLE IF NOT EXISTS events (
      id TEXT PRIMARY KEY, payload TEXT NOT NULL, state TEXT NOT NULL,
      attempts INTEGER NOT NULL DEFAULT 0, due REAL NOT NULL DEFAULT 0);
    CREATE TABLE IF NOT EXISTS attempts (
      event_id TEXT, at REAL, status INTEGER, outcome TEXT, next_due REAL);
    ''')
    return db


def enqueue(db, key, payload):
    encoded = json.dumps(payload, sort_keys=True, ensure_ascii=False)
    with db:
        row = db.execute('SELECT payload FROM events WHERE id=?', (key,)).fetchone()
        if row:
            if row['payload'] != encoded:
                raise ValueError('Event ID already exists with a different payload')
            return False
        db.execute('INSERT INTO events(id,payload,state) VALUES(?,?,?)',
                   (key, encoded, 'pending'))
    return True


class NoRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def send(url, payload, event_id):
    parsed = urllib.parse.urlsplit(url)
    if parsed.scheme not in ('http', 'https') or not parsed.hostname or parsed.username or parsed.password:
        raise ValueError('Use an http(s) URL without embedded credentials')
    if parsed.scheme == 'http' and parsed.hostname not in ('localhost', '127.0.0.1', '::1'):
        raise ValueError('Remote webhook destinations require HTTPS')
    request = urllib.request.Request(url, data=payload.encode('utf-8'), headers={
        'Content-Type': 'application/json', 'Idempotency-Key': event_id,
        'User-Agent': 'AlaskaRelay/0.1'})
    try:
        with urllib.request.build_opener(NoRedirect).open(request, timeout=10) as response:
            return response.status, response.headers.get('Retry-After')
    except urllib.error.HTTPError as exc:
        status, retry_after = exc.code, exc.headers.get('Retry-After')
        exc.close()
        return status, retry_after
    except (urllib.error.URLError, TimeoutError, OSError):
        return 0, None


def delay(value, now, attempt):
    fallback = min(3600, 2 ** min(attempt, 12))
    if not value:
        return fallback
    try:
        seconds = float(value)
    except ValueError:
        try:
            seconds = email.utils.parsedate_to_datetime(value).timestamp() - now
        except (ValueError, TypeError, OverflowError):
            return fallback
    return max(1, seconds) if math.isfinite(seconds) else fallback


def process_one(db, url, transport=send, now=None, max_attempts=8):
    """One consumer transaction; pending events survive crashes (at-least-once)."""
    now = time.time() if now is None else now
    db.execute('BEGIN IMMEDIATE')
    try:
        row = db.execute("SELECT * FROM events WHERE state='pending' AND due<=? ORDER BY due,id LIMIT 1", (now,)).fetchone()
        if not row:
            db.commit()
            return None
        status, retry_after = transport(url, row['payload'], row['id'])
        count = row['attempts'] + 1
        retryable = status == 0 or status in (408, 425, 429) or 500 <= status < 600
        state = 'delivered' if 200 <= status < 300 else ('pending' if retryable and count < max_attempts else 'failed')
        due = now + delay(retry_after, now, count) if state == 'pending' else 0
        db.execute('UPDATE events SET state=?,attempts=?,due=? WHERE id=?', (state, count, due, row['id']))
        db.execute('INSERT INTO attempts VALUES(?,?,?,?,?)', (row['id'], now, status, state, due))
        db.commit()
        return {'id': row['id'], 'state': state, 'status': status, 'attempts': count, 'next_due': due}
    except BaseException:
        db.rollback()
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--db', default='relay.sqlite3')
    sub = parser.add_subparsers(dest='command', required=True)
    add = sub.add_parser('enqueue', help='Store a JSON payload; does not send it')
    add.add_argument('id')
    add.add_argument('file')
    worker = sub.add_parser('work', help='Send due events to RELAY_WEBHOOK_URL')
    worker.add_argument('--once', action='store_true')
    sub.add_parser('status')
    args = parser.parse_args()
    with connect(args.db) as db:
        if args.command == 'enqueue':
            with open(args.file, encoding='utf-8-sig') as source:
                print('queued' if enqueue(db, args.id, json.load(source)) else 'already queued')
        elif args.command == 'status':
            print(json.dumps([dict(r) for r in db.execute('SELECT id,state,attempts,due FROM events ORDER BY id')], indent=2))
        else:
            url = os.environ.get('RELAY_WEBHOOK_URL')
            if not url:
                parser.error('Set RELAY_WEBHOOK_URL before starting the worker')
            while True:
                result = process_one(db, url)
                if result:
                    print(json.dumps(result), flush=True)
                if args.once:
                    break
                if not result:
                    time.sleep(1)


if __name__ == '__main__':
    main()
