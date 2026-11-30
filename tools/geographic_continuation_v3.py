"""Account sessions over a stable geographic query and charged request history.

Only a terminal, known READ failure may retire unfinished read checkpoints. An
unacknowledged transaction or producer crash leaves the operation active. The
parent still has to prove process/Route cleanup before another child can start.
"""
import hashlib
import json
import os
from contextlib import contextmanager

from tools.geographic_continuation import ContinuationStore as LegacyStore, encoded, uncertain
from tools.read_result import IDENTITY_ENV, ReadFailure, facts

VERSION = 'dy-geographic-continuation-v3'
IDENTITY_KEYS = {'operation_token', 'attempt_id', 'account_id', 'phase', 'payload_hash'}


def parse_options(value):
    if isinstance(value, str):
        value = json.loads(value)
    required = {'version', 'state_path', 'scope_id', 'query_id', 'batch_id', 'read_identity', 'auth_generation'}
    if not isinstance(value, dict) or not required <= set(value) or set(value) - required - {'cursor_compatibility'}:
        raise ValueError('invalid geographic v3 options')
    if value['version'] != VERSION:
        raise ValueError('invalid geographic v3 version')
    from tools.geographic_continuation import parse_options as legacy_parse
    legacy_parse({key: value[key] for key in ('state_path', 'scope_id', 'query_id', 'batch_id')})
    identity = value['read_identity']
    if (not isinstance(identity, dict) or set(identity) != IDENTITY_KEYS
            or any(not isinstance(v, str) or not v or len(v) > 512 or '\x00' in v for v in identity.values())
            or identity['phase'] != 'search'):
        raise ValueError('invalid geographic read identity')
    generation = value['auth_generation']
    if not isinstance(generation, str) or not generation or len(generation) > 2048 or '\x00' in generation:
        raise ValueError('invalid geographic authentication generation')
    if value.get('cursor_compatibility', 'unknown') not in {'unknown', 'rejected', 'verified'}:
        raise ValueError('invalid geographic cursor compatibility')
    return dict(value)


class ContinuationStore(LegacyStore):
    version = VERSION

    def __init__(self, options, *, cursor_verifier=None):
        parsed = parse_options(options)
        if json.loads(os.environ.get(IDENTITY_ENV, 'null')) != parsed['read_identity']:
            raise ValueError('geographic read identity does not match protected producer')
        self._mutation_uncertain = False
        self._cursor_verifier = cursor_verifier
        self._operation_started = False
        super().__init__(parsed)
        self.logical_query_id = self.query_id
        self.identity = parsed['read_identity']
        self.token = self.identity['operation_token']
        self.generation = parsed['auth_generation']
        with self.transaction() as db:
            for statement in (
                'CREATE TABLE IF NOT EXISTS geo_logical_queries (id TEXT PRIMARY KEY, parameters TEXT NOT NULL, active_session TEXT NOT NULL)',
                'CREATE TABLE IF NOT EXISTS geo_sessions (id TEXT PRIMARY KEY, logical_query TEXT NOT NULL, account_id TEXT NOT NULL, generation TEXT NOT NULL, continuity TEXT NOT NULL, needs_restart INTEGER NOT NULL DEFAULT 0)',
                'CREATE TABLE IF NOT EXISTS geo_operations (token TEXT PRIMARY KEY, identity TEXT NOT NULL, session_id TEXT NOT NULL, batch_id TEXT NOT NULL, status TEXT NOT NULL, result TEXT NOT NULL)',
                'CREATE TABLE IF NOT EXISTS geo_v3_batches (query_id TEXT NOT NULL, id TEXT NOT NULL, limit_count INTEGER NOT NULL, summary TEXT, PRIMARY KEY(query_id,id))',
                'CREATE TABLE IF NOT EXISTS geo_author_charges (query_id TEXT NOT NULL, author_id TEXT NOT NULL, attempts INTEGER NOT NULL, PRIMARY KEY(query_id,author_id))',
            ):
                db.execute(statement)

    @contextmanager
    def transaction(self):
        try:
            with self.db:
                self.db.execute('BEGIN IMMEDIATE')
                yield self.db
        except BaseException:
            # Even a non-SQL exception at a commit boundary cannot become a
            # timeout-based invitation to retry. No inferred rollback receipt.
            self._mutation_uncertain = True
            raise

    def begin(self, parameters, limit):
        if parameters['account_id'] != self.identity['account_id']:
            raise ValueError('geographic actual account mismatch')
        logical_parameters = {k: v for k, v in parameters.items() if k != 'account_id'}
        with self.transaction() as db:
            old_op = db.execute('SELECT * FROM geo_operations WHERE token=?', (self.token,)).fetchone()
            if old_op:
                # A replay is not a fresh external-call claim, including when
                # the earlier process completed but lost its return value.
                uncertain()
            logical = db.execute('SELECT * FROM geo_logical_queries WHERE id=?', (self.logical_query_id,)).fetchone()
            if logical and logical['parameters'] != encoded(logical_parameters):
                raise ValueError('geographic logical query mismatch')
            if db.execute("SELECT 1 FROM geo_operations WHERE status='active'").fetchone():
                uncertain()
            prior_batch = db.execute('SELECT * FROM geo_v3_batches WHERE query_id=? AND id=?', (self.logical_query_id, self.batch_id)).fetchone()
            if prior_batch and prior_batch['limit_count'] != limit:
                raise ValueError('geographic logical batch mismatch')
            if prior_batch and prior_batch['summary']:
                completed = json.loads(prior_batch['summary'])
                if completed['account_id'] != self.identity['account_id'] or completed['auth_generation'] != self.generation:
                    raise ValueError('completed capture requires original identity or parent artifact reconciliation')
            if db.execute('SELECT 1 FROM geo_v3_batches WHERE query_id=? AND id!=? AND summary IS NULL', (self.logical_query_id, self.batch_id)).fetchone():
                uncertain()
            previous = db.execute('SELECT * FROM geo_sessions WHERE id=?', (logical['active_session'],)).fetchone() if logical else None
            changed = previous and (previous['account_id'] != self.identity['account_id'] or previous['generation'] != self.generation or previous['needs_restart'])
            if previous and not changed:
                self.query_id = previous['id']
            else:
                self.query_id = hashlib.sha256(encoded([self.logical_query_id, self.token, self.identity['account_id'], self.generation]).encode()).hexdigest()
                continuity = dict(mode='initial', reason='', source_session_id=None, unused_old_page_disposition='none')
                page, search_id = parameters['start_page'], ''
                if previous:
                    compatibility = self.options.get('cursor_compatibility', 'unknown')
                    carry = (not previous['needs_restart'] and compatibility == 'verified' and self._cursor_verifier is not None
                             and self._cursor_verifier(dict(previous), dict(self.identity), self.generation) is True)
                    continuity = dict(mode='carry_verified' if carry else 'restart_degraded',
                        reason='verified_compatibility' if carry else ('empty_result_restart' if previous['needs_restart'] == 2 else 'unfinished_item_retired' if previous['needs_restart'] else 'cursor_' + ('rejected' if compatibility == 'rejected' else 'compatibility_unverified')),
                        source_session_id=previous['id'], unused_old_page_disposition='retained_not_reused')
                    if carry:
                        old_query = db.execute('SELECT * FROM geo_queries WHERE id=?', (previous['id'],)).fetchone()
                        page, search_id = old_query['page'], old_query['search_id']
                db.execute('INSERT INTO geo_sessions(id,logical_query,account_id,generation,continuity) VALUES(?,?,?,?,?)',
                           (self.query_id, self.logical_query_id, self.identity['account_id'], self.generation, encoded(continuity)))
                db.execute('INSERT INTO geo_queries(id,parameters,page,search_id) VALUES(?,?,?,?)', (self.query_id, encoded(parameters), page, search_id))
                db.execute('INSERT INTO geo_logical_queries VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET active_session=excluded.active_session',
                           (self.logical_query_id, encoded(logical_parameters), self.query_id))
            db.execute('INSERT OR IGNORE INTO geo_v3_batches(query_id,id,limit_count) VALUES(?,?,?)', (self.logical_query_id, self.batch_id, limit))
            db.execute("INSERT OR IGNORE INTO geo_batches(query_id,id,limit_count,status) VALUES(?,?,?,'running')", (self.query_id, self.batch_id, limit))
            db.execute("INSERT INTO geo_operations VALUES(?,?,?,?,'active','{}')", (self.token, encoded(self.identity), self.query_id, self.batch_id))
        self._operation_started = True
        return bool(prior_batch and prior_batch['summary'])

    def seen(self, content_id):
        return self.db.execute("SELECT 1 FROM geo_items i JOIN geo_sessions s ON s.id=i.query_id WHERE s.logical_query=? AND i.content_id=? AND i.status='complete'", (self.logical_query_id, content_id)).fetchone() is not None

    def items(self):
        rows = self.db.execute("SELECT i.content_id,i.body FROM geo_items i JOIN geo_sessions s ON s.id=i.query_id WHERE s.logical_query=? AND i.batch_id=? AND i.status='complete' ORDER BY i.ordinal,i.rowid", (self.logical_query_id, self.batch_id))
        for row in rows:
            yield row['content_id'], json.loads(row['body'])

    def batch_count(self):
        return self.db.execute("SELECT count(*) FROM geo_items i JOIN geo_sessions s ON s.id=i.query_id WHERE s.logical_query=? AND i.batch_id=? AND i.status='complete'", (self.logical_query_id, self.batch_id)).fetchone()[0]

    def comments(self, content_id):
        rows = self.db.execute("SELECT c.body FROM geo_comments c JOIN geo_items i ON i.query_id=c.query_id AND i.content_id=c.content_id JOIN geo_sessions s ON s.id=i.query_id WHERE s.logical_query=? AND i.batch_id=? AND i.content_id=? AND i.status='complete' ORDER BY c.rowid", (self.logical_query_id, self.batch_id, content_id))
        for row in rows:
            yield json.loads(row[0])

    def start_page(self, max_pages):
        with self.transaction() as db:
            parameters = json.loads(db.execute('SELECT parameters FROM geo_logical_queries WHERE id=?', (self.logical_query_id,)).fetchone()[0])
            if parameters.get('search_page_limit', max_pages) != max_pages:
                raise ValueError('geographic page budget changed')
            requested = db.execute('SELECT coalesce(sum(q.requested),0) FROM geo_queries q JOIN geo_sessions s ON s.id=q.id WHERE s.logical_query=?', (self.logical_query_id,)).fetchone()[0]
            if self.query()['in_flight']:
                uncertain()
            exhausted = requested >= max_pages
            if not exhausted:
                db.execute('UPDATE geo_queries SET in_flight=1,requested=requested+1 WHERE id=?', (self.query_id,))
        if exhausted:
            # No write occurred, and the empty transaction returned normally.
            # An uncertain commit never reaches this known READ budget result.
            raise ReadFailure('SEARCH_PAGE_BUDGET_EXHAUSTED', 'request_budget', 'shared')

    def author(self, account, author):
        row = super().author(account, author)
        if row:
            return row
        charge = self.db.execute('SELECT attempts FROM geo_author_charges WHERE query_id=? AND author_id=?', (self.logical_query_id, author)).fetchone()
        if charge and charge[0] >= 2:
            return dict(status='failed', body='{}', attempts=charge[0], reason='logical_author_budget_exhausted')
        return None

    def start_author_request(self, account, author):
        with self.transaction() as db:
            row = super().author(account, author)
            total = db.execute('SELECT attempts FROM geo_author_charges WHERE query_id=? AND author_id=?', (self.logical_query_id, author)).fetchone()
            if (total and total[0] >= 2) or (row and (row['status'] == 'pending' or row['attempts'] >= 2)):
                uncertain()
            if row and row['status'] != 'empty_response':
                raise ValueError('geographic author request already settled')
            db.execute("INSERT INTO geo_authors(account_id,author_id,status,attempts) VALUES(?,?,'pending',1) ON CONFLICT(account_id,author_id) DO UPDATE SET status='pending',attempts=attempts+1", (account, author))
            db.execute('INSERT INTO geo_author_charges VALUES(?,?,1) ON CONFLICT(query_id,author_id) DO UPDATE SET attempts=attempts+1', (self.logical_query_id, author))

    def _summary(self):
        query = self.query()
        session = self.db.execute('SELECT * FROM geo_sessions WHERE id=?', (self.query_id,)).fetchone()
        requested = self.db.execute('SELECT coalesce(sum(q.requested),0) FROM geo_queries q JOIN geo_sessions s ON s.id=q.id WHERE s.logical_query=?', (self.logical_query_id,)).fetchone()[0]
        authors = self.db.execute('SELECT coalesce(sum(attempts),0) FROM geo_author_charges WHERE query_id=?', (self.logical_query_id,)).fetchone()[0]
        return dict(version=VERSION, scope_id=self.options['scope_id'], query_id=self.logical_query_id,
            batch_id=self.batch_id, status='complete', count=self.batch_count(), exhausted=bool(query['exhausted']),
            next_page=query['page'], search_id=query['search_id'], session_id=self.query_id,
            read_identity=self.identity, account_id=self.identity['account_id'], auth_generation=self.generation,
            continuity=json.loads(session['continuity']), aggregate=dict(search_requests=requested, author_requests=authors))

    def complete_batch(self):
        with self.transaction() as db:
            if self.query()['in_flight'] or db.execute("SELECT 1 FROM geo_items WHERE query_id=? AND status='pending'", (self.query_id,)).fetchone():
                uncertain()
            summary = self._summary()
            db.execute("UPDATE geo_batches SET status='complete',exhausted=?,next_page=?,search_id=? WHERE query_id=? AND id=?", (int(summary['exhausted']), summary['next_page'], summary['search_id'], self.query_id, self.batch_id))
            db.execute('UPDATE geo_v3_batches SET summary=? WHERE query_id=? AND id=? AND summary IS NULL', (encoded(summary), self.logical_query_id, self.batch_id))

    def summary(self):
        row = self.db.execute('SELECT summary FROM geo_v3_batches WHERE query_id=? AND id=?', (self.logical_query_id, self.batch_id)).fetchone()
        if not row or not row[0]:
            uncertain()
        result = json.loads(row[0])
        # Re-publication is a new, bound producer operation, not a new search.
        result['read_identity'] = dict(self.identity)
        return result

    def finish_success(self):
        with self.transaction() as db:
            result = db.execute("UPDATE geo_operations SET status='complete',result=? WHERE token=? AND identity=? AND status='active'", (encoded(self.summary()), self.token, encoded(self.identity)))
            if result.rowcount != 1:
                uncertain()

    def reconcile_failure(self, error):
        status, kind, scope, code = facts(error)
        if (not self._operation_started or self._mutation_uncertain or status != 'failed'
                or kind not in {'empty_output', 'auth_invalid', 'browser_start', 'search_timeout', 'network', 'verification', 'rate_limit', 'exit_changed', 'execution_lost', 'cancelled', 'request_budget'}):
            return False
        with self.transaction() as db:
            operation = db.execute('SELECT * FROM geo_operations WHERE token=?', (self.token,)).fetchone()
            if not operation or operation['identity'] != encoded(self.identity) or operation['status'] != 'active':
                uncertain()
            pending = db.execute("SELECT count(*) FROM geo_items WHERE query_id=? AND status='pending'", (self.query_id,)).fetchone()[0]
            # These requests are reads. Preserve charged usage, the fetched page,
            # partial evidence and original operation outcome. Never erase them.
            db.execute("UPDATE geo_items SET status='abandoned' WHERE query_id=? AND status='pending'", (self.query_id,))
            db.execute("UPDATE geo_authors SET status='failed',reason='known_read_failure' WHERE account_id=? AND status IN ('pending','empty_response')", (self.identity['account_id'],))
            db.execute('UPDATE geo_queries SET in_flight=0 WHERE id=?', (self.query_id,))
            if pending or kind == 'empty_output':
                db.execute('UPDATE geo_sessions SET needs_restart=? WHERE id=?', (2 if kind == 'empty_output' else 1, self.query_id))
            db.execute("UPDATE geo_operations SET status='failed',result=? WHERE token=?", (encoded(dict(kind=kind, scope=scope, code=code, pending_items_retired=pending)), self.token))
        return True
