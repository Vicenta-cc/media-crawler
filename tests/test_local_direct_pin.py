"""An App-authorized investigation can retain its observed exit across short leases."""
import asyncio
import json
import os
import sqlite3
import time
from dataclasses import replace

import pytest

from tests.test_bound_proxy_safety_regressions import managed_session, safety_contract
from tests.test_proxy_exit_observation import FakeContext
from tools import collection_route as contract
from tools import request_authority
from tools.bound_proxy import BoundProxySession
from tools.persistent_request_gate import _try_reserve_scopes


def pinned_route(tmp_path):
    path = tmp_path / 'accounts.sqlite'
    strict, _ = managed_session(tmp_path, mode='legacy_direct', safety_db=path)
    pinned = replace(strict.snapshot, local_direct_pinned=True)
    return replace(pinned, snapshot_digest=contract.snapshot_digest(pinned))


def test_pin_is_digest_bound_and_restricted_to_managed_direct(tmp_path):
    snap = pinned_route(tmp_path)
    raw = json.loads(contract.serialize_route(snap))
    assert contract.validate_route_envelope(raw, account_id=snap.account_id) == snap
    del raw['local_direct_pinned']
    with pytest.raises(contract.CollectionRouteError, match='PROXY_REVISION_MISMATCH'):
        contract.validate_route_envelope(raw, account_id=snap.account_id)
    for change in (
        {'local_direct_pinned': 1}, {'operation_id': ''}, {'route_mode': 'direct_degraded'},
        {'login_bootstrap': True}, {'recovery_claim': 'claim'}, {'safety_db_path': ''},
    ):
        modified = replace(snap, **change)
        with pytest.raises(contract.CollectionRouteError):
            contract.serialize_route(replace(modified, snapshot_digest=contract.snapshot_digest(modified)))


class LeaseAuthority:
    """Stand-in for the App clock/short lease issuer. Any probe RPC fails this test."""
    def __init__(self, snapshot):
        self.snapshot = snapshot
        self.ack = contract.route_ack(snapshot, owner_id=snapshot.owner_id, lease_version=1)
        self.closed = False
        self.heartbeats = 0

    def call(self, operation):
        assert operation == 'initialize'

    async def acall(self, operation):
        if operation == 'check_stop':
            if self.ack['expires_at'] - time.time() < 30:
                self.ack = {**self.ack, 'lease_version': self.ack['lease_version'] + 1,
                            'expires_at': time.time() + 300}
            return {'ack': self.ack}
        if operation == 'browser_validate':
            self.heartbeats += 1
            return None
        if operation == 'authorize_pinned_context':
            return {'trial_enabled': False}
        if operation == 'close_pinned_context':
            self.closed = True
            return None
        pytest.fail(f'unexpected authority operation {operation}')


@pytest.mark.asyncio
async def test_context_renews_without_echo_and_emits_original_provenance(tmp_path, monkeypatch):
    snap = pinned_route(tmp_path)
    clock = [snap.observed_exit_at + 1]
    monkeypatch.setattr(time, 'time', lambda: clock[0])
    authority = LeaseAuthority(snap)
    monkeypatch.setattr(request_authority, 'AuthorityClient', lambda _: authority)
    monkeypatch.setenv('MEDIACRAWLER_DY_BROWSER_ENGINE', 'camoufox')
    read_fd, write_fd = os.pipe()
    try:
        monkeypatch.setenv('MEDIACRAWLER_PROXY_RECEIPT_FD', str(write_fd))
        session = BoundProxySession(snap, echo_url='https://echo.invalid/ip', ack=authority.ack,
                                    http_client_factory=lambda **_: pytest.fail('unexpected HTTP echo'))
        context = FakeContext()
        context._navigation_policy_guard_ready = True
        context._collection_native_echo_guard_url = session.echo_url
        try:
            assert await session.open_context(context) is None
            # Drive idle heartbeats without waiting 23 minutes of wall time.
            def advance_to_heartbeat():
                if authority.heartbeats == 5:
                    return 300
                clock[0] += 275
                return 0
            monkeypatch.setattr(session, '_next_probe_delay', advance_to_heartbeat)
            async def wait_for_heartbeats():
                while authority.heartbeats < 5:
                    await asyncio.sleep(0)
            await asyncio.wait_for(wait_for_heartbeats(), timeout=2)
            assert await session.ensure_business() is not None
            assert session._lease_ack['lease_version'] == 6
            assert session.receipt is None and not context.pages
            provenance = await session.provenance_async(observation_id='o', source_task_id='t', source_batch_id='b')
            assert provenance['observed_exit_at'] == snap.observed_exit_at
            assert provenance['collected_at'] - snap.observed_exit_at > 20 * 60
        finally:
            await session.close()
        assert authority.closed
        with pytest.raises(contract.CollectionRouteError):
            await session.ensure_business()
        events = [json.loads(line) for line in os.read(read_fd, 4096).splitlines()]
        expected = dict(operation_id=snap.operation_id, lease_id=snap.lease_id,
                        context_id=snap.context_id, snapshot_digest=snap.snapshot_digest)
        assert events == [dict(expected, type='pinned_context_ready'), dict(expected, type='pinned_context_closed')]
    finally:
        os.close(write_fd)
        os.close(read_fd)


@pytest.mark.parametrize('conflict', ['pause', 'new_exit', 'generation', 'binding', 'expired_auth', 'admission'])
def test_aged_pin_enforces_real_browser_and_request_fences(tmp_path, conflict):
    snap = pinned_route(tmp_path)
    stale_at = time.time() - 1300
    snap = replace(snap, observed_exit_at=stale_at)
    snap = replace(snap, snapshot_digest=contract.snapshot_digest(snap))
    ack = contract.route_ack(snap, owner_id=snap.owner_id, lease_version=1)
    session = BoundProxySession(snap, echo_url='https://echo.invalid/ip', budget_id='pin',
        ack=ack, authority_owner=True, investigation_collection=True,
        policy=dict(min_interval=0, per_minute=100, max_concurrency=1, media_interval=0, cooldown_seconds=1))
    safety_contract(snap.safety_db_path, session)
    with sqlite3.connect(snap.safety_db_path) as db:
        db.execute('ALTER TABLE crawler_shared_exits ADD COLUMN service_exit INTEGER DEFAULT 1')
        db.execute('UPDATE crawler_shared_exits SET observed_at=?', (stale_at,))
        for column in ('platform TEXT', 'status TEXT', 'route_state TEXT', 'proxy_required INTEGER',
                       'proxy_id TEXT', 'route_mode TEXT', 'binding_revision INTEGER', 'shared_exit_key TEXT',
                       'shared_exit_generation INTEGER', 'auth_state_ciphertext TEXT', 'paused_until REAL'):
            db.execute('ALTER TABLE crawler_accounts ADD COLUMN ' + column)
        db.execute("""UPDATE crawler_accounts SET platform='dy',status='active',route_state='active',
            proxy_required=0,route_mode='proxy_required',binding_revision=?,shared_exit_key=?,
            shared_exit_generation=?,auth_state_ciphertext='test'""",
            (snap.binding_revision, snap.observed_exit_ip, snap.exit_generation))
    session.authorize_pinned_context(snap.context_id)
    session._gate = session._make_gate()
    session._validate_browser_safety()
    fence = session._safety_fence()
    first = _try_reserve_scopes(snap.scheduler_db_path, snap.scope_ids, 'api', 10, time.time(), safety_fence=fence)
    assert first['delay'] == 0
    with sqlite3.connect(snap.safety_db_path) as db:
        if conflict == 'new_exit':
            # A subsequent observation of the original address cannot erase the
            # intervening conflict for the already-authorized investigation.
            db.execute("UPDATE crawler_shared_exits SET observed_at=?", (time.time(),))
            db.execute("INSERT INTO crawler_shared_exits VALUES('203.0.113.99',2,?,NULL,'',1)", (stale_at + 1,))
        else:
            db.execute({
                'pause': "UPDATE crawler_shared_exits SET pause_reason='ACCOUNT_CHALLENGE'",
                'generation': 'UPDATE crawler_shared_exits SET generation=generation+1',
                'binding': 'UPDATE crawler_accounts SET binding_revision=binding_revision+1',
                'expired_auth': "UPDATE crawler_accounts SET status='expired'",
                'admission': "UPDATE crawler_route_admissions SET state='ended'",
            }[conflict])
    with pytest.raises(contract.CollectionRouteError, match='PROXY_UNAVAILABLE'):
        session._validate_browser_safety()
    with pytest.raises(RuntimeError, match='ACCOUNT_CHALLENGE'):
        _try_reserve_scopes(snap.scheduler_db_path, snap.scope_ids, 'api', 10, time.time(), safety_fence=fence)
