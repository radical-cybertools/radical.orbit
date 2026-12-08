"""Pool persistence: the per-pool SQLite store as the dispatcher uses it.

- restart recovery: pilots and live tasks are restored, finished ones stay
  on disk;
- the one-time import of a legacy ``state.json``;
- the in-memory cap on finished tasks (``task_history``) and the status
  of an evicted task, read back from the database;
- the write cost of one mutation is flat in the pool's history.
"""

import time
from pathlib import Path

import pytest
from fastapi import FastAPI
from starlette.testclient import TestClient

from radical.orbit.plugin_task_dispatcher import PluginTaskDispatcher
from radical.orbit.task_dispatcher_config import (
    PoolConfig, PilotSize, PoolConfigError, parse_pools,
)
from radical.orbit.task_dispatcher_state import (
    PilotRecord, TaskRecord, PoolStore, records_to, write_json_atomic,
    read_json,
    PILOT_ACTIVE, TASK_QUEUED, TASK_RUNNING, TASK_DONE,
)


_SID = 'sessA'


def _cfg(task_history=1000):
    return PoolConfig(
        name            = 'cpu',
        endpoint_name   = 'endpoint0',
        queue           = 'batch',
        account         = 'proj',
        pilot_sizes     = {'s': PilotSize(nodes=1, cpus_per_node=4,
                                          rhapsody_backend='concurrent')},
        default_size    = 's',
        strategy_config = {'min_dwell_sec': 0.0},
        task_history    = task_history,
    )


def _pool_dict(**overrides):
    d = {'name': 'cpu', 'endpoint_name': 'endpoint0', 'queue': 'batch',
         'account': 'proj', 'default_size': 's',
         'pilot_sizes': {'s': {'nodes': 1, 'cpus_per_node': 4,
                               'rhapsody_backend': 'concurrent'}},
         'strategy_config': {'min_dwell_sec': 0.0}}
    d.update(overrides)
    return d


def _make_plugin(tmp_path: Path) -> PluginTaskDispatcher:
    app = FastAPI()
    app.state.endpoint_name = 'endpoint0'
    app.state.broker_url    = 'https://localhost:9999'
    app.state.broker_caller = None
    app.state.broker_tap    = None
    return PluginTaskDispatcher(app, state_root=tmp_path / 'state',
                                scratch_root=tmp_path / 'scratch')


def _pilot(pid='p.1', in_flight=1):
    return PilotRecord(pid=pid, pool='cpu', owning_sid=_SID, size_key='s',
                       rhapsody_backend='concurrent', state=PILOT_ACTIVE,
                       psij_job_id='j.1', child_endpoint_name='cpu_' + pid,
                       submitted_at=100.0, active_at=110.0, capacity=4,
                       in_flight=in_flight, started_tasks=1, nodes=1,
                       cpus_per_node=4)


def _task(tid, state, **kw):
    return TaskRecord(task_id=tid, pool='cpu', owning_sid=_SID, cmd=['true'],
                      cwd='/tmp', state=state, **kw)


def _seed(plugin):
    """One pool with an ACTIVE pilot, a RUNNING, a QUEUED and a DONE task."""
    ps = plugin._materialise_pool(_SID, _cfg())
    ps.pilots['p.1'] = _pilot()
    ps.tasks['t.run']  = _task('t.run', TASK_RUNNING, pilot_id='p.1',
                               rhapsody_uid='t.run')
    ps.tasks['t.q']    = _task('t.q', TASK_QUEUED)
    ps.tasks['t.done'] = _task('t.done', TASK_DONE, exit_code=0,
                               finished_at=200.0)
    ps.persist()
    ps.close()
    return ps


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------

class TestPersistConfig:

    def test_defaults(self):
        cfg = parse_pools({'pools': [_pool_dict()]})['cpu']
        assert cfg.task_history == 1000

    @pytest.mark.parametrize('bad', [-1, 1.5, 'x', True])
    def test_invalid_task_history(self, bad):
        with pytest.raises(PoolConfigError, match="'task_history'"):
            parse_pools({'pools': [_pool_dict(task_history=bad)]})


# ---------------------------------------------------------------------------
# Restart recovery
# ---------------------------------------------------------------------------

class TestRestartRecovery:

    def test_full_restores_pilots_and_live_tasks(self, tmp_path):
        _seed(_make_plugin(tmp_path))

        plugin = _make_plugin(tmp_path)
        ps = plugin._pool_states[_SID]['cpu']
        assert set(ps.pilots) == {'p.1'}
        assert ps.pilots['p.1'].in_flight == 1
        assert set(ps.tasks) == {'t.run', 't.q'}       # finished: on disk
        assert ps.tasks['t.run'].pilot_id == 'p.1'
        assert plugin._uid_to_task['t.run'] == (_SID, 'cpu', 't.run')
        assert ps.get_task('t.done').state == TASK_DONE

    def test_persist_writes_only_changes(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        ps = plugin._materialise_pool(_SID, _cfg())
        assert ps.persist() == 0                       # config already written
        ps.tasks['t.1'] = _task('t.1', TASK_QUEUED)
        ps.pilots['p.1'] = _pilot()
        assert ps.persist() == 2
        assert ps.persist() == 0
        ps.tasks['t.1'].state = TASK_RUNNING
        assert ps.persist() == 1
        ps.pilots['p.1'].in_flight = 2
        assert ps.persist() == 1
        ps.config.max_pilots = 7
        assert ps.persist() == 1


# ---------------------------------------------------------------------------
# Migration from state.json
# ---------------------------------------------------------------------------

class TestMigration:

    def test_legacy_state_json_imported_once(self, tmp_path):
        cfg = _cfg().to_dict()
        cfg.pop('task_history')            # an old file has no such key
        state_dir = tmp_path / 'state' / _SID / 'cpu__endpoint0'
        legacy = {
            'owning_sid': _SID, 'config': cfg,
            'pilots': records_to({'p.1': _pilot()}),
            'tasks' : records_to({
                't.run' : _task('t.run', TASK_RUNNING, pilot_id='p.1',
                                rhapsody_uid='t.run'),
                't.done': _task('t.done', TASK_DONE, finished_at=1.0)}),
        }
        write_json_atomic(state_dir / 'state.json', legacy)

        plugin = _make_plugin(tmp_path)
        ps = plugin._pool_states[_SID]['cpu']
        assert set(ps.pilots) == {'p.1'}
        assert set(ps.tasks)  == {'t.run'}
        assert ps.get_task('t.done').state == TASK_DONE
        assert (state_dir / 'state.db').is_file()
        assert not (state_dir / 'state.json').exists()
        assert read_json(state_dir / 'state.json.migrated') == legacy
        ps.close()

        plugin2 = _make_plugin(tmp_path)
        assert set(plugin2._pool_states[_SID]['cpu'].tasks) == {'t.run'}

    def test_an_import_that_never_committed_is_redone(self, tmp_path):
        """A database without a config row (the import was killed before
        its commit) does not hide the legacy file."""
        state_dir = tmp_path / 'state' / _SID / 'cpu__endpoint0'
        write_json_atomic(state_dir / 'state.json', {
            'owning_sid': _SID, 'config': _cfg().to_dict(),
            'pilots': records_to({'p.1': _pilot()}), 'tasks': {}})
        empty = PoolStore(state_dir)
        empty._db()                        # schema only, no rows
        empty.close()
        assert PoolStore.read_header(state_dir)['owning_sid'] == _SID

        plugin = _make_plugin(tmp_path)
        assert set(plugin._pool_states[_SID]['cpu'].pilots) == {'p.1'}
        assert not (state_dir / 'state.json').exists()

    def test_a_commit_cut_short_does_not_hide_the_pool(self, tmp_path):
        """A process killed mid-commit leaves a hot journal; the replay
        probe rolls it back and still reads the committed header."""
        import subprocess
        import sys
        state_dir = tmp_path / 'pool'
        store = PoolStore(state_dir)
        store.write(meta={'owning_sid': _SID, 'config': {'name': 'cpu'}})
        store.close()
        # spill a large uncommitted transaction into the db file, then die
        code = (
            "import os, sqlite3, sys\n"
            "c = sqlite3.connect(sys.argv[1], isolation_level=None)\n"
            "c.execute('PRAGMA journal_mode=DELETE')\n"
            "c.execute('PRAGMA cache_size=1')\n"
            "c.execute('BEGIN IMMEDIATE')\n"
            "for i in range(2000):\n"
            "    c.execute('INSERT OR REPLACE INTO meta VALUES (?, ?)',\n"
            "              ('k%d' % i, 'x' * 1000))\n"
            "os._exit(0)\n")
        subprocess.run([sys.executable, '-I', '-c', code,
                        str(state_dir / 'state.db')], check=True)
        assert (state_dir / 'state.db-journal').is_file()
        header = PoolStore.read_header(state_dir)
        assert header is not None and header['config'] == {'name': 'cpu'}

    def test_a_damaged_database_is_set_aside(self, tmp_path):
        """The pool must stay declarable: the bad file is moved aside and
        the store starts empty."""
        state_dir = tmp_path / 'pool'
        state_dir.mkdir()
        (state_dir / 'state.db').write_bytes(b'not a database' * 100)
        store = PoolStore(state_dir)
        payload = store.load()
        assert payload['config'] is None and payload['pilots'] == {}
        aside = [p.name for p in state_dir.iterdir()
                 if p.name.startswith('state.db.corrupt-')]
        assert len(aside) == 1
        store.write(meta={'config': {'name': 'cpu'}})
        assert PoolStore(state_dir).load()['config'] == {'name': 'cpu'}

    def test_a_damaged_database_beside_a_legacy_file_imports_it(
            self, tmp_path):
        state_dir = tmp_path / 'pool'
        state_dir.mkdir()
        write_json_atomic(state_dir / 'state.json', {
            'owning_sid': _SID, 'config': {'name': 'cpu'},
            'pilots': records_to({'p.1': _pilot()}), 'tasks': {}})
        (state_dir / 'state.db').write_bytes(b'not a database' * 100)
        payload = PoolStore(state_dir).load()
        assert payload['config'] == {'name': 'cpu'}
        assert set(payload['pilots']) == {'p.1'}

    def test_a_failed_persist_is_retried(self, tmp_path):
        """A store error does not raise into the caller; the pool is
        persisted again on its own timer, and other pools' notification
        flushes keep their window meanwhile."""
        import asyncio
        from unittest.mock import patch
        import radical.orbit.plugin_task_dispatcher as mod
        plugin = _make_plugin(tmp_path)
        ps = plugin._materialise_pool(_SID, _cfg())
        calls, real = [], ps.store.write

        def flaky(*a, **kw):
            calls.append(1)
            if len(calls) == 1:
                raise OSError('disk I/O error')
            return real(*a, **kw)

        async def drive():
            with patch.object(ps.store, 'write', side_effect=flaky), \
                    patch.object(mod, '_PERSIST_RETRY_SEC', 0.05):
                ps.tasks['t.1'] = _task('t.1', TASK_QUEUED)
                assert ps.persist() == 0              # failed, no raise
                assert ps.tasks['t.1']._dirty
                assert not plugin._rh_flush_scheduled
                await asyncio.sleep(0.2)
        asyncio.run(drive())
        assert len(calls) == 2
        assert not ps.tasks['t.1']._dirty
        assert ps.store.load_task('t.1') is not None

    def test_a_submit_is_not_acked_when_its_persist_fails(self, tmp_path):
        """The ack promises the task is on disk: a store error is a 503
        and the submit is taken back (it will not run); a resubmit tries
        again."""
        from unittest.mock import patch
        plugin = _make_plugin(tmp_path)
        client = TestClient(plugin._app)
        sid = client.post(f'{plugin.namespace}/register_session', json={
            'pools': [_pool_dict()]}).json()['sid']
        ps = plugin._pool_states[sid]['cpu']
        body = {'pool': 'cpu', 'task_id': 't.1', 'cmd': ['true'],
                'cwd': '/tmp/t.1'}
        with patch.object(ps.store, 'write',
                          side_effect=OSError('disk full')):
            r = client.post(f'{plugin.namespace}/submit/{sid}', json=body)
        assert r.status_code == 503
        assert 't.1' not in ps.tasks
        r = client.post(f'{plugin.namespace}/submit/{sid}', json=body)
        assert r.status_code == 200, r.text
        assert ps.store.load_task('t.1').state == TASK_QUEUED

    def test_a_store_read_error_on_submit_is_a_503(self, tmp_path):
        """A miss could re-run a finished task that left memory."""
        import sqlite3
        from unittest.mock import patch
        plugin = _make_plugin(tmp_path)
        client = TestClient(plugin._app)
        sid = client.post(f'{plugin.namespace}/register_session', json={
            'pools': [_pool_dict(task_history=0)]}).json()['sid']
        ps = plugin._pool_states[sid]['cpu']
        ps.tasks['t.old'] = _task('t.old', TASK_DONE, finished_at=1.0)
        ps.persist()
        assert 't.old' not in ps.tasks
        body = {'pool': 'cpu', 'task_id': 't.old', 'cmd': ['true'],
                'cwd': '/tmp/t.old'}
        with patch.object(ps.store, 'load_task',
                          side_effect=sqlite3.OperationalError('locked')):
            r = client.post(f'{plugin.namespace}/submit/{sid}', json=body)
            assert r.status_code == 503
            r = client.get(f'{plugin.namespace}/task/{sid}/t.old')
            assert r.status_code == 503
        assert 't.old' not in ps.tasks

    def test_a_stale_legacy_file_beside_an_import_is_set_aside(
            self, tmp_path):
        """The import committed, its rename was cut short."""
        state_dir = tmp_path / 'pool'
        store = PoolStore(state_dir)
        store.write(meta={'config': {'name': 'db'}})
        store.close()
        write_json_atomic(state_dir / 'state.json',
                          {'config': {'name': 'json'}})
        assert PoolStore(state_dir).load()['config'] == {'name': 'db'}
        assert not (state_dir / 'state.json').exists()
        assert (state_dir / 'state.json.migrated').exists()

    def test_a_locked_database_is_not_set_aside(self, tmp_path):
        """'database is locked' is not damage: the error propagates and
        the file stays."""
        import sqlite3
        state_dir = tmp_path / 'pool'
        store = PoolStore(state_dir)
        store.write(meta={'config': {'name': 'cpu'}})
        store.close()
        holder = sqlite3.connect(str(state_dir / 'state.db'),
                                 isolation_level=None)
        holder.execute('BEGIN EXCLUSIVE')
        try:
            other = PoolStore(state_dir)
            with pytest.raises(sqlite3.OperationalError):
                other.load()
        finally:
            holder.execute('ROLLBACK')
            holder.close()
        assert not any(p.name.startswith('state.db.corrupt-')
                       for p in state_dir.iterdir())
        assert PoolStore(state_dir).load()['config'] == {'name': 'cpu'}

    def test_an_empty_database_beside_a_legacy_file_is_probed_legacy(
            self, tmp_path):
        state_dir = tmp_path / 'pool'
        state_dir.mkdir()
        write_json_atomic(state_dir / 'state.json', {
            'owning_sid': _SID, 'config': {'name': 'cpu'}})
        (state_dir / 'state.db').write_bytes(b'')       # no schema yet
        assert PoolStore.read_header(state_dir)['config'] == {'name': 'cpu'}

    def test_a_row_that_does_not_decode_is_damage(self, tmp_path):
        import sqlite3
        state_dir = tmp_path / 'pool'
        store = PoolStore(state_dir)
        store.write(meta={'config': {'name': 'cpu'}})
        store.close()
        conn = sqlite3.connect(str(state_dir / 'state.db'))
        conn.execute("UPDATE meta SET value = '{broken' WHERE key = 'config'")
        conn.commit()
        conn.close()
        assert PoolStore(state_dir).load()['config'] is None
        assert any(p.name.startswith('state.db.corrupt-')
                   for p in state_dir.iterdir())

    def test_a_loaded_store_holds_no_connection(self, tmp_path):
        """Replayed (possibly dormant) pools hold no descriptor."""
        store = PoolStore(tmp_path / 'pool')
        store.write(meta={'config': {'name': 'cpu'}})
        store.close()
        store = PoolStore(tmp_path / 'pool')
        store.load()
        assert store._conn is None
        store.write(tasks=[_task('t.1', TASK_QUEUED)])   # reopens
        assert store._conn is not None

    def test_a_store_error_drops_the_connection(self, tmp_path):
        store = PoolStore(tmp_path / 'pool')
        store.write(meta={'config': {'name': 'cpu'}})
        with pytest.raises(Exception):
            with store._using() as db:
                db.execute('SELECT * FROM no_such_table')
        assert store._conn is None
        assert store.count('tasks') == 0                 # opens anew

    def test_a_late_write_after_close_keeps_no_connection(self, tmp_path):
        store = PoolStore(tmp_path / 'pool')
        store.write(tasks=[_task('t.1', TASK_QUEUED)])
        store.close()
        store.write(tasks=[_task('t.2', TASK_QUEUED)])   # a late flush
        assert store._conn is None
        assert store.count('tasks') == 2
        assert store._conn is None

    def test_a_batch_lookup_reads_memory_then_the_store(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        ps = plugin._materialise_pool(_SID, _cfg(task_history=0))
        ps.tasks['t.old'] = _task('t.old', TASK_DONE, finished_at=1.0)
        ps.persist()
        ps.tasks['t.live'] = _task('t.live', TASK_QUEUED)
        found = ps.get_tasks(['t.old', 't.live', 't.new'])
        assert set(found) == {'t.old', 't.live'}
        assert found['t.live'] is ps.tasks['t.live']

    def test_a_pool_dir_with_uri_characters_is_read(self, tmp_path):
        state_dir = tmp_path / 'gpu#1?x%41__ep'
        store = PoolStore(state_dir)
        store.write(meta={'owning_sid': _SID, 'config': {'name': 'gpu#1'}})
        store.close()
        assert PoolStore.read_header(state_dir)['config'] == {'name': 'gpu#1'}


# ---------------------------------------------------------------------------
# Finished tasks out of memory
# ---------------------------------------------------------------------------

def _finish(ps, n, start=0):
    for i in range(start, start + n):
        ps.tasks[f't.{i}'] = _task(f't.{i}', TASK_DONE, exit_code=0,
                                   finished_at=1000.0 + i)


class TestTaskHistoryCap:

    def test_cap_keeps_newest_finished(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        ps = plugin._materialise_pool(_SID, _cfg(task_history=20))
        ps.tasks['t.live'] = _task('t.live', TASK_QUEUED)
        _finish(ps, 22)                     # within the 10% slack: kept
        ps.persist()
        assert len(ps.tasks) == 23
        _finish(ps, 30, start=22)
        ps.persist()
        finished = sorted(t.task_id for t in ps.tasks.values()
                          if t.is_terminal())
        assert finished == sorted(f't.{i}' for i in range(32, 52))
        assert 't.live' in ps.tasks          # live tasks are never dropped
        assert ps.store.count('tasks') == 53
        assert ps.get_task('t.0').state == TASK_DONE

    def test_status_of_evicted_task(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        client = TestClient(plugin._app)
        r = client.post(f'{plugin.namespace}/register_session',
                        json={'pools': [_pool_dict(task_history=0)]})
        sid = r.json()['sid']
        ns  = plugin.namespace
        r = client.post(f'{ns}/submit/{sid}', json={
            'pool': 'cpu', 'task_id': 't.old', 'cmd': ['true'],
            'cwd': str(tmp_path)})
        assert r.status_code == 200, r.text

        ps  = plugin._pool_states[sid]['cpu']
        rec = ps.tasks['t.old']
        rec.state, rec.exit_code, rec.finished_at = TASK_DONE, 0, time.time()
        ps.persist()
        assert 't.old' not in ps.tasks

        r = client.get(f'{ns}/task/{sid}/t.old')
        assert r.status_code == 200
        assert r.json()['state'] == TASK_DONE
        assert r.json()['exit_code'] == 0

        # a resubmit of the DONE task is still the cached answer
        r = client.post(f'{ns}/submit/{sid}', json={
            'pool': 'cpu', 'task_id': 't.old', 'cmd': ['true'],
            'cwd': str(tmp_path)})
        assert r.json()['state'] == TASK_DONE
        assert 't.old' not in ps.tasks
        r = client.post(f'{ns}/submit_rh/{sid}', json={
            'tasks': [{'uid': 't.old', 'pool': 'cpu'}]})
        assert r.json() == [{'uid': 't.old', 'state': TASK_DONE}]

        # cancelling a finished task answers its record
        r = client.post(f'{ns}/cancel/{sid}/t.old')
        assert r.json()['state'] == TASK_DONE


class TestEvictedTasksStillCount:
    """Paths that look a task up after it may have left memory."""

    def _pool(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        ps = plugin._materialise_pool(_SID, _cfg(task_history=0))
        return plugin, ps

    def test_a_percent_id_out_of_memory_is_found_raw(self, tmp_path):
        plugin, ps = self._pool(tmp_path)
        ps.tasks['a%2Fb'] = _task('a%2Fb', TASK_DONE, finished_at=1.0)
        ps.persist()
        assert 'a%2Fb' not in ps.tasks
        assert plugin._task_id_param(_SID, 'a%2Fb') == 'a%2Fb'

    def test_an_adopted_release_cancels_an_evicted_failed_task(
            self, tmp_path):
        """A task a ``cancel_tasks`` removal failed, already out of
        memory, still has its rhapsody copy stopped on the endpoint."""
        import asyncio
        from unittest.mock import AsyncMock, patch
        plugin, ps = self._pool(tmp_path)
        pilot = _pilot()
        pilot.adopted = True
        ps.pilots['p.1'] = pilot
        task = _task('t.1', TASK_RUNNING, pilot_id='p.1',
                     rhapsody_uid='t.1.1')
        ps.tasks['t.1'] = task
        plugin._uid_to_task['t.1.1'] = (_SID, 'cpu', 't.1')
        plugin._mark_task_failed(ps, task, 'member removed')
        ps.persist()
        assert 't.1' not in ps.tasks
        with patch.object(plugin, '_cancel_rhapsody_tasks',
                          new=AsyncMock()) as cancel:
            asyncio.run(plugin._do_pilot_cancel(ps, pilot))
        assert cancel.await_args.args[1] == ['t.1.1']


# ---------------------------------------------------------------------------
# Write cost is flat in history
# ---------------------------------------------------------------------------

class TestWriteCostFlat:

    def _one_mutation(self, ps):
        rec = ps.tasks['t.live']
        rec.state = TASK_RUNNING if rec.state == TASK_QUEUED else TASK_QUEUED
        return ps.persist()

    def _pool_with_history(self, tmp_path, n):
        plugin = _make_plugin(tmp_path / str(n))
        ps = plugin._materialise_pool(_SID, _cfg())
        ps.tasks['t.live'] = _task('t.live', TASK_QUEUED)
        # history: finished tasks with a realistic opaque payload
        for i in range(n):
            ps.tasks[f't.{i}'] = _task(
                f't.{i}', TASK_DONE, exit_code=0, finished_at=float(i),
                task_dict={'uid': f't.{i}', 'function': 'x' * 512})
        ps.persist()
        return ps

    def test_rows_per_mutation_do_not_grow(self, tmp_path):
        small = self._pool_with_history(tmp_path, 100)
        large = self._pool_with_history(tmp_path, 5000)
        assert large.store.count('tasks') == 5001
        # the cap keeps memory bounded, whatever the history
        assert len(large.tasks) <= large.config.task_history + 101

        # one row either way: the write is flat in the history (a timing
        # bound would only measure the runner's fsync latency)
        rows_s = {self._one_mutation(small) for _ in range(15)}
        rows_l = {self._one_mutation(large) for _ in range(15)}
        assert rows_s == rows_l == {1}
