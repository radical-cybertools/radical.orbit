"""Pool persistence: the per-pool SQLite store as the dispatcher uses it.

- restart recovery per ``persist`` mode: ``full`` restores pilots and live
  tasks (finished ones stay on disk), ``pilots`` restores pilots only,
  ``none`` forgets the pool;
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
    PilotRecord, TaskRecord, records_to, write_json_atomic, read_json,
    PILOT_ACTIVE, TASK_QUEUED, TASK_RUNNING, TASK_DONE, TASK_FAILED,
)


_SID = 'sessA'


def _cfg(persist='full', task_history=1000):
    return PoolConfig(
        name            = 'cpu',
        endpoint_name   = 'endpoint0',
        queue           = 'batch',
        account         = 'proj',
        pilot_sizes     = {'s': PilotSize(nodes=1, cpus_per_node=4,
                                          rhapsody_backend='concurrent')},
        default_size    = 's',
        strategy_config = {'min_dwell_sec': 0.0},
        persist         = persist,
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


def _seed(plugin, persist):
    """One pool with an ACTIVE pilot, a RUNNING, a QUEUED and a DONE task."""
    ps = plugin._materialise_pool(_SID, _cfg(persist))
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
        assert (cfg.persist, cfg.task_history) == ('full', 1000)

    @pytest.mark.parametrize('mode', ['full', 'pilots', 'none'])
    def test_valid_modes(self, mode):
        cfg = parse_pools({'pools': [_pool_dict(persist=mode)]})['cpu']
        assert cfg.persist == mode
        assert cfg.to_dict()['persist'] == mode

    @pytest.mark.parametrize('bad', ['all', '', None, 1])
    def test_invalid_mode(self, bad):
        with pytest.raises(PoolConfigError, match="'persist'"):
            parse_pools({'pools': [_pool_dict(persist=bad)]})

    @pytest.mark.parametrize('bad', [-1, 1.5, 'x', True])
    def test_invalid_task_history(self, bad):
        with pytest.raises(PoolConfigError, match="'task_history'"):
            parse_pools({'pools': [_pool_dict(task_history=bad)]})

    def test_class_pool_carries_persist(self):
        d = {'name': 'fed', 'persist': 'pilots', 'members': [{
            'member_id': 'm', 'endpoint_name': 'ep', 'queue': 'q',
            'account': 'a', 'default_size': 's',
            'pilot_sizes': {'s': {'nodes': 1, 'cpus_per_node': 4,
                                  'rhapsody_backend': 'concurrent'}}}]}
        assert parse_pools({'pools': [d]})['fed'].persist == 'pilots'

    def test_register_session_rejects_bad_mode(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        client = TestClient(plugin._app)
        r = client.post(f'{plugin.namespace}/register_session',
                        json={'pools': [_pool_dict(persist='bogus')]})
        assert r.status_code == 400


# ---------------------------------------------------------------------------
# Restart recovery per mode
# ---------------------------------------------------------------------------

class TestRestartRecovery:

    def test_full_restores_pilots_and_live_tasks(self, tmp_path):
        _seed(_make_plugin(tmp_path), 'full')

        plugin = _make_plugin(tmp_path)
        ps = plugin._pool_states[_SID]['cpu']
        assert ps.config.persist == 'full'
        assert set(ps.pilots) == {'p.1'}
        assert ps.pilots['p.1'].in_flight == 1
        assert set(ps.tasks) == {'t.run', 't.q'}       # finished: on disk
        assert ps.tasks['t.run'].pilot_id == 'p.1'
        assert plugin._uid_to_task['t.run'] == (_SID, 'cpu', 't.run')
        assert ps.get_task('t.done').state == TASK_DONE

    def test_pilots_restores_pilots_only(self, tmp_path):
        _seed(_make_plugin(tmp_path), 'pilots')

        plugin = _make_plugin(tmp_path)
        ps = plugin._pool_states[_SID]['cpu']
        assert ps.config.persist == 'pilots'
        assert set(ps.pilots) == {'p.1'}
        assert ps.pilots['p.1'].in_flight == 0          # no task holds a slot
        assert ps.pilots['p.1'].started_tasks == 1
        assert ps.tasks == {}
        assert ps.get_task('t.done') is None
        assert ps.store.count('tasks') == 0
        assert plugin._uid_to_task == {}

    def test_none_forgets_the_pool(self, tmp_path):
        ps = _seed(_make_plugin(tmp_path), 'none')
        assert ps.store is None
        assert not (ps.state_dir / 'state.db').exists()

        plugin = _make_plugin(tmp_path)
        assert _SID not in plugin._pool_states

    def test_pilots_mode_migration_drops_tasks(self, tmp_path):
        """A legacy file migrated into a ``pilots`` pool keeps its pilots
        and loses its task map, exactly as a ``pilots`` restart does."""
        cfg = _cfg('pilots').to_dict()
        state_dir = tmp_path / 'state' / _SID / 'cpu__endpoint0'
        write_json_atomic(state_dir / 'state.json', {
            'owning_sid': _SID, 'config': cfg,
            'pilots': records_to({'p.1': _pilot()}),
            'tasks' : records_to({'t.run': _task('t.run', TASK_RUNNING)})})

        plugin = _make_plugin(tmp_path)
        ps = plugin._pool_states[_SID]['cpu']
        assert set(ps.pilots) == {'p.1'}
        # the legacy task map is not imported in pilots mode
        assert ps.tasks == {}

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

    def test_pilots_mode_task_traffic_writes_nothing(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        ps = plugin._materialise_pool(_SID, _cfg('pilots'))
        ps.pilots['p.1'] = _pilot()
        assert ps.persist() == 1
        ps.tasks['t.1'] = _task('t.1', TASK_RUNNING, pilot_id='p.1')
        ps.pilots['p.1'].in_flight     = 2
        ps.pilots['p.1'].started_tasks = 5
        assert ps.persist() == 0
        ps.pilots['p.1'].state = 'DONE'
        assert ps.persist() == 1


# ---------------------------------------------------------------------------
# Migration from state.json
# ---------------------------------------------------------------------------

class TestMigration:

    def test_legacy_state_json_imported_once(self, tmp_path):
        cfg = _cfg().to_dict()
        cfg.pop('persist')                 # an old file has neither key
        cfg.pop('task_history')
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
        assert ps.config.persist == 'full'
        assert set(ps.pilots) == {'p.1'}
        assert set(ps.tasks)  == {'t.run'}
        assert ps.get_task('t.done').state == TASK_DONE
        assert (state_dir / 'state.db').is_file()
        assert not (state_dir / 'state.json').exists()
        assert read_json(state_dir / 'state.json.migrated') == legacy
        ps.close()

        plugin2 = _make_plugin(tmp_path)
        assert set(plugin2._pool_states[_SID]['cpu'].tasks) == {'t.run'}


# ---------------------------------------------------------------------------
# Finished tasks out of memory
# ---------------------------------------------------------------------------

def _finish(ps, n, start=0):
    for i in range(start, start + n):
        ps.tasks[f't.{i}'] = _task(f't.{i}', TASK_DONE, exit_code=0,
                                   finished_at=1000.0 + i)


class TestTaskHistoryCap:

    @pytest.mark.parametrize('mode', ['full', 'pilots', 'none'])
    def test_cap_keeps_newest_finished(self, tmp_path, mode):
        plugin = _make_plugin(tmp_path)
        ps = plugin._materialise_pool(_SID, _cfg(mode, task_history=20))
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
        if mode == 'full':
            assert ps.store.count('tasks') == 53
            assert ps.get_task('t.0').state == TASK_DONE
        else:
            assert ps.get_task('t.0') is None

    def test_status_of_evicted_task_full_mode(self, tmp_path):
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

    def test_status_of_evicted_task_pilots_mode_is_unknown(self, tmp_path):
        plugin = _make_plugin(tmp_path)
        client = TestClient(plugin._app)
        r = client.post(f'{plugin.namespace}/register_session', json={
            'pools': [_pool_dict(task_history=0, persist='pilots')]})
        sid = r.json()['sid']
        ps  = plugin._pool_states[sid]['cpu']
        ps.tasks['t.old'] = _task('t.old', TASK_FAILED, finished_at=1.0)
        ps.persist()
        r = client.get(f'{plugin.namespace}/task/{sid}/t.old')
        assert r.status_code == 404


# ---------------------------------------------------------------------------
# Write cost is flat in history
# ---------------------------------------------------------------------------

class TestWriteCostFlat:

    def _one_mutation(self, ps):
        rec = ps.tasks['t.live']
        rec.state = TASK_RUNNING if rec.state == TASK_QUEUED else TASK_QUEUED
        t0 = time.perf_counter()
        n  = ps.persist()
        return n, time.perf_counter() - t0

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

    def test_rows_and_time_per_mutation_do_not_grow(self, tmp_path):
        small = self._pool_with_history(tmp_path, 100)
        large = self._pool_with_history(tmp_path, 5000)
        assert large.store.count('tasks') == 5001
        # the cap keeps memory bounded, whatever the history
        assert len(large.tasks) <= large.config.task_history + 101

        rows_s, times_s = zip(*(self._one_mutation(small) for _ in range(15)))
        rows_l, times_l = zip(*(self._one_mutation(large) for _ in range(15)))
        assert set(rows_s) == set(rows_l) == {1}
        med_s = sorted(times_s)[7]
        med_l = sorted(times_l)[7]
        # one row either way; generous bound for a noisy filesystem
        assert med_l < 3 * med_s + 0.01, (med_s, med_l)
