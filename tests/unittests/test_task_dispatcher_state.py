"""Unit tests for task_dispatcher_state.

Covers: record dataclasses, atomic JSON I/O helpers (``write_json_atomic`` /
``read_json``), record (de)serialisation (``record_from_dict`` /
``records_from`` / ``records_to``), and the per-pool durable store
(``PoolStore``): one SQLite database per pool, row-level upserts, recovery
of pilots and live tasks only, and the one-time import of a legacy
``state.json``.
"""

from dataclasses import asdict
from pathlib import Path

import pytest

from radical.orbit.task_dispatcher_state import (
    PilotRecord, TaskRecord, PoolStore,
    read_json, write_json_atomic, pilot_row,
    PERSIST_FULL, PERSIST_PILOTS, PERSIST_NONE,
    record_from_dict, records_from, records_to,
    PILOT_PENDING, PILOT_STARTING, PILOT_ACTIVE, PILOT_DONE, PILOT_FAILED,
    PILOT_TERMINAL_STATES, PILOT_LIVE_STATES,
    TASK_QUEUED, TASK_RUNNING, TASK_DONE, TASK_FAILED, TASK_CANCELED,
    TASK_TERMINAL_STATES,
)


# ---------------------------------------------------------------------------
# Record helpers / properties
# ---------------------------------------------------------------------------

class TestPilotRecord:

    def test_lag_none_before_active(self):
        p = PilotRecord(pid='p.a', pool='x', size_key='s',
                        rhapsody_backend='concurrent',
                        submitted_at=100.0)
        assert p.lag() is None

    def test_lag_computed_after_active(self):
        p = PilotRecord(pid='p.a', pool='x', size_key='s',
                        rhapsody_backend='concurrent',
                        submitted_at=100.0, active_at=150.0)
        assert p.lag() == 50.0

    def test_is_terminal(self):
        assert PilotRecord(pid='p', pool='x', size_key='s',
                           rhapsody_backend='c',
                           state=PILOT_DONE).is_terminal()
        assert PilotRecord(pid='p', pool='x', size_key='s',
                           rhapsody_backend='c',
                           state=PILOT_FAILED).is_terminal()
        assert not PilotRecord(pid='p', pool='x', size_key='s',
                               rhapsody_backend='c',
                               state=PILOT_ACTIVE).is_terminal()

    def test_free_capacity_only_when_active(self):
        p = PilotRecord(pid='p', pool='x', size_key='s',
                        rhapsody_backend='c', state=PILOT_ACTIVE,
                        capacity=8, in_flight=3)
        assert p.free_capacity() == 5

        p.state = PILOT_PENDING
        assert p.free_capacity() == 0

        p.state = PILOT_ACTIVE
        p.accepting_new_tasks = False
        assert p.free_capacity() == 0

    def test_free_capacity_never_negative(self):
        p = PilotRecord(pid='p', pool='x', size_key='s',
                        rhapsody_backend='c', state=PILOT_ACTIVE,
                        capacity=4, in_flight=10)
        assert p.free_capacity() == 0


class TestTaskRecord:

    def test_is_terminal(self):
        assert TaskRecord(task_id='t', pool='x', cmd=['a'], cwd='/',
                          state=TASK_DONE).is_terminal()
        assert TaskRecord(task_id='t', pool='x', cmd=['a'], cwd='/',
                          state=TASK_FAILED).is_terminal()
        assert TaskRecord(task_id='t', pool='x', cmd=['a'], cwd='/',
                          state=TASK_CANCELED).is_terminal()
        assert not TaskRecord(task_id='t', pool='x', cmd=['a'], cwd='/',
                              state=TASK_RUNNING).is_terminal()

    def test_state_vocabulary_fully_covered(self):
        assert PILOT_TERMINAL_STATES <= {PILOT_DONE, PILOT_FAILED}
        assert PILOT_LIVE_STATES == {PILOT_PENDING, PILOT_STARTING,
                                     PILOT_ACTIVE}
        assert TASK_TERMINAL_STATES == {TASK_DONE, TASK_FAILED,
                                        TASK_CANCELED}


# ---------------------------------------------------------------------------
# Atomic JSON I/O
# ---------------------------------------------------------------------------

class TestAtomicJsonIO:

    def test_write_then_read_round_trip(self, tmp_path: Path):
        path = tmp_path / 'x.json'
        write_json_atomic(path, {'a': 1, 'b': [1, 2, 3]})
        assert read_json(path) == {'a': 1, 'b': [1, 2, 3]}

    def test_read_missing_file_returns_default(self, tmp_path: Path):
        assert read_json(tmp_path / 'nope.json') is None
        assert read_json(tmp_path / 'nope.json', default={}) == {}

    def test_read_malformed_json_returns_default(self, tmp_path: Path):
        path = tmp_path / 'bad.json'
        path.write_text('{not valid json')
        assert read_json(path, default={}) == {}

    def test_write_creates_parent_dirs(self, tmp_path: Path):
        nested = tmp_path / 'a' / 'b' / 'c' / 'x.json'
        write_json_atomic(nested, {'ok': True})
        assert nested.is_file()
        assert read_json(nested) == {'ok': True}

    def test_write_leaves_no_tempfile_behind(self, tmp_path: Path):
        path = tmp_path / 'x.json'
        write_json_atomic(path, {'a': 1})
        leftovers = [p for p in tmp_path.iterdir() if p != path]
        assert leftovers == []

    def test_overwrite_replaces_content(self, tmp_path: Path):
        path = tmp_path / 'x.json'
        write_json_atomic(path, {'a': 1})
        write_json_atomic(path, {'a': 2})
        assert read_json(path) == {'a': 2}


# ---------------------------------------------------------------------------
# Record (de)serialisation
# ---------------------------------------------------------------------------

class TestRecordSerialisation:

    def test_record_from_dict_round_trip(self):
        p = record_from_dict(PilotRecord, {
            'pid': 'p.1', 'pool': 'cpu', 'size_key': 's',
            'rhapsody_backend': 'concurrent', 'state': PILOT_ACTIVE,
        })
        assert isinstance(p, PilotRecord)
        assert p.pid == 'p.1' and p.state == PILOT_ACTIVE

    def test_record_from_dict_drops_unknown_fields(self):
        """Future schema extensions survive loading of an older state.json."""
        p = record_from_dict(PilotRecord, {
            'pid': 'p.x', 'pool': 'cpu', 'size_key': 's',
            'rhapsody_backend': 'concurrent', 'submitted_at': 1.0,
            'future_field': 'whatever',
        })
        assert p.pool == 'cpu'
        assert not hasattr(p, 'future_field')

    def test_old_task_record_without_requirements_loads_as_empty(self):
        """A pre-plan-120 state.json has no 'requirements' key at all."""
        t = record_from_dict(TaskRecord, {
            'task_id': 't.1', 'pool': 'cpu', 'cmd': ['/bin/echo'],
            'cwd': '/tmp', 'priority': 3, 'state': TASK_RUNNING,
        })
        assert t.requirements == {}
        assert t.priority == 3

    def test_task_record_requirements_round_trip(self):
        req = {'cores': 4, 'gpus': 2, 'mem_gb': 1.5, 'ranks': 2,
               'mpi': True, 'software': ['gromacs'],
               'labels': {'zone': 'a', 'tier': 2}}
        tasks = {'t.1': TaskRecord(task_id='t.1', pool='cpu',
                                   cmd=['/bin/echo'], cwd='/tmp',
                                   requirements=req)}
        plain = records_to(tasks)
        assert plain['t.1']['requirements'] == req

        restored = records_from(plain, TaskRecord)
        assert restored['t.1'].requirements == req
        # software/labels survive verbatim -- plan 121 consumes them
        assert restored['t.1'].requirements['software'] == ['gromacs']
        assert restored['t.1'].requirements['labels'] == {'zone': 'a',
                                                          'tier': 2}

    def test_task_records_do_not_share_the_default_requirements_dict(self):
        a = TaskRecord(task_id='t.1', pool='p', cmd=[], cwd='')
        b = TaskRecord(task_id='t.2', pool='p', cmd=[], cwd='')
        a.requirements['cores'] = 4
        assert b.requirements == {}

    def test_records_from_empty_or_none(self):
        assert records_from(None, PilotRecord) == {}
        assert records_from({}, PilotRecord) == {}

    def test_finished_at_survives_a_round_trip(self):
        """A terminal pilot keeps its end timestamp across a restart.

        Node-hour accounting reads ``active_at``/``finished_at`` off the
        persisted pilots, so a lost ``finished_at`` would silently keep
        charging a dead pilot against its budget.
        """
        pilots = {'p.1': PilotRecord(
            pid='p.1', pool='cpu', size_key='s',
            rhapsody_backend='concurrent', state=PILOT_DONE,
            submitted_at=10.0, active_at=20.0, finished_at=80.0)}
        restored = records_from(records_to(pilots), PilotRecord)
        assert restored['p.1'].finished_at == 80.0

    def test_finished_at_defaults_to_none_on_older_state(self):
        """A state.json written before the field loads with finished_at=None."""
        p = record_from_dict(PilotRecord, {
            'pid': 'p.old', 'pool': 'cpu', 'size_key': 's',
            'rhapsody_backend': 'concurrent', 'state': PILOT_ACTIVE,
            'active_at': 5.0,
        })
        assert p.finished_at is None

    def test_records_to_and_from_round_trip(self):
        pilots = {
            'p.1': PilotRecord(pid='p.1', pool='cpu', size_key='s',
                              rhapsody_backend='concurrent',
                              state=PILOT_ACTIVE, capacity=8),
            'p.2': PilotRecord(pid='p.2', pool='cpu', size_key='s',
                              rhapsody_backend='concurrent'),
        }
        plain = records_to(pilots)
        assert set(plain.keys()) == {'p.1', 'p.2'}
        assert plain['p.1']['state'] == PILOT_ACTIVE

        restored = records_from(plain, PilotRecord)
        assert restored['p.1'].capacity == 8
        assert restored['p.2'].state == PILOT_PENDING


# ---------------------------------------------------------------------------
# PoolStore — one SQLite database per pool
# ---------------------------------------------------------------------------

def _pilot(pid='p.1', **kw):
    return PilotRecord(pid=pid, pool='cpu', size_key='s',
                       rhapsody_backend='concurrent', **kw)


def _task(tid='t.1', **kw):
    kw.setdefault('cmd', ['echo'])
    kw.setdefault('cwd', '/tmp')
    return TaskRecord(task_id=tid, pool='cpu', **kw)


class TestPoolStore:

    def test_load_empty_dir(self, tmp_path: Path):
        store   = PoolStore(tmp_path / 'pool')
        payload = store.load()
        assert payload['config'] is None
        assert payload['pilots'] == {} and payload['tasks'] == {}
        assert store.path == tmp_path / 'pool' / 'state.db'

    def test_rejects_none_mode(self, tmp_path: Path):
        with pytest.raises(ValueError):
            PoolStore(tmp_path, PERSIST_NONE)

    def test_wal_and_full_sync(self, tmp_path: Path):
        store = PoolStore(tmp_path)
        store.write(meta={'config': {}})
        db = store._db()
        assert db.execute('PRAGMA journal_mode').fetchone()[0] == 'wal'
        assert db.execute('PRAGMA synchronous').fetchone()[0] == 2  # FULL

    def test_round_trip_live_tasks_only(self, tmp_path: Path):
        store = PoolStore(tmp_path)
        store.write(meta={'owning_sid': 'sid-1',
                          'config': {'name': 'cpu', 'queue': 'batch'}},
                    pilots=[_pilot(state=PILOT_ACTIVE, capacity=4)],
                    tasks=[_task('t.run', state=TASK_RUNNING),
                           _task('t.q', state=TASK_QUEUED,
                                 task_dict={'uid': 't.q', 'fn': 'abc='}),
                           _task('t.done', state=TASK_DONE, exit_code=0)])

        payload = PoolStore(tmp_path).load()
        assert payload['owning_sid'] == 'sid-1'
        assert payload['config'] == {'name': 'cpu', 'queue': 'batch'}
        assert payload['pilots']['p.1'].capacity == 4
        assert set(payload['tasks']) == {'t.run', 't.q'}   # no finished task
        assert payload['tasks']['t.q'].task_dict == {'uid': 't.q',
                                                     'fn': 'abc='}
        assert payload['tasks']['t.run'].cmd == ['echo']
        assert not payload['tasks']['t.run']._dirty

        done = store.load_task('t.done')
        assert done.state == TASK_DONE and done.exit_code == 0
        assert store.load_task('nope') is None

    def test_upsert_replaces_row(self, tmp_path: Path):
        store = PoolStore(tmp_path)
        t = _task(state=TASK_RUNNING)
        store.write(tasks=[t])
        t.state = TASK_DONE
        store.write(tasks=[t])
        assert store.count('tasks') == 1
        assert store.load_task('t.1').state == TASK_DONE

    def test_write_returns_rows_and_skips_empty(self, tmp_path: Path):
        store = PoolStore(tmp_path)
        assert store.write() == 0
        assert store.write(meta={'a': 1}, pilots=[_pilot()],
                           tasks=[_task(), _task('t.2')]) == 4

    def test_pilots_mode_writes_no_task_rows(self, tmp_path: Path):
        store = PoolStore(tmp_path, PERSIST_PILOTS)
        n = store.write(pilots=[_pilot(in_flight=3, started_tasks=7)],
                        tasks=[_task(state=TASK_RUNNING)])
        assert n == 1
        assert store.count('tasks') == 0
        pilot = store.load()['pilots']['p.1']
        assert pilot.in_flight == 0 and pilot.started_tasks == 1

    def test_pilot_row_ignores_task_counters_in_pilots_mode(self):
        a = _pilot(in_flight=1, started_tasks=1)
        b = _pilot(in_flight=4, started_tasks=9)
        assert pilot_row(a, PERSIST_PILOTS) == pilot_row(b, PERSIST_PILOTS)
        assert pilot_row(a, PERSIST_FULL)   != pilot_row(b, PERSIST_FULL)

    def test_reopens_after_close(self, tmp_path: Path):
        store = PoolStore(tmp_path)
        store.write(tasks=[_task()])
        store.close()
        store.write(tasks=[_task('t.2')])        # a late flush
        assert store.count('tasks') == 2

    def test_failed_transaction_rolls_back(self, tmp_path: Path):
        """One transaction per write: a bad task row takes the pilot row
        of the same write down with it."""
        import sqlite3
        store = PoolStore(tmp_path)
        bad = _task()
        bad.state = None                             # violates NOT NULL
        with pytest.raises(sqlite3.IntegrityError):
            store.write(pilots=[_pilot()], tasks=[bad])
        assert store.count('pilots') == 0
        assert store.write(pilots=[_pilot()]) == 1   # connection still usable

    def test_read_header_db_and_legacy(self, tmp_path: Path):
        assert PoolStore.read_header(tmp_path) is None
        legacy = tmp_path / 'legacy'
        write_json_atomic(legacy / 'state.json',
                          {'owning_sid': 's', 'config': {'name': 'x'}})
        assert PoolStore.read_header(legacy)['config'] == {'name': 'x'}

        store = PoolStore(tmp_path / 'db')
        store.write(meta={'owning_sid': 's', 'config': {'name': 'y'}})
        hdr = PoolStore.read_header(tmp_path / 'db')
        assert hdr == {'owning_sid': 's', 'config': {'name': 'y'}}

    def test_migrates_legacy_state_json_once(self, tmp_path: Path):
        legacy = {
            'owning_sid': 'sid-1',
            'config'    : {'name': 'cpu'},
            'pilots'    : records_to({'p.1': _pilot(state=PILOT_ACTIVE)}),
            'tasks'     : records_to({
                't.run' : _task('t.run',  state=TASK_RUNNING),
                't.done': _task('t.done', state=TASK_DONE)}),
        }
        write_json_atomic(tmp_path / 'state.json', legacy)

        payload = PoolStore(tmp_path).load()
        assert payload['config'] == {'name': 'cpu'}
        assert set(payload['pilots']) == {'p.1'}
        assert set(payload['tasks'])  == {'t.run'}
        assert not (tmp_path / 'state.json').exists()
        kept = tmp_path / 'state.json.migrated'
        assert read_json(kept) == legacy           # kept, not deleted

        # a second load reads the database, never the old file again
        store = PoolStore(tmp_path)
        assert store.load_task('t.done').state == TASK_DONE
        assert store.count('tasks') == 2

    def test_no_migration_when_db_exists(self, tmp_path: Path):
        store = PoolStore(tmp_path)
        store.write(meta={'config': {'name': 'db'}})
        write_json_atomic(tmp_path / 'state.json',
                          {'config': {'name': 'json'}})
        assert PoolStore(tmp_path).load()['config'] == {'name': 'db'}
        assert (tmp_path / 'state.json').exists()

    def test_pilots_mode_migration_skips_tasks(self, tmp_path: Path):
        write_json_atomic(tmp_path / 'state.json', {
            'config': {'name': 'cpu'},
            'pilots': records_to({'p.1': _pilot()}),
            'tasks' : records_to({'t.1': _task(state=TASK_RUNNING)})})
        store = PoolStore(tmp_path, PERSIST_PILOTS)
        payload = store.load()
        assert set(payload['pilots']) == {'p.1'}
        assert payload['tasks'] == {}
        assert store.count('tasks') == 0


class TestTaskDirtyFlag:

    def test_new_record_is_dirty(self):
        assert _task()._dirty

    def test_assignment_marks_dirty(self, tmp_path: Path):
        store = PoolStore(tmp_path)
        store.write(tasks=[_task()])
        t = store.load_task('t.1')
        assert not t._dirty
        t.state = TASK_DONE
        assert t._dirty

    def test_flag_is_not_a_field(self):
        assert '_dirty' not in asdict(_task())
        assert _task() == _task()


# ---------------------------------------------------------------------------
# Capability-class record fields (plan 121 §3.3)
# ---------------------------------------------------------------------------

from dataclasses import asdict                                  # noqa: E402

from radical.orbit.task_dispatcher_state import node_hours      # noqa: E402


class TestPilotRecordMemberFields:

    def test_round_trip(self):
        p = PilotRecord(pid='p.1', pool='fed-gpu', size_key='default',
                        rhapsody_backend='concurrent',
                        member_id='perlmutter',
                        attributes={'site': 'NERSC',
                                    'software': ['lammps']},
                        endpoint_name='ep_pm',
                        nodes=2, cpus_per_node=128, gpus_per_node=4)
        back = record_from_dict(PilotRecord, asdict(p))
        assert back == p

    def test_old_dict_loads_with_defaults(self):
        """A pre-121 record: implicit member, zero size snapshot."""
        old = {'pid': 'p.1', 'pool': 'cpu', 'size_key': 's',
               'rhapsody_backend': 'concurrent', 'state': PILOT_ACTIVE,
               'capacity': 4}
        p = record_from_dict(PilotRecord, old)
        assert p.member_id     == ''
        assert p.attributes    == {}
        assert p.endpoint_name == ''
        assert (p.nodes, p.cpus_per_node, p.gpus_per_node) == (0, 0, 0)
        assert p.finished_at is None


class TestTaskRecordMemberFields:

    def test_round_trip(self):
        t = TaskRecord(task_id='t.1', pool='fed-gpu', cmd=['/bin/echo'],
                       cwd='/scratch/t.1',
                       requirements={'software': ['lammps']},
                       member_id='perlmutter', requeues=2,
                       spooled=['md.json'], cwd_assigned=True)
        assert record_from_dict(TaskRecord, asdict(t)) == t

    def test_old_dict_loads_with_defaults(self):
        t = record_from_dict(TaskRecord, {
            'task_id': 't.1', 'pool': 'cpu', 'cmd': [], 'cwd': '/tmp'})
        assert t.member_id    is None
        assert t.requeues     == 0
        assert t.spooled      == []
        assert t.cwd_assigned is False
        assert t.requirements == {}

    def test_spooled_is_not_inputs(self):
        """``inputs`` keeps its client-declared meaning; ``spooled`` is what
        the dispatcher actually holds."""
        t = TaskRecord(task_id='t.1', pool='p', cmd=[], cwd='/tmp',
                       inputs=['declared.txt'], spooled=['held.txt'])
        assert t.inputs == ['declared.txt']
        assert t.spooled == ['held.txt']


def _recs(hist):
    """Build pilot records from field dicts (``node_hours`` input)."""
    return [PilotRecord(**{'pid': f'p.{i}', 'pool': 'x', 'size_key': 's',
                           'rhapsody_backend': 'b', **d})
            for i, d in enumerate(hist)]


class TestNodeHours:

    def test_empty_history(self):
        assert node_hours([]) == 0.0
        assert node_hours(None) == 0.0

    def test_from_the_snapshot(self):
        hist = [{'nodes': 2, 'active_at': 1000.0, 'finished_at': 4600.0}]
        assert node_hours(_recs(hist)) == 2.0

    def test_queue_time_is_never_charged(self):
        """No ``active_at`` -> the pilot never ran; charge nothing.  Queue
        time is not allocation time."""
        hist = [{'nodes': 1, 'submitted_at': 1000.0, 'finished_at': 2800.0}]
        assert node_hours(_recs(hist)) == 0.0

    def test_charged_from_active_at_not_submitted_at(self):
        hist = [{'nodes': 1, 'submitted_at': 0.0, 'active_at': 1000.0,
                 'finished_at': 2800.0}]
        assert node_hours(_recs(hist)) == 0.5

    def test_live_pilot_charged_up_to_now(self):
        hist = [{'nodes': 1, 'active_at': 1000.0, 'finished_at': None}]
        assert node_hours(_recs(hist), now=8200.0) == 2.0

    def test_unstarted_pilot_is_not_charged(self):
        """A record that never reached ACTIVE must not be charged from the
        epoch to now."""
        assert node_hours(_recs([{'nodes': 4, 'submitted_at': 1000.0,
                                  'active_at': None}]), now=8200.0) == 0.0

    def test_entry_without_snapshot_is_skipped(self):
        hist = [{'size_key': 's', 'active_at': 1000.0,
                 'finished_at': 4600.0}]
        assert node_hours(_recs(hist)) == 0.0

    def test_mixed_node_counts_are_summed_per_snapshot(self):
        """The reason the snapshot exists: a mixed-node-count pool sized
        off one flat menu would give a different -- wrong -- total."""
        hist = [{'nodes': 1, 'size_key': 's', 'active_at': 1000.0,
                 'finished_at': 4600.0},
                {'nodes': 8, 'size_key': 's', 'active_at': 1000.0,
                 'finished_at': 4600.0}]
        assert node_hours(_recs(hist)) == 9.0

    def test_negative_interval_is_clamped(self):
        hist = [{'nodes': 1, 'active_at': 100.0, 'finished_at': 50.0}]
        assert node_hours(_recs(hist)) == 0.0

    def test_zero_node_entry_skipped(self):
        assert node_hours(_recs([{'nodes': 0, 'active_at': 1000.0,
                                  'finished_at': 4600.0}])) == 0.0

    def test_sums_over_several_pilots_and_sizes(self):
        hist  = [{'nodes':  2, 'size_key': 'default', 'active_at': 0.0,
                  'finished_at': 3600.0},                      # 2 nh
                 {'nodes': 10, 'size_key': 'big',     'active_at': 0.0,
                  'finished_at': 1800.0},                      # 5 nh
                 {'nodes':  2, 'size_key': 'default',
                  'active_at': None}]                          # 0
        assert node_hours(_recs(hist), now=1e9) == 7.0
