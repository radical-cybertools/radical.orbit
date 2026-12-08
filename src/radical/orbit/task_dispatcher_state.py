'''
Task dispatcher — state records and durable per-pool store.

Two record types survive dispatcher restarts:

- :class:`PilotRecord` — the dispatcher's view of one submitted batch
  job (the "pilot") plus its eventual child endpoint.
- :class:`TaskRecord`  — the dispatcher's view of one dispatched task,
  uniquely keyed by ``task_id``.

Persistence is one SQLite database (``state.db``) per pool, holding the
pool config, one row per pilot and one row per task.  Every mutation is a
row-level upsert of the records that changed, in one transaction per
:meth:`PoolStore.write`; the database is never rewritten whole, so the
cost of a write does not grow with the pool's history.  Recovery reads the
config, the pilots and the *live* tasks only; finished tasks stay on disk
and are read back one at a time for a status query.

An older ``state.json`` (the whole-ledger JSON file this store replaces)
is imported once when no database exists, and renamed to
``state.json.migrated``.

State machines
--------------
Pilot:  ``PENDING → STARTING → ACTIVE → (DONE | FAILED)``
        (``ACTIVE`` may be entered from any earlier state on handshake,
        skipping ``STARTING`` if the pilot came up faster than expected.)
        Three timestamps bracket that walk — ``submitted_at``, ``active_at``
        and ``finished_at`` — so a terminal pilot still carries the interval
        it actually held the allocation (see :func:`node_hours`).

Task:   ``QUEUED → RUNNING → (DONE | FAILED | CANCELED)``
'''

from __future__ import annotations

import contextlib
import dataclasses
import json
import logging
import os
import sqlite3
import tempfile
import threading
import time

from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Iterable

log = logging.getLogger('radical.orbit')


# ---------------------------------------------------------------------------
# State vocabularies
# ---------------------------------------------------------------------------

# Pilot state machine
PILOT_PENDING   = 'PENDING'
PILOT_STARTING  = 'STARTING'
PILOT_ACTIVE    = 'ACTIVE'
PILOT_DONE      = 'DONE'
PILOT_FAILED    = 'FAILED'

PILOT_STATES          = {PILOT_PENDING, PILOT_STARTING, PILOT_ACTIVE,
                         PILOT_DONE, PILOT_FAILED}
PILOT_TERMINAL_STATES = {PILOT_DONE, PILOT_FAILED}
PILOT_LIVE_STATES     = PILOT_STATES - PILOT_TERMINAL_STATES

# Task state machine
TASK_QUEUED   = 'QUEUED'
TASK_RUNNING  = 'RUNNING'
TASK_DONE     = 'DONE'
TASK_FAILED   = 'FAILED'
TASK_CANCELED = 'CANCELED'

TASK_STATES          = {TASK_QUEUED, TASK_RUNNING, TASK_DONE,
                        TASK_FAILED, TASK_CANCELED}
TASK_TERMINAL_STATES = {TASK_DONE, TASK_FAILED, TASK_CANCELED}

# How much of a pilot's failure reason is kept on its record.  A psij
# traceback can be kilobytes and the record rides in the ``pilot_history``
# of every verbose summary, so it is truncated to something a table row
# and a tooltip can carry.
PILOT_ERROR_MAX = 300


# ---------------------------------------------------------------------------
# Records
# ---------------------------------------------------------------------------

@dataclass
class PilotRecord:
    '''Dispatcher's view of one pilot (= one SLURM/PBS batch job).'''
    pid                : str           # dispatcher-local id: "p.<uuid8>"
    pool               : str           # pool name
    size_key           : str           # key into pool.pilot_sizes
    rhapsody_backend   : str           # resolved from PilotSize
    owning_sid         : str         = ''      # session that owns this pool
    psij_job_id        : str | None  = None    # set after submit_tunneled
    child_endpoint_name    : str | None  = None    # set at handshake
    state              : str         = PILOT_PENDING
    submitted_at       : float       = 0.0
    active_at          : float | None = None   # PENDING → ACTIVE time
    capacity           : int         = 0       # concurrent tasks (from handshake)
    in_flight          : int         = 0
    started_tasks      : int         = 0       # monotonic counter
    walltime_deadline  : float       = 0.0
    accepting_new_tasks: bool        = True    # flipped False by drain
    finished_at        : float | None = None   # terminal-state timestamp
    # Why this pilot went FAILED, truncated to ``PILOT_ERROR_MAX``.  A
    # submit-side failure ('psij error: … Disk quota exceeded') is
    # otherwise visible only in the broker log, while every consumer of
    # this record sees a pilot that simply is not there.
    error              : str | None  = None
    # -- capability-class fields ------------------------------------------
    # ``member_id`` is the pool member this pilot was submitted for; ``''``
    # means the implicit member of a legacy pool.  ``attributes`` and the
    # size/endpoint snapshots are taken **at submit time** and never change:
    # a pilot outlives its member, and a removed member's pilots still have
    # to be cancelled (``endpoint_name``), sized (the node counts) and
    # matched (``attributes``) after the member is gone.
    member_id          : str         = ''
    attributes         : dict        = field(default_factory=dict)
    endpoint_name      : str         = ''      # who runs the psij job
    nodes              : int         = 0
    cpus_per_node      : int         = 0
    gpus_per_node      : int         = 0
    # This pilot **is** an endpoint the dispatcher adopted (a
    # ``pilot: endpoint`` member, plan 122), not a batch job it submitted.
    # Stamped once at creation and persisted, because the two end
    # differently -- an adopted pilot goes DONE, never FAILED, when its
    # endpoint disappears or its member is removed -- and the distinction
    # has to survive a restart.  Deliberately NOT inferred from a missing
    # ``psij_job_id``: a *submitted* pilot has none either, for the window
    # between its child endpoint name being pre-bound and psij answering.
    adopted            : bool        = False

    def lag(self) -> float | None:
        '''Return the PENDING→ACTIVE duration, or ``None`` if not yet active.'''
        if self.active_at is None:
            return None
        return self.active_at - self.submitted_at

    def is_terminal(self) -> bool:
        '''Return whether this pilot is in a terminal (DONE/FAILED) state.'''
        return self.state in PILOT_TERMINAL_STATES

    def free_capacity(self) -> int:
        '''Return open task slots, or 0 when draining/terminal.'''
        if self.state != PILOT_ACTIVE or not self.accepting_new_tasks:
            return 0
        return max(0, self.capacity - self.in_flight)


@dataclass
class TaskRecord:
    '''Dispatcher's view of one dispatched task, keyed by ``task_id``.'''
    task_id      : str
    pool         : str
    cmd          : list[str]
    cwd          : str                          # shared-FS scratch path
    owning_sid   : str         = ''             # session that owns the pool
    priority     : int         = 0
    inputs       : list[str]   = field(default_factory=list)
    outputs      : list[str]   = field(default_factory=list)
    state        : str         = TASK_QUEUED
    pilot_id     : str | None  = None           # set on assignment
    rhapsody_uid : str | None  = None           # rhapsody-side task uid
    # Dispatches so far, counted at claim and kept across a re-execution of
    # the same ``task_id``: the suffix of ``rhapsody_uid``, so an event of a
    # stale copy never names the live one.
    attempt      : int         = 0
    submitted_at : float       = 0.0
    started_at   : float | None = None
    finished_at  : float | None = None
    exit_code    : int | None  = None
    arrival_ts   : float       = 0.0            # tie-break for queue ordering
    error        : str | None  = None
    # Per-task resource shape as submitted, validated at submit by
    # ``plugin_task_dispatcher.parse_requirements`` (shape -- which may
    # also derive an omitted ``cores`` from ``ranks``) and
    # ``check_requirements_against_pool`` (fit + backend gate).
    # ``{}`` means "no declaration" and forwards byte-identically to
    # pre-requirements behaviour.  An older ``state.json`` without the key
    # loads as ``{}`` because ``record_from_dict`` drops unknown keys and
    # this field defaults.  ``software``/``labels`` are persisted but not
    # acted on in this round (dispatcher-side placement attributes; plan
    # 121).
    requirements : dict        = field(default_factory=dict)
    # -- capability-class fields ------------------------------------------
    # The member this task is currently placed on -- set at dispatch beside
    # ``pilot_id`` and cleared with it when a pilot loss re-queues the task.
    # Redundant with ``pilots[pilot_id].member_id`` by construction; kept
    # because it is on the wire, so a consumer need not join on the pilot.
    member_id    : str | None  = None
    # Times a pilot loss re-queued this task; capped by the pool policy's
    # ``max_requeues``.
    requeues     : int         = 0
    # Files the dispatcher actually holds for this task under
    # ``<state_dir>/inputs/<task_id>/`` (submitted as ``inputs_b64``).  NOT
    # ``inputs``, which keeps its client-declared meaning -- the names a
    # client says the task consumes, which the dispatcher never acts on.
    spooled      : list[str]   = field(default_factory=list)
    # True when ``cwd`` was assigned by the dispatcher at dispatch rather
    # than supplied by the client, so a re-dispatch to another member may
    # re-assign it.
    cwd_assigned : bool        = False
    # Rhapsody-dialect tasks: the serialized task dict as submitted
    # (JSON-safe -- cloudpickled fields ride as base64 strings), forwarded
    # verbatim to the pilot's rhapsody session.  ``None`` marks an
    # exec-style task, which runs off ``cmd``/``cwd`` as before.
    task_dict    : dict | None = None

    # Set by every attribute assignment (``__init__`` included) and cleared
    # once the record is written, so a persist writes only the task rows that
    # changed without serialising every record to find out.  Not a dataclass
    # field: it is never persisted, compared, or put on the wire.  The record
    # fields are only ever *assigned*, never mutated in place.
    _dirty = True

    def __setattr__(self, name: str, value: Any) -> None:
        self.__dict__[name] = value
        if name != '_dirty':
            self.__dict__['_dirty'] = True

    def is_terminal(self) -> bool:
        '''Return whether this task is in a terminal state.'''
        return self.state in TASK_TERMINAL_STATES


# ---------------------------------------------------------------------------
# Node-hour accounting
# ---------------------------------------------------------------------------

def node_hours(pilots: Iterable[PilotRecord] | None,
               now: float | None = None,
               since: float | None = None) -> float:
    '''Return the node-hours consumed by *pilots*, a list of :class:`PilotRecord`.

    Records, not ``asdict`` views: budget reads run per member per policy
    tick, and a deep copy per pilot per read is pure waste.  A pilot that
    has not finished yet is charged up to *now*.

    The node count is ``PilotRecord.nodes`` — the size snapshot taken at
    submit time.  It is the only source that is correct for a
    **mixed-node-count** pool and the only one that still works once the
    pilot's member has been removed (its size menu is gone with it).  A
    record without one (a pre-121 record) is skipped.

    A record with no ``active_at`` is skipped entirely: a pilot that never
    reached ACTIVE consumed no allocation, and queue time is not charged.

    *since* charges only the time from that instant on: a member's budget
    is its current join's (``PoolMember.joined_at``), and a pilot's hours
    before the join belong to an earlier membership.

    This lives here, not in the federation, because the dispatcher needs it
    for its own per-member summary and must not import a federation module.
    '''
    if now is None:
        now = time.time()

    total = 0.0
    for pilot in pilots or ():
        nodes = pilot.nodes or 0
        if not nodes:
            continue

        # Charge from ``active_at`` ONLY: a pilot's queue time is not
        # allocation time, and a pilot that never reached ACTIVE consumed
        # nothing.  (Falling back to ``submitted_at`` would both bill queue
        # time and charge a never-started record from the epoch to `now`.)
        # Both timestamps are tested against ``None``, not truthiness: a
        # ``0.0`` is the epoch, which is a legitimate (if odd) instant and
        # must not read as "absent".
        start = pilot.active_at
        if start is None:
            continue
        if since is not None:
            start = max(start, since)
        end = pilot.finished_at
        if end is None:
            end = now
        total += nodes * max(0.0, end - start) / 3600.0

    return total


# ---------------------------------------------------------------------------
# Atomic JSON I/O
# ---------------------------------------------------------------------------

def write_json_atomic(path: str | Path, payload: Any) -> None:
    '''Write *payload* as JSON to *path* atomically (tempfile + ``os.replace``).

    The tempfile is created in the destination directory so the rename stays
    on one filesystem; it is fsynced before the replace so a crash can only
    ever leave the old file or the new file, never a torn one.
    '''
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix='.state.', suffix='.tmp',
                               dir=str(path.parent))
    try:
        # one-shot ``dumps``: ``json.dump`` streams through the pure-Python
        # encoder, about 3x slower on a large ledger
        with os.fdopen(fd, 'w') as f:
            f.write(json.dumps(payload, default=str))
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def read_json(path: str | Path, default: Any = None) -> Any:
    '''Return the JSON at *path*, or *default* when absent/unreadable.'''
    path = Path(path)
    if not path.is_file():
        return default
    try:
        return json.loads(path.read_text())
    except (OSError, ValueError) as e:
        log.warning('task_dispatcher: unreadable state %s: %s', path, e)
        return default


# ---------------------------------------------------------------------------
# Record (de)serialisation
# ---------------------------------------------------------------------------

def record_from_dict(record_cls: type, data: dict) -> Any:
    '''Reconstruct a record dataclass from *data*, dropping unknown keys.

    Unknown keys are ignored so an older ``state.json`` survives a schema
    addition.
    '''
    valid = {f.name for f in dataclasses.fields(record_cls)}
    return record_cls(**{k: v for k, v in data.items() if k in valid})


def records_from(data: dict | None, record_cls: type) -> dict[str, Any]:
    '''Reconstruct a ``{id: record}`` map from a persisted dict.'''
    return {rec_id: record_from_dict(record_cls, rec)
            for rec_id, rec in (data or {}).items()}


def records_to(records: dict[str, Any]) -> dict[str, dict]:
    '''Serialise a ``{id: record}`` map to plain dicts for persistence.'''
    return {rec_id: asdict(rec) for rec_id, rec in records.items()}


# ---------------------------------------------------------------------------
# Per-pool durable store
# ---------------------------------------------------------------------------

DB_NAME     = 'state.db'
LEGACY_NAME = 'state.json'

_SCHEMA = '''
CREATE TABLE IF NOT EXISTS meta (
    key         TEXT PRIMARY KEY,
    value       TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS pilots (
    pid         TEXT PRIMARY KEY,
    state       TEXT NOT NULL,
    record      TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS tasks (
    task_id     TEXT PRIMARY KEY,
    state       TEXT NOT NULL,
    finished_at REAL,
    record      TEXT NOT NULL,
    task_dict   TEXT);
CREATE INDEX IF NOT EXISTS tasks_by_state ON tasks (state);
'''
_SCHEMA_VERSION = '1'

_LIVE_TASK_STATES = (TASK_QUEUED, TASK_RUNNING)


def _dumps(obj: Any) -> str:
    return json.dumps(obj, default=str, separators=(',', ':'))


def task_row(rec: 'TaskRecord') -> tuple:
    '''Return the ``tasks`` row for *rec*: indexed columns + JSON text.

    The opaque ``task_dict`` (a rhapsody task with its cloudpickled body)
    gets its own column so the record column stays small.
    '''
    record = {f.name: getattr(rec, f.name)
              for f in dataclasses.fields(rec) if f.name != 'task_dict'}
    td = None if rec.task_dict is None else _dumps(rec.task_dict)
    return (rec.task_id, rec.state, rec.finished_at, _dumps(record), td)


def task_from_row(record: str, task_dict: str | None) -> 'TaskRecord':
    '''Rebuild a clean (not dirty) :class:`TaskRecord` from its row.'''
    data = json.loads(record)
    data['task_dict'] = None if task_dict is None else json.loads(task_dict)
    rec = record_from_dict(TaskRecord, data)
    rec._dirty = False
    return rec


def pilot_row(rec: 'PilotRecord') -> tuple:
    '''Return the ``pilots`` row for *rec*.'''
    record = {f.name: getattr(rec, f.name) for f in dataclasses.fields(rec)}
    return (rec.pid, rec.state, _dumps(record))


class PoolStore:
    '''One SQLite database for a pool: config, pilots, tasks.

    Opened with a rollback journal (``journal_mode=DELETE``) and
    ``synchronous=FULL``: every committed transaction is on disk before
    :meth:`write` returns, so an acknowledged submit survives a power loss,
    not only a process crash.  Not WAL: the state root is often a home
    directory on NFS / GPFS / Lustre, where SQLite's WAL (a shared-memory
    index) is not supported.  A commit costs about 1.7 ms on a laptop SSD
    (WAL: 0.9 ms).  Rows written per commit are only the changed ones, so
    the commit cost is flat in the pool's history.

    Mutations come from the plugin's event-loop thread; a lock still
    guards the connection, which is opened with ``check_same_thread=False``
    so a flush from a helper thread cannot trip sqlite's thread check.  The
    connection is (re)opened on demand, so a write after :meth:`close`
    (a late flush for a torn-down pool) is harmless.
    '''

    def __init__(self, state_dir: str | Path) -> None:
        self._dir  = Path(state_dir)
        self._dir.mkdir(parents=True, exist_ok=True)
        self._path = self._dir / DB_NAME
        self._lock = threading.Lock()
        self._conn: sqlite3.Connection | None = None
        self._closed = False

    @property
    def path(self) -> Path:
        '''Return the backing ``state.db`` path.'''
        return self._path

    # -- connection -------------------------------------------------------

    def _db(self) -> sqlite3.Connection:
        if self._conn is None:
            conn = sqlite3.connect(str(self._path), isolation_level=None,
                                   check_same_thread=False)
            try:
                conn.execute('PRAGMA journal_mode=DELETE')
                conn.execute('PRAGMA synchronous=FULL')
                conn.executescript(_SCHEMA)
                conn.execute('INSERT OR IGNORE INTO meta VALUES (?, ?)',
                             ('schema', _SCHEMA_VERSION))
            except BaseException:
                conn.close()        # a retry must not leak a descriptor
                raise
            self._conn = conn
        return self._conn

    def close(self) -> None:
        '''Close the connection.  A later use (a late flush for a
        torn-down pool) opens one for that call only.'''
        with self._lock:
            self._closed = True
            self._drop_conn()

    def _drop_conn(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            finally:
                self._conn = None

    @contextlib.contextmanager
    def _using(self):
        '''Hold the lock and yield the connection; after :meth:`close`,
        close it again when done, so a late call leaks no descriptor.'''
        with self._lock:
            try:
                yield self._db()
            except sqlite3.Error:
                # a broken handle (a stale NFS handle, a replaced file)
                # must not fail every retry: the next call opens anew
                self._drop_conn()
                raise
            finally:
                if self._closed:
                    self._drop_conn()

    # -- replay probe -----------------------------------------------------

    @staticmethod
    def read_header(state_dir: str | Path) -> dict | None:
        '''Return ``{'owning_sid', 'config'}`` of the pool stored in
        *state_dir* (database, else -- none, or one whose import never
        committed -- a legacy ``state.json``), or ``None``.

        Neither creates a database nor migrates; an interrupted commit's
        journal is rolled back, as any open of the store would.
        '''
        state_dir = Path(state_dir)
        db = state_dir / DB_NAME
        if db.is_file():
            try:
                # read-write, on the existing file only: a commit cut short
                # leaves a hot journal, which a read-only connection cannot
                # roll back (and the probe would skip the pool)
                conn = sqlite3.connect(str(db))
                try:
                    rows = dict(conn.execute(
                        "SELECT key, value FROM meta "
                        "WHERE key IN ('owning_sid', 'config')"))
                finally:
                    conn.close()
                if 'config' in rows:
                    return {'owning_sid': json.loads(
                                rows.get('owning_sid', '""')),
                            'config'    : json.loads(rows['config'])}
            except (sqlite3.Error, ValueError) as e:
                # an import cut short before its schema commit: the legacy
                # file is still the pool's state
                if (state_dir / LEGACY_NAME).is_file():
                    log.warning('task_dispatcher: unreadable state %s: %s; '
                                'reading %s', db, e, LEGACY_NAME)
                elif isinstance(e, sqlite3.OperationalError):
                    raise           # locked, I/O: not 'no pool here'
                else:
                    log.warning('task_dispatcher: unreadable state %s: %s',
                                db, e)
                    return None
        payload = read_json(state_dir / LEGACY_NAME, default=None)
        if not isinstance(payload, dict) or 'config' not in payload:
            return None
        return payload

    # -- load -------------------------------------------------------------

    def load(self) -> dict:
        '''Return ``{'owning_sid', 'config', 'pilots', 'tasks'}``.

        ``pilots`` and ``tasks`` are ``{id: record}`` maps of clean
        records; ``tasks`` holds the live (QUEUED/RUNNING) ones only.  A
        legacy ``state.json`` is imported first when there is no database.
        '''
        # Not "no database yet": an import killed before its one commit
        # leaves a database without a config row, and is simply redone.
        legacy = self._dir / LEGACY_NAME
        try:
            if legacy.is_file():
                if not self._has_config():
                    self._migrate(legacy)
                else:
                    # imported, but the rename after the commit was cut
                    # short: the file is stale, set it aside now
                    os.replace(legacy,
                               legacy.with_name(LEGACY_NAME + '.migrated'))
            try:
                return self._load()
            except (ValueError, TypeError) as e:
                # a row that does not decode: damage too (a legacy file
                # that does not import is not, and is raised as it is)
                return self._recover(e, legacy)
            finally:
                # a dormant (replayed) pool holds no descriptor; the first
                # write opens the connection again
                with self._lock:
                    self._drop_conn()
        except sqlite3.DatabaseError as e:
            # A damaged file ('not a database', 'malformed': the base class
            # itself) must not keep the pool from ever being declared
            # again: set it aside and start empty, as an unreadable
            # state.json did.  Anything else -- locked, I/O, read-only
            # (OperationalError), bad legacy data (IntegrityError) -- is
            # not damage, and the good file stays where it is.
            if type(e) is not sqlite3.DatabaseError:
                raise
            return self._recover(e, legacy)

    def _recover(self, err: Exception, legacy: Path) -> dict:
        '''Set a damaged store aside and load from scratch (or from the
        legacy file beside it).'''
        self._set_aside(err)
        if legacy.is_file():           # the legacy ledger still holds it
            self._migrate(legacy)
        return self._load()

    def _set_aside(self, err: Exception) -> None:
        '''Move a damaged ``state.db`` (and its journal) out of the way.'''
        with self._lock:
            self._drop_conn()
        stamp = time.strftime('%Y%m%d-%H%M%S') + f'-{time.time_ns() % 10**9}'
        for name in (DB_NAME, DB_NAME + '-journal'):
            src = self._dir / name
            if src.exists():
                os.replace(src, self._dir / f'{name}.corrupt-{stamp}')
        log.error('task_dispatcher: damaged pool state %s (%s): set aside '
                  'as %s.corrupt-%s; the pool starts empty',
                  self._path, err, DB_NAME, stamp)

    def _load(self) -> dict:
        with self._using() as db:
            meta = dict(db.execute('SELECT key, value FROM meta'))
            pilots = {}
            for (record,) in db.execute('SELECT record FROM pilots'):
                rec = record_from_dict(PilotRecord, json.loads(record))
                pilots[rec.pid] = rec
            tasks = {}
            for record, td in db.execute(
                    'SELECT record, task_dict FROM tasks '
                    'WHERE state IN (?, ?)', _LIVE_TASK_STATES):
                rec = task_from_row(record, td)
                tasks[rec.task_id] = rec
        return {
            'owning_sid': json.loads(meta.get('owning_sid', '""')),
            'config'    : json.loads(meta['config']) if 'config' in meta
                          else None,
            'pilots'    : pilots,
            'tasks'     : tasks,
        }

    def _has_config(self) -> bool:
        '''Whether the database exists and holds a pool config.'''
        if not self._path.is_file():
            return False
        with self._using() as db:
            row = db.execute(
                "SELECT 1 FROM meta WHERE key = 'config'").fetchone()
        return row is not None

    def _migrate(self, legacy: Path) -> None:
        '''Import a legacy ``state.json`` once, then rename it aside.'''
        payload = read_json(legacy, default=None)
        if not isinstance(payload, dict):
            return
        pilots = records_from(payload.get('pilots'), PilotRecord)
        tasks  = records_from(payload.get('tasks'),  TaskRecord)
        meta = {'owning_sid': payload.get('owning_sid', '')}
        if 'config' in payload:
            meta['config'] = payload['config']
        self.write(meta=meta, pilots=pilots.values(), tasks=tasks.values())
        target = legacy.with_name(LEGACY_NAME + '.migrated')
        os.replace(legacy, target)
        log.info('task_dispatcher: imported %s (%d pilots, %d tasks) into '
                 '%s; kept the old file as %s', legacy, len(pilots),
                 len(tasks), self._path.name, target.name)

    # -- write ------------------------------------------------------------

    def write(self, meta: dict | None = None,
              pilots: Iterable[PilotRecord] = (),
              tasks: Iterable[TaskRecord] = ()) -> int:
        '''Upsert *meta* keys, *pilots* and *tasks* in one transaction.

        Returns the number of rows written.
        '''
        meta_rows  = [(k, _dumps(v)) for k, v in (meta or {}).items()]
        pilot_rows = [pilot_row(p) for p in pilots]
        task_rows  = [task_row(t) for t in tasks]
        n = len(meta_rows) + len(pilot_rows) + len(task_rows)
        if not n:
            return 0
        with self._using() as db:
            db.execute('BEGIN IMMEDIATE')
            try:
                if meta_rows:
                    db.executemany(
                        'INSERT OR REPLACE INTO meta VALUES (?, ?)',
                        meta_rows)
                if pilot_rows:
                    db.executemany(
                        'INSERT OR REPLACE INTO pilots VALUES (?, ?, ?)',
                        pilot_rows)
                if task_rows:
                    db.executemany(
                        'INSERT OR REPLACE INTO tasks VALUES (?, ?, ?, ?, ?)',
                        task_rows)
                db.execute('COMMIT')
            except BaseException:
                # sqlite may have rolled back already (disk full, I/O
                # error): a second ROLLBACK would mask the cause
                if db.in_transaction:
                    db.execute('ROLLBACK')
                raise
        return n

    # -- point reads ------------------------------------------------------

    def load_task(self, task_id: str) -> TaskRecord | None:
        '''Return one task's record from the database, or ``None``.'''
        with self._using() as db:
            row = db.execute(
                'SELECT record, task_dict FROM tasks WHERE task_id = ?',
                (task_id,)).fetchone()
        return None if row is None else task_from_row(*row)

    def load_tasks(self, task_ids: Iterable[str]) -> dict[str, TaskRecord]:
        '''Return the stored records of *task_ids* (those that exist), in
        one query per 500 ids: a submit batch is checked at once.'''
        ids, out = list(task_ids), {}
        with self._using() as db:
            for i in range(0, len(ids), 500):
                chunk = ids[i:i + 500]
                marks = ','.join('?' * len(chunk))
                for record, td in db.execute(
                        f'SELECT record, task_dict FROM tasks '
                        f'WHERE task_id IN ({marks})', chunk):
                    rec = task_from_row(record, td)
                    out[rec.task_id] = rec
        return out

    def count(self, table: str) -> int:
        '''Return the number of rows in *table* (``pilots`` / ``tasks``).'''
        if table not in ('pilots', 'tasks'):
            raise ValueError(table)
        with self._using() as db:
            return db.execute(
                f'SELECT COUNT(*) FROM {table}').fetchone()[0]
