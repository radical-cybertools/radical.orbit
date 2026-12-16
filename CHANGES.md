
* For a list of bug fixes, see
  https://github.com/radical-cybertools/radical.orbit/issues?q=is%3Aissue+is%3Aclosed+sort%3Aupdated-desc
* For a list of open issues and known problems, see
  https://github.com/radical-cybertools/radical.orbit/issues?q=is%3Aissue+is%3Aopen+


Version 0.8.0 release                                                 2026-12-16
--------------------------------------------------------------------------------

  - task dispatcher: capability-class pools with members from several sites,
    per-task resource requirements, requeue and reconciliation after endpoint
    loss, per-pool SQLite store, `auto` batch executor
  - federation plugin: resources join class pools as members
  - rhapsody plugin: backend arguments per session, default backend
    `dragon_native`, data backends in remote sessions, telemetry switch,
    retention window for finished tasks, oversized results fail their task
  - sessions: one idle timeout per session, session-scoped events and
    subscriptions, coordinated close
  - broker: configurable keepalive deadline, coalesced topology broadcasts,
    failed calls on endpoint resume
  - transport: configurable WebSocket compression
  - globus plugin: loaded by default, supports globus-sdk 4.x, session owner
    checks
  - psij plugin: graceful cancel of endpoint jobs
  - gateway: Explorer UI of endpoint-hosted plugins (opt-in)
  - endpoint wrapper: resolve the virtual environment at runtime
  - docs: switch to MkDocs, Perlmutter machine guide, dt plugin page


Version 0.7.0 release                                                 2026-08-25
--------------------------------------------------------------------------------

  - First release of digital twin plugin


Version 0.6.0 release                                                 2026-08-24
--------------------------------------------------------------------------------

  - fix sdist release files


Version 0.5.0 release                                                 2026-08-19
--------------------------------------------------------------------------------

  - fix json encoding edge case


Version 0.4.0 release                                                 2026-08-19
--------------------------------------------------------------------------------

  - fix license file
  - add conda recipe


Version 0.3.0 release                                                 2026-08-17
--------------------------------------------------------------------------------

  - switch to proper star topology


Version 0.0.1 release                                                 2026-03-11
--------------------------------------------------------------------------------

  - initial release for radical project 'radical.orbit'


Version 0.1.0 release                                                 2026-03-31
--------------------------------------------------------------------------------

  - development milestone toward AmSC demo


--------------------------------------------------------------------------------
