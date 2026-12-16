# Plugin: `dt`

The `dt` plugin runs **digital twins as a service**. It comes with
[RADICAL Doppelganger](https://radicaldoppelganger.readthedocs.io), not
with ORBIT. A digital twin is a graph of components that consumes a live
data stream, serves predictions from a model and keeps that model
current. The plugin hosts the twins on the broker, keeps them running
after their client disconnects, and runs their tasks on endpoints through
the rhapsody plugin.

Doppelganger's documentation is authoritative for everything below; this
page only shows how the plugin fits into ORBIT.

## Architecture

`PluginDT`  
A **broker-side** plugin. It holds sessions and their twins, and
executes the graph verbs a client sends. A session owns execution
engines on one or more endpoints, which its twins share.

`DTClient`  
The client helper `get_plugin('broker', 'dt', ...)` returns. Component
classes travel to the broker cloudpickled, so client and broker run the
same Python, cloudpickle and Doppelganger versions.

Endpoints  
Ordinary endpoints with the rhapsody plugin. The twins' tasks run there.
Rhapsody runs on `compute` and `standalone` endpoints only: it does not
load on a login node, even when named in `--plugins`. For in-situ
inference, start endpoints with `RADICAL_ORBIT_RHAPSODY_NOTIFY_WINDOW=0`
(the default notification window adds about 250 ms to every sequential
prediction); [Run the twin on the service](https://radicaldoppelganger.readthedocs.io/en/latest/tutorial/service/)
shows the full endpoint setup.

## Install and start

Install the package with its `service` extra on the broker host and on
every client:

The package is not on PyPI yet: until its first release, install from
pinned commits as described in
[Install](https://radicaldoppelganger.readthedocs.io/en/latest/tutorial/install/).
From the release on:

``` bash
pip install "radical.doppelganger[service]"
```

Load the plugin next to the defaults:

``` bash
export RADICAL_ORBIT_BROKER_URL=https://localhost:8000
DT_STREAM_BACKEND=orbit radical-orbit-broker.py --plugins default,dt
```

Every process, the broker included, needs `RADICAL_ORBIT_BROKER_URL`.
`DT_STREAM_BACKEND=orbit` carries the twins' streams over the broker's
authenticated connection; see
[Choosing a data plane](https://radicaldoppelganger.readthedocs.io/en/latest/use/data-plane/)
and [Run the twin on the service](https://radicaldoppelganger.readthedocs.io/en/latest/tutorial/service/).

## Client API

``` python
from radical.orbit import EndpointRuntime
from radical.doppelganger.components import TRUTHY, DataType
from radical.doppelganger.service import register_user_modules

# your own module, with MySensor in it: it is not installed on the
# broker, so ship it by value before packaging its classes
import my_twin
from my_twin import MySensor

register_user_modules([my_twin])

READING = DataType('reading')

rt = EndpointRuntime()
rt.start(wait=True)

dt   = rt.get_plugin('broker', 'dt', config={
           'engines': {'inference': {'endpoint_name': 'local_ep'}}})
twin = dt.create_twin()        # polls until ready, 300 s by default
dt.add_task(twin, dt.package(MySensor), TRUTHY, READING, is_persistent=True)
dt.start(twin)
...
dt.twin_close(twin)
dt.unregister_session()
```

Sessions are always persistent and outlive the client. To reattach from
another process, keep `dt.sid` and pass it there. That process must
import the client first: a client-only `EndpointRuntime` does not
discover plugins, and `get_plugin` raises `plugin class for 'dt' not
found` without it:

``` python
import radical.doppelganger.service          # registers the dt plugin
from radical.orbit import EndpointRuntime

sid = ...                                     # dt.sid, saved by the first process
rt = EndpointRuntime()
rt.start(wait=True)
dt = rt.get_plugin('broker', 'dt', sid=sid)
```

`unregister_session()` ends
a session, and so does `dt.close()`: do not call it on a client you mean
to reattach to. The
[Service guide](https://radicaldoppelganger.readthedocs.io/en/latest/use/service/)
covers every call, `create_twin` and its `wait` and `timeout` included.

## Further reading

- [Run the twin on the service](https://radicaldoppelganger.readthedocs.io/en/latest/tutorial/service/):
  broker, endpoint and client, step by step.
- [Service guide](https://radicaldoppelganger.readthedocs.io/en/latest/use/service/):
  every client call.
- [Status and limits](https://radicaldoppelganger.readthedocs.io/en/latest/overview/status-and-limits/):
  what v1 does not do.
