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
The default plugin set loads rhapsody on `compute` and `standalone`
endpoints only; start any other endpoint, a login-node one for example,
with `--plugins default,rhapsody`.

## Install and start

Install the package with its `service` extra on the broker host and on
every client:

``` bash
pip install "radical.doppelganger[service]"
```

Until the first release is on PyPI, install from pinned commits as
described in [Install](https://radicaldoppelganger.readthedocs.io/en/latest/tutorial/install/).

Load the plugin next to the defaults:

``` bash
radical-orbit-broker.py --plugins default,dt
```

## Client API

``` python
from radical.orbit import EndpointRuntime
from radical.doppelganger.components import TRUTHY, DataType

# MySensor is a component class from your own module; see the
# Doppelganger service guide for writing one and shipping it
from my_twin import MySensor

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
another process, keep `dt.sid` and pass it there:
`rt.get_plugin('broker', 'dt', sid=sid)`. Only `unregister_session()`
ends a session. The
[Service guide](https://radicaldoppelganger.readthedocs.io/en/latest/use/service/)
covers every call, `create_twin` and its `wait` and `timeout` included.

## Further reading

- [Run the twin on the service](https://radicaldoppelganger.readthedocs.io/en/latest/tutorial/service/):
  broker, endpoint and client, step by step.
- [Service guide](https://radicaldoppelganger.readthedocs.io/en/latest/use/service/):
  every client call.
- [Status and limits](https://radicaldoppelganger.readthedocs.io/en/latest/overview/status-and-limits/):
  what v1 does not do.
