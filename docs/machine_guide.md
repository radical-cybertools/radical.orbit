# Machine setup guide

ORBIT reaches an HPC facility through **three complementary access paths**,
each provided by a plugin. A given workflow may use one or several:

| Path | What it does | Plugin |
|----|----|----|
| **PsiJ** | Submit and monitor *batch jobs* on the machine, through an ORBIT endpoint
running on that machine's login/compute node. | `psij <rest_api>` |
| **IRI** | Drive the facility's *IRI REST API* (resources, jobs, incidents,
allocations) — no endpoint on the machine required. | `iri <plugin_iri>` |
| **Globus** | Move *data* between facility collections, out of band. | `globus <plugin_globus>` |

This guide shows how to set each one up, then gives per-facility notes.

## PsiJ — batch jobs via an endpoint

1.  Start the broker somewhere reachable from the machine (see the
    *Getting Started* guide), and copy its URL (and, for HTTPS, its
    certificate and auth token) to the machine.

2.  On the machine's login node, start an endpoint:

        radical-orbit-endpoint.py --url https://<broker-host>:8000 \
                                  --cert broker_cert.pem

    The endpoint auto-detects the batch system (SLURM `squeue` / PBSPro
    `qstat`) and loads the `psij` and `queue_info` plugins.

3.  Submit jobs through the `psij` client
    (`submit_job` / `get_job_status` / `cancel_job`).

**Firewalled compute nodes.** When the endpoint must run on a compute node that
cannot open a direct socket to the broker, `submit_tunneled` launches a child
endpoint with an SSH tunnel. Pick the mode that matches the site's SSH policy:

- `forward` — the child opens `ssh -L` from compute to the login host.
  Use where **compute → login SSH is allowed** and login → compute is blocked
  (e.g. Perlmutter, Aurora).
- `reverse` — the login-side parent opens `ssh -R` to the compute host.
  Use where **compute → login is blocked** but login → compute works
  (e.g. Odo).
- `none` — the child connects directly (no SSH).

## IRI — facility REST API

No endpoint is required — the broker talks to the facility's IRI service directly.

1.  Obtain a facility access token (NERSC uses Globus, OLCF uses S3M — see the
    per-facility notes below).

2.  Connect and use the per-endpoint instance client (see
    `Plugin: iri <plugin_iri>` for the full API):

        from radical.orbit import EndpointRuntime

        rt    = EndpointRuntime(broker_url="https://my-broker:8000").start()
        iri   = rt.get_plugin("broker", "iri_connect")
        nersc = iri.connect("nersc", token="<token>")
        print(nersc.list_resources("compute"))

The token lives only in broker process memory and is dropped on
`disconnect`.

## Globus — data staging

1.  Acquire a Globus Transfer token (or a refresh token + client id for
    long transfers).
2.  Register a `globus` session with that credential and submit transfers
    between two collection UUIDs. Bytes flow collection-to-collection, never
    through ORBIT. See `Plugin: globus <plugin_globus>`.

## Per-facility notes

| Facility | IRI auth | PsiJ scheduler | Compute tunnel |
|----|----|----|----|
| **NERSC / Perlmutter** | Globus (`iri.nersc` → `api.iri.nersc.gov`) | SLURM | `forward` |
| **OLCF / Frontier** | S3M (`iri.olcf` → `amsc-open.s3m.olcf.ornl.gov`) | SLURM | `forward` (verify site policy) |
| **OLCF / Odo** | S3M (`iri.olcf`) | SLURM | `reverse` |

!!! note

    The IRI endpoints and their auth methods are defined in
    `radical.orbit.iri_endpoints` (`IRI_ENDPOINTS`); add a facility by
    extending that table. Scheduler and tunnel choices reflect current site
    SSH policy — confirm against the facility's own documentation before a
    production run, as policies change.

## NERSC Perlmutter with Dragon

A rhapsody endpoint whose sessions use a Dragon backend (`dragon_v3`)
must run inside a Dragon runtime: rhapsody's Dragon backend drives
Dragon's Batch API, which exists only in a process tree that the
`dragon` launcher started.  Each item below is an independent pitfall
or procedure; most of the pitfalls fail by hanging, not by exiting.

**Launch through the wrapper, on a compute node.**  Copy the broker's
certificate and token first (see *Getting Started*), to
`~/.radical/orbit/broker_cert.pem` and `~/.radical/orbit/broker.token`.
Elsewhere, point `$RADICAL_ORBIT_BROKER_CERT` at the certificate file;
`$RADICAL_ORBIT_BROKER_TOKEN` takes the token's value, not a path
(`export RADICAL_ORBIT_BROKER_TOKEN=$(cat <token-file>)`).  A `wss://`
URL with a self-signed certificate needs the pinned cert.  Then start
the endpoint inside an allocation with
`radical-orbit-endpoint-wrapper.sh`, from the venv that has `dragonhpc`
installed:

    salloc -N 1 -C cpu -q interactive -t 02:00:00 -A <account>
    export RADICAL_ORBIT_BROKER_URL=wss://<broker-host>:8000
    <venv>/bin/radical-orbit-endpoint-wrapper.sh -n <endpoint-name>

This recipe needs ORBIT 0.8.0 or newer, whose wrapper resolves its venv
when it runs.  At the time of writing 0.8.0 is available from source
only (the `devel` branch); PyPI has 0.7.0.  In 0.7.0 and earlier the
wrapper is generated from a template with paths fixed when the package
was built (issue #121), so it can point at a venv that does not exist
on the machine.  There,
launch `dragon` yourself, with the two settings below:

    export PATH=<venv>/bin:$PATH
    export SLURM_EXPORT_ENV=ALL
    export PYTHONPATH=$(<venv>/bin/python3 -c 'import sysconfig; p = sysconfig.get_paths(); print(p["purelib"] + ":" + p["platlib"])')${PYTHONPATH:+:$PYTHONPATH}
    <venv>/bin/dragon <venv>/bin/radical-orbit-endpoint.py -n <endpoint-name>

The wrapper launches the endpoint through `dragon` whenever `dragon` is
installed in its venv, except on a Slurm host without an allocation
(`sbatch` present, `SLURM_JOB_ID` unset) or a PBS host without one
(`qsub` present, `PBS_JOBID` unset); there, and without Dragon, it runs
plain Python.  It also sets the two variables below (`SLURM_EXPORT_ENV`
only inside a Slurm allocation).  If you launch
`dragon` yourself, set them by hand.

- **The venv's `bin/` must be on `PATH`.**  Dragon's launcher starts
  `dragon-network-config-launch-helper` and `dragon-backend` through
  `srun` by name, so a lookup by absolute path is not enough.
- **`SLURM_EXPORT_ENV=ALL`.**  A job submitted with `--export=NONE`
  (deliberately, or by a facility API) stamps `SLURM_EXPORT_ENV=NONE`
  into the job, and every inner `srun` then scrubs its environment:
  Dragon's helpers lose the `PATH` above.  `--export=NONE` also
  implies `--get-user-env` in Slurm, so it is not a clean environment.

**Python 3.12.0 does not work.**  A CPython regression in exactly 3.12.0
(gh-112358, fixed in 3.12.1) breaks `struct.Struct` subclasses, and
Dragon fails at import of `dragon.transport.tcp.messages` with
`TypeError: Struct() argument 1 must be a str…`.  Build the venv on
3.12.1 or newer.  Stay on the Python minor the clients use: rhapsody
gates cloudpickled function tasks on a matching Python version.

**Never enable Dragon's channel logging on a run that should work.**
`-l dragon_file=DEBUG -l stderr=DEBUG` routes Dragon's logs through its
own channels and can deadlock multi-node bring-up right after
`BEIsUp`/`FENodeIdxBE`: the job keeps running and the endpoint never
registers.  Use it only to debug a startup that is already broken.

**Keep the venv on `/pscratch`, not on `/global/homes`.**  Imports from
a home-filesystem venv take several times longer per node, and Dragon
bring-up from there slows down with the node count until it does not
complete at all (seen from 8 nodes up).  Keep the checkout there too;
the credentials can stay in `~/.radical/orbit/`.

**Do not prepend `/usr/lib64` to `LD_LIBRARY_PATH`.**  It shadows the
venv's or conda env's own libraries; the endpoint registers, and the
Dragon engine build then hangs until the client's session times out.

**Task code and Dragon's multiprocessing.**  Under Dragon, stdlib
`multiprocessing` is Dragon's: its processes, pools and pipes, and even
`multiprocessing.pool.ThreadPool`, which has been seen landing in
Dragon's pool.  `multiprocessing.Pipe` is `None` under `dragon -s`.
Task bodies that start process pools, thread pools from
`multiprocessing`, or ZMQ broker processes can fail there; scikit-learn
with `n_jobs != 1` did in a tested deployment.  Run such code
sequentially, or send its traffic through ORBIT.

**Debugging a hang.**  Dragon tends to crash and hang rather than crash
and exit: a wedged frontend keeps the job `RUNNING` for its whole
walltime, and its stderr can be cut off mid-traceback.  Debug in an
interactive allocation, redirect stderr to a file early (`exec 2>file`
in a batch script), and open a shell on a node of the running job with
`srun --jobid=<jobid> --overlap -w <node> --pty bash`.  With
`dragon -m -N <n>` the endpoint process may run on a node other than the
first one.

**Stopping.**  Signal the wrapper, not `dragon`.  From 0.8.0 the wrapper
stays the parent of `dragon` and forwards `TERM` to the endpoint, which
releases its resources before Dragon tears down.  The forwarding finds
the endpoint through a pid file in the node-local `$TMPDIR` (or `/tmp`),
so it works only when the endpoint runs on the wrapper's node; with
`dragon -m -N <n>` it may not (see *Debugging a hang*), and then the
broker disconnect below, or a `TERM` sent to the endpoint process on its
own node, is the way to stop it.  In a batch job the
signal has to reach the wrapper: `#SBATCH --signal=B:TERM@120` signals
only the batch shell, with lead time before the walltime.  Make the
wrapper the job's process by `exec`ing it as the script's last command:

    #!/bin/bash
    #SBATCH -N 1 -C cpu -q regular -t 02:00:00 -A <account>
    #SBATCH --signal=B:TERM@120
    export RADICAL_ORBIT_BROKER_URL=wss://<broker-host>:8000
    exec <venv>/bin/radical-orbit-endpoint-wrapper.sh -n <endpoint-name>

The broker URL may be given as `https://` or `wss://`: the runtime
treats both the same.

Keep the `exec` as the script's last command.  Work that has to run
after the endpoint ends belongs in a second job submitted with
`--dependency=afterany:<jobid>`: forwarding the signal from a shell that
keeps running is easy to get wrong (a shell runs a trap only after its
foreground child exits, and every extra signal interrupts its `wait`).

Without `B:`, Slurm signals every job step, Dragon's `srun`s included,
and not the batch shell.  To stop a job early the same way, signal its
batch shell: `scancel --batch --signal=TERM <jobid>`.  A plain
`scancel <jobid>` signals every process of the job at once: whether the
endpoint still unregisters then depends on its own `TERM` handling
racing Dragon's teardown (if it loses, the broker drops it only when
its heartbeat times out), and killing Dragon's `srun` steps under it can
leave its backend steps orphaned.

In 0.7.0 and earlier the wrapper `exec`s `dragon`, so a signal to the
job or to the wrapper hits Dragon directly, with the effects above.
Signal the endpoint's Python process alone instead: it handles `TERM`
by stopping its runtime, which unregisters it, and exits, and Dragon
then ends.  Find it from a shell on the job's node (see *Debugging a
hang*); `dragon`'s own command line names the endpoint script too, so
pick the Python process, not the launcher.

The broker can also disconnect an endpoint:

    token=${RADICAL_ORBIT_BROKER_TOKEN:-$(cat "$HOME/.radical/orbit/broker.token")}
    curl --cacert "${RADICAL_ORBIT_BROKER_CERT:-$HOME/.radical/orbit/broker_cert.pem}" \
         -H "Authorization: Bearer ${token:?set the broker token}" \
         -X POST https://<broker-host>:8000/endpoint/disconnect/<endpoint-name>

The broker removes the endpoint and tells it to terminate.  From 0.8.0
the endpoint then releases its resources and exits.  In 0.7.0 it only
closes its connection: it is unregistered, but the process and Dragon
keep running, and the job still has to be ended as above.

ORBIT's own connections do not check the host name when a certificate
is pinned, since the pinned certificate is their only trust root;
`curl` always checks that the certificate names the host it connects
to.  Issue the certificate for the name you connect to, or connect by
the certificate's name and map it to the broker's address: replace the
URL with `https://<cert-name>:8000/...` and add
`--resolve <cert-name>:8000:<broker-ip>`.
