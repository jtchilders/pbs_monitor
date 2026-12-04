# Agent API (`/agent/v1`)

A minimal, authenticated, **read-only** HTTP API for a management agent (e.g. Mike Papka's agent) to query job metadata from PBS Monitor. It is served by the existing dashboard server (`pbs-monitor web`) under the `/agent/v1` prefix. The existing dashboard routes (`/`, `/api/...`, `/page/...`) are unchanged and remain unauthenticated, so the server must only ever listen on loopback.

Design limits:

- Bearer-token authentication on every `/agent/v1` route.
- One endpoint, `GET /agent/v1/jobs`. No raw SQL, no generic query endpoint, no table selection, no write methods.
- Queries are bounded: at most a 31-day window, at most 100 rows per page. On PostgreSQL each request also runs with a transaction-local `statement_timeout` of 5 s.
- Responses contain an explicit allow-list of job fields. Command line/argv, working directory, environment (`Variable_List`), output paths, `execution_node` and the raw PBS payload are never returned.
- No PostgreSQL listener, network or `pg_hba.conf` changes are required or expected: the API reads through the server's existing database connection.

---

## 1. Configure the token (secret)

The server reads the token from the `PBS_MONITOR_AGENT_API_TOKEN` environment variable on every request.

- **Treat it as a secret.** Never commit it to git, never put it in `pbs_monitor.yaml`, never paste it on a command line (it would land in shell history and `ps` output).
- If the variable is unset or blank, every `/agent/v1` request returns **503** (fail closed) and the server logs a warning at startup.

Generate a token and store it in a file only you can read:

```bash
umask 077
mkdir -p ~/.config/pbs_monitor
openssl rand -hex 32 > ~/.config/pbs_monitor/agent_api_token
chmod 600 ~/.config/pbs_monitor/agent_api_token
```

Hand the token to the agent's operator over a secure channel (not email or chat logs).

## 2. Start the server on loopback only

The dashboard routes are unauthenticated, so the server **must** bind to `127.0.0.1`, never `0.0.0.0` or the node's hostname.

```bash
cd ~/pbs_monitor            # directory containing pbs_monitor.yaml
source venv/bin/activate

export PBS_MONITOR_AGENT_API_TOKEN="$(cat ~/.config/pbs_monitor/agent_api_token)"
pbs-monitor web --host 127.0.0.1 --port 18991
```

Equivalent invocation without the console script:

```bash
python -m pbs_monitor.cli.main web --host 127.0.0.1 --port 18991
```

Verify that it is only listening on loopback:

```bash
ss -ltnp | grep 18991       # expect 127.0.0.1:18991, not 0.0.0.0:18991
```

Note: loopback is reachable by every user logged in to the same login node. The bearer token is what protects `/agent/v1` from them. The dashboard routes have no such protection (this is pre-existing behaviour).

## 3. Agent access over an SSH ControlMaster

The agent authenticates to Polaris with its own SSH credentials and MFA, then tunnels to the loopback port. Example `~/.ssh/config` on the agent's host:

```sshconfig
Host polaris-agent
    HostName <login-node-hostname>   # the specific login node running pbs-monitor web
    User <agent-account>
    ControlMaster auto
    ControlPath ~/.ssh/cm-%r@%h:%p
    ControlPersist 8h
    ExitOnForwardFailure yes
```

Open (or reuse) the master connection, then add a local forward through it:

```bash
ssh -fN polaris-agent                                   # authenticates once, starts the master
ssh -O forward -L 18991:127.0.0.1:18991 polaris-agent   # add the forward to the running master
ssh -O check polaris-agent                              # confirm the master is alive
```

On the agent host, `http://127.0.0.1:18991/agent/v1/...` now reaches the server. Bind the local end to loopback (as above) so other hosts on the agent's network cannot use the forward.

To tear it down:

```bash
ssh -O cancel -L 18991:127.0.0.1:18991 polaris-agent    # remove just the forward
ssh -O exit polaris-agent                               # close the master
```

Polaris login nodes are not interchangeable: `HostName` must be the specific node running the server.

## 4. Calling the API

Keep the token in an environment variable and reference it. Never type a literal token in a command.

```bash
# On the agent host. Load the token without echoing it.
read -rs PBS_MONITOR_AGENT_API_TOKEN && export PBS_MONITOR_AGENT_API_TOKEN

curl -sS --fail-with-body \
  -H "Authorization: Bearer ${PBS_MONITOR_AGENT_API_TOKEN}" \
  "http://127.0.0.1:18991/agent/v1/jobs?start=2026-11-01T00:00:00Z&end=2026-11-08T00:00:00Z&owner=alice&limit=50&offset=0"
```

### `GET /agent/v1/jobs`

Lists jobs whose `submit_time` falls in a UTC window, newest first (`submit_time` desc, then `job_id` desc).

| Parameter | Type | Default | Rules |
|---|---|---|---|
| `start` | ISO 8601 datetime | — | Inclusive lower bound on `submit_time`. Naive values are treated as UTC; offsets are converted to UTC. |
| `end` | ISO 8601 datetime | — | Exclusive upper bound on `submit_time`. Same handling as `start`. |
| `owner` | string | — | Optional exact match on job owner, 1–50 characters. |
| `limit` | integer | 50 | 1–100. |
| `offset` | integer | 0 | 0–1,000,000. |

Window rules:

- At least one of `start`/`end` is required.
- If only `start` is given, `end = start + 31 days`. If only `end` is given, `start = end − 31 days`.
- `end` must be after `start`, and `end − start` must not exceed 31 days.

Response (`200`):

```json
{
  "items": [
    {
      "job_id": "7159563.polaris-pbs-01.hsn.cm.polaris.alcf.anl.gov",
      "job_name": "train_run",
      "owner": "alice",
      "project": "ProjA",
      "allocation_type": "INCITE",
      "queue": "prod",
      "state": "FINISHED",
      "nodes": 2,
      "total_cores": 64,
      "walltime": "01:00:00",
      "submit_time": "2026-11-14T12:00:00Z",
      "start_time": "2026-11-14T12:10:00Z",
      "end_time": "2026-11-14T12:40:00Z",
      "queue_time_seconds": 600,
      "actual_runtime_seconds": 1800,
      "occupied_seconds": 1800,
      "exit_status": 0,
      "outcome_class": "success",
      "run_count": 1,
      "last_updated": "2026-11-14T12:41:02Z"
    }
  ],
  "limit": 50,
  "offset": 0
}
```

Field notes:

- `state` is one of `QUEUED`, `RUNNING`, `HELD`, `WAITING`, `TRANSITIONING`, `EXITING`, `SUSPENDED`, `COMPLETED`, `FINISHED`, `UNKNOWN_END`.
- `outcome_class` is one of `success`, `signal_killed`, `walltime_killed`, `requeued`, `could_not_run`, `error`, `unknown`, or `null` for jobs not yet classified.
- All timestamps are UTC. Any field may be `null` except `job_id`.
- Fewer than `limit` items means the last page was reached. There is no total count, by design: it would need an unbounded `COUNT(*)`.

Status codes:

| Status | Meaning |
|---|---|
| 200 | Success. |
| 401 | Missing, malformed or wrong `Authorization: Bearer` header (includes `WWW-Authenticate: Bearer`). Checked before any parameter validation. |
| 405 | Non-GET method. |
| 422 | Invalid parameters: missing range bound, range > 31 days, `end` ≤ `start`, unparseable datetime, `limit`/`offset`/`owner` out of bounds. |
| 503 | `PBS_MONITOR_AGENT_API_TOKEN` is not configured on the server. |

## 5. Logging

Each `/agent/v1` request produces one INFO line from the `pbs_monitor.web.agent_api` logger:

```
agent_api request method=GET path=/agent/v1/jobs status=200 duration_ms=12.4 items=37
```

The line never contains request headers (so no `Authorization` header or token) or the query string. `items=` appears only when the endpoint returned a page. Uvicorn's own access log, enabled by `pbs-monitor web`, records the request line including the query string (owner, timestamps) but never headers.

## 6. Token rotation and revocation

The token is read from the server process's environment, so a change takes effect when the server restarts.

**Rotate** (planned):

1. Generate a new token into the token file (step 1).
2. Restart the server with the new value exported (step 2). Requests carrying the old token now get 401.
3. Give the agent operator the new token. Expect a brief window of 401s until the agent switches.

**Revoke** (suspected compromise): stop the server, or restart it **without** `PBS_MONITOR_AGENT_API_TOKEN` set. All `/agent/v1` requests then return 503 while the dashboard keeps working. Then rotate as above. Also review the agent account's SSH access, since the token is only usable from a session that can reach the login node's loopback.

## 7. Login-node maintenance behaviour

The server runs as a user process on one login node. When that node is rebooted, drained or under maintenance:

- The server process stops. The agent's SSH master and forward drop, or the forward connects but gets connection refused. Agents should treat connection errors as "temporarily unavailable" and retry with backoff, not as an empty result.
- Nothing restarts automatically. After maintenance, an operator must start the server again with the token exported (step 2). Until then the agent cannot connect, and if the server is started without the token, it receives 503.
- If the server moves to a different login node, update the agent's `HostName` and re-establish the ControlMaster. Login nodes are not interchangeable.
- Collector or database downtime does not change the API contract. Queries return what is currently stored (possibly stale), or fail with a 5xx if the database is unreachable.
