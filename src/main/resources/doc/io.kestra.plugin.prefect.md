# How to use the Prefect plugin

Trigger Prefect flow runs from Kestra flows and optionally wait for completion.

## Authentication

Set `apiKey` to your Prefect API key. For Prefect Cloud, also set `accountId` and `workspaceId` (both UUIDs from your Cloud workspace URL). For self-hosted Prefect, set `apiUrl` to your server's API endpoint (e.g. `http://127.0.0.1:4200/api`) and omit `accountId`/`workspaceId`. Store `apiKey` in a [secret](https://kestra.io/docs/concepts/secret) and set connection properties on each task.

To reach the Prefect API through an HTTP proxy, set `proxy` with `type: HTTP`, `address`, `port` and, for Basic authentication, `username` and `password` (store them as secrets). `type` must be `HTTP`: it defaults to `DIRECT`, and both `DIRECT` and `SOCKS` are rejected when an address is set (SOCKS proxies are not supported). Create, status polling and cancellation all use the proxy.

## Tasks

`CreateFlowRun` triggers a flow run from a deployment — set `deploymentId` to the deployment UUID and optionally pass `parameters` as a map. By default the task waits for the run to reach a terminal state (`wait: true`); set `wait: false` to return immediately after creation. Control polling with `pollFrequency` (default 5 seconds). The output includes `flowRunId`, `state`, and `flowRunUrl`. Killing the Kestra task, or a worker shutdown, cancels the corresponding Prefect flow run when `wait` is true.
