# Runtime setup and routing

Use the [local security model](security.md) when configuring a provider. The Workbench uses the operator's installed CLI or local daemon. Provider setup does not activate jobs. A saved assignment must be explicitly started in the Workspace.

## Runtime profiles

| Runtime | Setup | Boundaries |
| --- | --- | --- |
| Codex | Install the official CLI with named permission profiles. Sign in to the exact private Codex slot with the CLI. | The CLI must report ChatGPT authentication. Workspace tools use the task's linked worktree, write paths and protected inputs. |
| Claude Code | Install an unmodified CLI that provides restricted mode, safe mode and a configuration directory in its authentication status. Sign in using the CLI in the selected private configuration directory under `providers/claude/<slot>` in the runtime home. | Workbench accepts the CLI's own Claude account login in that directory. A profile without `native_workspace` gets an empty runtime directory and no tools. A workspace profile gets only native file tools under explicit project permission rules. Shell commands, web tools and MCP are excluded from this grant. |
| Ollama | Run a local Ollama daemon that reports cloud disabled. Configure the exact installed model tag, its full digest from `/api/tags` and the context length. | Inference consumes the request and work order fields. The runtime does not read the project checkout or implement native filesystem or command tools. Ollama tool calls are proposals. |

Activate the requested connection and verified model in configuration and restart Workbench. Set `agent_system.native_execution_enabled` to `true` to enable explicit starts. Both subscription CLIs use their own published sign in flows. Workbench keeps no OAuth token in its database. Follow the provider terms applicable to your own use. [Claude Code terms and authentication](https://code.claude.com/docs/en/legal-and-compliance#authentication-and-credential-use)

Claude relies on the trusted CLI and machine management policy. Claude restricted mode does not override enterprise managed policy. Its file grant uses explicit native read and edit rules, with additional denies for protected inputs and Workbench configuration directories. Native continuation keeps the same owned session and reapplies its permissions. A process restart leaves an unconfirmed attempt for reconciliation.

## Configure an installed Ollama model

Start a daemon bound to numeric loopback with cloud disabled. For example:

```sh
OLLAMA_HOST=127.0.0.1:11434 OLLAMA_NO_CLOUD=1 ollama serve
```

Read `GET /api/status` and `GET /api/tags` from this daemon. Workbench uses a loopback HTTP connection with proxy and redirect handling disabled. It checks the server version, cloud status, exact tag and full digest. It uses Ollama's `:local` selector and checks model metadata again at completion. Keep daemon configuration and model tags stable during an attempt. A later digest check detects changes. It cannot provide an atomic digest lock on versions that dispatch by tag. [Disable Ollama cloud](https://docs.ollama.com/faq#how-do-i-disable-ollamas-cloud-features) · [Ollama model metadata](https://docs.ollama.com/api/tags)

Put these records in the named arrays under `agent_system`. Replace `example:installed` and its illustrative digest with the results observed on your daemon.

```json
{
  "connections": [
    {"id": "ollama", "kind": "local", "enabled": true, "endpoint": "http://127.0.0.1:11434"}
  ],
  "models": [
    {
      "id": "local-model",
      "connection_id": "ollama",
      "model": "example:installed",
      "artifact_digest": "0000000000000000000000000000000000000000000000000000000000000000",
      "context_tokens": 2048,
      "capabilities": ["streaming", "structured_output"],
      "verified": true
    }
  ],
  "agents": [
    {"id": "local-reader", "role": "local_assistant", "model_id": "local-model", "max_output_tokens": 256,
      "thinking": false}
  ],
  "teams": [
    {"project_id": "example-project", "agent_ids": ["local-reader"]}
  ]
}
```

Select a supported context and output size based on the installed artifact and available memory. The optional `thinking` preference applies when the installed model reports support. Leave it unset to use the model default. A turn that reaches its output limit or returns no answer or tool proposal records a failure and retains observed usage. A missing cache count or memory sample remains unknown. Local execution has one heavy lane. `max_local_waiting` caps ready local tickets at admission. Tasks waiting for prerequisites can enter the queue without occupying that quota. Cancellation before dispatch removes the exact waiting ticket. After dispatch, a connection close alone is insufficient evidence to reuse the lane.

## Route a task

Manual selection binds one approved project profile. For automatic selection set the project team `mode` to `auto`, specify its `lead_id`, and list any permitted alternatives in `fallback_agent_ids`. The Workspace offers **Route within project team**. The task may request a specific role preference from its assignment fields.

The API accepts a typed `routing` object on a request with an explicit `intent`:

```json
{
  "mode": "auto",
  "task": "triage",
  "required": ["structured_output"]
}
```

Project policy and required capabilities gate candidates before preferences apply. Optional `affinity_job_id` must name a task from the selected project. The route records the approved profile, policy version and alternatives. The launcher rechecks the bound authority before sending the prompt. Changing provider after a failed or uncertain attempt requires a new assignment.

Runtime health displays measured observations and recent tokens. **Check connections** explicitly requests fresh probes for the selected project's approved profiles. Authentication and past usage leave remaining subscription quota unknown.

## Task graphs and recovery

Submit a graph with `POST /api/projects/{project_id}/task-graphs` and a unique `Idempotency-Key` header. A graph contains up to 128 tasks. Each node has a `key` and a `task` using the existing task submission fields. Give each task an explicit execution intent and a project agent or route. `intent.depends_on` accepts another node's key or a stored task ID in the same project. `parent` can reference a node key for grouping. Read the stored ID mapping from the response or `GET /api/projects/{project_id}/task-graphs/{graph_id}`.

The graph is written in one transaction. Task creation leaves each task ready for its normal planning step. A start is required once planning and any worktree preparation are done. A requested child waits in the queue until all of its exact prerequisites reach `completed`. A failed or cancelled prerequisite blocks the requested child. Independent eligible jobs continue through the queue. Parent links record lineage. Use dependency edges to order execution.

For a single task, `POST /api/jobs` also accepts `Idempotency-Key`. Replay the same key with the same request to get the stored identity, including after a restart. A different payload with that key receives a conflict. Keys are scoped to the project and operation. To revise an order, submit a new explicit order with `supersedes_job_id`. An unstarted predecessor is cancelled and its evidence stays available. Existing dependency edges keep their original task IDs. Resolve an active predecessor before revising it.

Schedulers sharing one runtime database and configuration compete in a SQLite write transaction. Each eligible ticket holds an expiring reservation before dispatch. On expiry before dispatch permission, another scheduler can reserve the task with a new generation and attempt ID. Cancel with the current `attempt_id` from the execution endpoint. Once dispatch permission is stored, an expired or pre-upgrade in-flight attempt enters reconciliation and retains its resources. Restart recovery never assumes a missing acknowledgement proves the provider did not receive the request. A restarted scheduler can run other eligible jobs within the remaining capacity.

CLI acknowledgement comes from its validated session identity. Ollama's local session handle is followed by acknowledgement only when the daemon produces an accepted response. An expired owner cannot renew, append runtime output or settle an attempt. Completion and release commit together after the supervisor confirms termination. An observed Codex usage limit pauses that provider slot for 60 seconds across restarts. `retry_after` describes the local cooldown and vendor quota remains unknown.

Back up the runtime database before upgrading. Schema migrations preserve frozen task orders, legacy waiting tickets and uncertain attempts. To run an earlier version, restore its matching backup to a separate runtime instead of opening the upgraded database.
