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

Select a supported context and output size based on the installed artifact and available memory. The optional `thinking` preference applies when the installed model reports support. Leave it unset to use the model default. A turn that reaches its output limit or returns no answer or tool proposal records a failure and retains observed usage. A missing cache count or memory sample remains unknown. Local execution has one heavy lane. `max_local_waiting` sets the number of waiting requests the application accepts. Queue position is visible across restarts. Cancellation before dispatch removes a request from the waiting line. After dispatch, a connection close alone is insufficient evidence to reuse the lane.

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
