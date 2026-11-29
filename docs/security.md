# Workbench authority and local boundaries

The Workbench server runs for the local machine operator. Start it on a loopback interface. The local user and the Workbench installation, runtime files and operating system are trusted. Other websites, repository content, documents, external services and agent outputs can supply data. The controller obtains permission from the local session or the separately authenticated phone gateway.

## Requests and assignments

The app treats the action selected in the Workspace as the current intent. The composer opens in Draft preview. A preview displays an assignment with its action, project, base and permitted agent scope. Selecting New task makes task creation available and provides an optional scope preview. Creating a task records the request and its Git base. Starting a worker and applying an approved patch are separate explicit actions. Preview records grant zero execution authority.

`POST /api/projects/{project_id}/intent` prepares a preview. It takes the same `project_id`, `request`, optional `agent_id`, and `intent` fields as task submission. Use `intent.action` from `answer`, `read`, `diagnose`, `draft`, or `execute`. The optional fields are `deliverable`, `criteria`, `inputs`, `preserve`, `depends_on`, `stop_when`, `write_paths`, and `sensitivity`. `inputs`, `preserve`, and `write_paths` use project relative paths. `depends_on` lists existing task IDs within the same project. The controller records the base and the agent binding. New native work waits for its prerequisites to reach `completed`.

`POST /api/jobs` accepts an explicit `execute` work order. The local session sets the request source. The resulting assignment is immutable for that task. The native supervisor rechecks the current project and profile before launching. The adapter uses a Codex permission profile with worktree reads, writes in the narrowed scope and read only access for preserved paths. It explicitly denies shared temporary directories outside the assigned workspace. The controller rejects protected or out of scope paths again when reviewing and applying the final diff.

Read the saved assignment at `GET /api/projects/{project_id}/jobs/{job_id}/work-order`. Existing records may have a legacy request without a structured work order. Their stored project and profile still govern execution. An unavailable or revoked profile cannot gain a replacement implicitly.

## Boundaries and checks

| Boundary | Data or effect at risk | Controller behavior |
| --- | --- | --- |
| Browser and API | A website shares the machine or the hostname on a different port. | Loopback peer and Host checks, exact Origin, Fetch Metadata, an origin scoped HttpOnly session, and an explicit action header for state changes. Key material stays outside response bodies. |
| Project team | A request or proposal names another project, tool or worker. | The current project and configured team supply the binding. The backend checks requested capability against the selected role and narrows it to the assignment. Job and approval scope can be supplied through `X-Workbench-Project`. |
| API context | A source asks a model to use a different tool, credential or destination. | The project sensitivity, task label and configured connection control cloud eligibility. API worker dispatch needs provider and spend authorization. |
| File and worktree | A path points outside its root, into a nested repository or through a filesystem alias. | File tree and preview use descriptor relative lookups and bounded reads. Review and apply validate the linked worktree and exact diff. Application verifies the clean original repository and the final file contents. |
| Local test process | A test loads code from the worktree and attempts writes or network access. | The configured test action uses a macOS isolation profile with source reads, temporary writes and network denied. Missing isolation causes the action to fail. The browser and providers cannot supply an argument array. |
| Approval | The artifact, authority or expiration changes after display. | A request binds the displayed bundle, current task and expiry. Application requires a fresh check of the same bundle, original base, current policy and expiry. The controller makes the applying state durable before changing the original checkout. |
| Memory | A handoff references another project or treats a stored note as permission. | Memory references are evidence associated with a task. The server does not use memory to grant privileges. A note from any source cannot supersede a task's contract or current project rights. |
| Telegram | A forged update or stale delivery selects a different owner, task or scope. | The gateway uses a local credential separate from the browser session. Bot, owner and chat are checked, and the current project and task data class gate projected counts, reviews, notices and delivery. Only explicitly configured phone operations are exposed. |
| Credentials and telemetry | A key arrives in request text, logged errors, worker events or a review diff. | Connection metadata accepts a Keychain service reference for API credentials. Native accounts use separate storage. Subprocess environments are filtered, and new review bundles containing recognized credential material anywhere in the patch are refused. Application error logs record a failure category. The default server disables HTTP access logs. Pattern checks have limited coverage, so credentials belong in credential storage. |

The owner can use an isolated test application, a browser session or an approved local script. A process running as the same trusted OS user can access that user's runtime files. The Workbench API does not provide public authentication or multiuser isolation on a shared host. Project mode controls application operations, and the separate runtime sandbox controls subprocess access.

## Local API session

Opening the Workspace issues a session for its exact origin. A loopback script can obtain the same session by requesting `GET /api/session` and keeping its cookie in a private cookie jar. Send `X-Workbench-Action: 1` on writes. Sessions expire on server restart. The Telegram verifier uses a different boot credential from the private runtime directory. A browser cookie cannot authenticate a gateway update.

`GET /api/projects/{project_id}/planner` returns deadline, blocker and watcher groups, task lanes, attention items, an event cursor and a revision from one database snapshot. The view reports recorded state and uses `unknown` for watcher health when it has no observation. `POST /api/projects/{project_id}/planner/items` accepts `revision`, `kind`, `title`, and `due_at` for local blockers or deadlines. A concurrent change yields a revision conflict.

`GET /api/projects/{project_id}/files` lists a bounded directory and `GET /api/projects/{project_id}/file?path=...` previews bounded UTF 8 text. Both accept an optional `job_id` that selects a verified worktree within that exact project. Responses omit absolute filesystem paths.
