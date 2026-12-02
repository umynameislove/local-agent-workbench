# Project resource registry

Workbench indexes locally registered Agent Skills and plugin components for a project. Add a `resource_registry` object to the private version two configuration.

```json
"resource_registry": {
  "sample-project": {
    "sources": [
      {"id": "review-tools", "format": "agent", "root": "/opt/workbench-resources/review-tools", "version": "1.0.0"}
    ],
    "grants": [],
    "advisor_enabled": false
  }
}
```

Use an absolute canonical root. A `skill` source is a directory containing `SKILL.md`. Plugin formats `agent`, `codex` and `claude` recognize portable `plugin.json`, `.codex-plugin/plugin.json` and the optional `.claude-plugin/plugin.json`, respectively. Supported discovery covers skill directories, MCP declarations and hook declarations. The plugin manifest digest is available for inspection. A component digest covers the selected skill and invocation metadata, or the MCP and hook declarations and applicable local configuration files. References, scripts and server binaries need their own authorization before any future executable integration.

1. `GET /api/projects/{project}/resources` lists available sources, metadata, hashes and grant status. Source IDs disambiguate copy names such as an active skill and an archived one. The registry reports unavailable components and retains valid siblings. Descriptions are data.
2. To approve a component, copy only `source`, `component`, `version` and `digest` from that entry into the project's `grants` list. Component IDs are `skill/<name>`, `mcp` and `hook`. Projects and components have independent grants.
3. `POST /api/projects/{project}/resources/select` accepts the four exact pin fields and returns a selected metadata receipt. `POST /api/projects/{project}/resources/load` checks the current grant and bytes again and returns a skill's pinned Markdown body as text. MCP and hook entries are visible and can be selected for inspection. Their use requires a separate runtime adapter. Workbench never installs the plugin or follows commands embedded in its text.

Skill text, quoted skill names and plugin declarations have no routing authority. Suggestions and successful selection leave loading as an explicit action. Updating a component invalidates its previous grant until you approve the new digest. A native invocation policy of `disable-model-invocation: true` or `allow_implicit_invocation: false` keeps a skill out of advisor candidates and allows explicit manual selection.

## Optional local advisor

Pass a trusted local callable as `resource_advisor` when constructing the Workbench app, and set `advisor_enabled` for the relevant project. `POST /api/projects/{project}/resources/suggest` accepts `{"task": "Compare the review findings."}`. The callable receives `version`, `project_id`, `task` and `candidates`. Candidates include eligible metadata and pins. Return up to 16 exact pins. Workbench discards ineligible, changed and duplicate suggestions, and checks current authority before presenting them. When the advisor is absent or off, the endpoint returns `manual` and the same manual select and load endpoints remain available. An adapter error returns `unavailable`.

This mock selects at most the first approved candidate. Use it to test wiring with fixture resources.

```python
def fixture_advisor(request):
    return [
        {key: item[key] for key in ("source", "component", "version", "digest")}
        for item in request["candidates"][:1]
    ]


app = create_app(resource_advisor=fixture_advisor)
```

The callable is a trusted component inside the local Workbench process. Keep its inputs local. The backend passes no skill bodies or plugin settings to it and independently controls selection and loading.
