# Local document indexing

Add `document_roots` to version two of the private Workbench configuration. Each key names a configured project. The value lists project-relative directories you approve for local indexing.

```json
"document_roots": {
  "sample-project": ["docs", "research notes"]
}
```

Index a document from one of those directories.

```sh
agent-workbench document sample-project "research notes/outline.md"
```

The command prints the document version, chunk count and any PDF pages without extractable text. Index UTF-8 `.txt`, `.md` or `.rst` files directly. For PDF indexing, install Poppler so `pdftotext` is on your local `PATH`. A PDF without extractable text returns `no_text`. The index keeps PDF page numbers and text-file line numbers, both starting at 1. PDF extraction is limited to 128 pages and 16 MiB of input, and text extraction to 2 MiB. Scanned pages require a separate OCR workflow.

Workbench retains extracts by project, path and source bytes in the private runtime cache. The document version also fingerprints the extract, so a citation cannot silently move when a fresh extraction differs. Workbench checks the live file and directory grant before serving a cached extract. Removing a directory from `document_roots` revokes access through Workbench. The operating account can discard stored extracts by removing `cache/documents` from its runtime directory.

The authenticated local project API exposes `POST /api/projects/{project}/documents/index` with `{"path": "docs/notes.txt"}`. It returns metadata and numbered chunk anchors. Use `POST /api/projects/{project}/documents/read` with `path`, `version` and `chunk` to read one exact chunk. If the file or grant changes, get a new index before selecting evidence again.

## Reader preparation and validation

Configure an OpenRouter connection, exact model and explicit `reader`, `reviewer` or `advice` profile in the project team. Grant the approved upstream slugs per project and connection in the private version two configuration.

```json
"reader_providers": {
  "sample-project": {"research-api": ["approved-provider"]}
}
```

`GET /api/projects/{project}/reader/catalog/{agent}` explicitly looks up the configured model through the OpenRouter metadata API using the configured Keychain credential. The response reports the observed model capabilities, context limit and listed prices. Missing prices remain `null`. Runtime availability remains `unverified`. A provider base slug can include endpoint variants according to OpenRouter routing rules.

1. Create a local task with the explicit `agent_id` and an `execute` intent. The work order binds the project and profile. A native execution request cannot dispatch an OpenRouter task.
2. At `POST /api/projects/{project}/jobs/{job}/reader/prepare`, send `provider`, `input_limit`, and `sources`. Each source contains `path`, `version` and `chunk` from the index. The input limit is also enforced as a conservative limit on serialized UTF-8 bytes. The response includes an ephemeral `preparation_id`, task token, payload hash and source labels.
3. At `POST /api/projects/{project}/jobs/{job}/reader/validate`, send `preparation_id` and `result`. `result` contains `task` set to the token, `status`, `findings`, `assumptions` and `unknowns`. Each finding contains `text` and `sources`, using only the labels issued for that preparation. `insufficient_evidence` requires empty findings and at least one unknown. Add an approved source and prepare again if new evidence becomes available.

Reader and reviewer receive the task text, applicable deliverable and criteria, and explicitly selected excerpts from their approved document directories. Advice receives the task text and can cite `task`. The candidate payload uses opaque labels in place of local paths, project IDs and job IDs. Document text is marked as untrusted evidence. Only Reader profiles can propose configured document tools, and their arguments are validated locally. These controls prepare and validate locally. Paid inference, tool execution and spend controls require the Reader runner.

Validation resolves references against current authority, the exact preparation and current version and anchors. Use the returned `source_references` status as evidence that the references resolve. Evaluate whether the excerpt supports the statement separately. A restart drops preview receipts and retains the private extract cache.
