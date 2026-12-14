# Everyday Use

This guide introduces the main user-facing surfaces after the daemon, cluster,
and provider are configured. It is a map, not an exhaustive command reference;
use `sinomo <command> help` for the installed version.

## Choose an Interaction Surface

| Surface | Best for | Start command |
|---|---|---|
| Terminal UI | Conversation plus occasional CLI commands | `sinomo` |
| Graphical app | Chat, SIFS files, cluster state, and settings | `sinomo-app` or `cargo run -p sinomo-app` |
| One-shot agent | Scripts, focused tasks, and reproducible prompts | `sinomo agent run --prompt <text>` |
| Direct CLI | Configuration, inspection, automation, and operations | `sinomo <command>` |

The TUI connects to the local daemon when available. Within it, `/models list`
is a CLI command while text without `/` is a user message.

Use F1–F4 or click the tabs to switch between Chat, Files, Sessions, and
Settings. Tabs shorten automatically in narrow terminals. The chat footer shows
shortcuts for the current action: Enter sends a message, Tab or Enter accepts a
completion, and Ctrl+C interrupts (pauses) active work. Use Page Up/Page Down
to scroll and Alt+S to select transcript text. Esc clears a chat selection or
cancels an edit first; otherwise it exits chat or returns from another view to
chat.

The `sinomo-app` launcher comes from a desktop release: `sinomo install` run
from that release, or with `--desktop --app-bundle`, places it in
the chosen application directory. An existing active release in the selected
data directory is preserved. A source-checkout or CLI-only install is headless.
See [desktop app rollout](rollout-operations.md#desktop-app-rollout).

### Layouts and panels in the graphical app

The graphical app shows its surfaces as panels, and a layout is an arrangement
of panels. One layout is on screen at a time.

- **Destinations.** The Chat, Cluster, Evolution, Files and Settings buttons in
  the title bar each open that destination's own layout. Chat has **Agents**
  above **Conversations** at the left of a chat; Files has **Locations** at
  the left and **Selection info** at the right; Evolution and Settings are a
  single panel.
- **Cluster.** Each Cluster section is a panel: Overview, Explore, Topology,
  Activity, Logs and Usage. The Cluster layout starts with them grouped as
  tabs. Drag one out to see two sections at once, or add one to another
  layout. A section loads and refreshes while it is on screen. Cluster's
  layout keeps its last section.
- **Chats.** Every chat is a tab, named after its conversation, and the Chat
  layout always holds at least one. Picking a conversation in **Conversations**
  shows it in the chat you are in, or takes you to the tab that already has it
  open. To keep two conversations side by side, Ctrl-click or middle-click one
  (Command-click on macOS): it opens in a new chat tab beside the current one,
  which you can drag to split the area.
- **Layout tabs.** The **+** button in the title bar opens the add menu. Under
  **New layout**, **Chat tab** and **Files tab** open a chat or a file browser
  in a layout of its own, with a tab in the title bar, and so does opening a
  document. Select the tab to return to that layout. Closing the tab closes
  the layout and everything opened in it, after the usual prompt for a document
  with unsaved changes. **Empty layout** opens a layout with no panels, to fill
  from the add menu or by dragging panels into it.
- **Panels.** Under **Add panel**, the add menu lists the other destinations'
  surfaces, the side panels, Cluster's sections, and the panels that active
  modules add. **File tasks** shows a file browser's task queue. Click one
  to add it to the layout on screen, or drag it out of the menu and drop it
  where you want it: for example **Cluster logs**, which then stays in view
  along the bottom beside a conversation and keeps collecting while it is on
  screen. **Workspace: Open the add menu** opens it from the keyboard: the
  arrow keys choose a row, Enter or Space takes it, and Escape closes the menu.
- **Status items.** Left of the connection status, the top bar shows file
  tasks while any is running or has failed; press the item to go to that file
  browser and its **File tasks** panel. A module can report a status there
  too. Nothing is shown while there is nothing to report.
- **The app menu.** The Sinomo icon opens it. **About Sinomo** shows the
  version, platform and connection on the System page of Settings.

Inside a layout:

- Drag a panel's tab to the edge of an area to split it, onto another group to
  join it, or away from every group to float the panel inside the window.
- Drag a tab along its header to reorder it, and drag the divider between two
  areas to resize them.
- Close a panel's tab to take it out of the layout; the add menu brings it
  back. A destination's layout keeps its last surface. A layout tab closes
  when its last surface does, or its last panel if it never held a surface.
- A layout that holds one panel shows no panel tabs: its title-bar tab or
  destination button already names it. The panel tabs appear when a second
  panel joins it.

To move a panel into another layout, drag its tab up to that layout's title-bar
tab or destination button and hold it there until the layout opens, then drop
the panel where you want it. The tab or button is highlighted while it waits.
A layout tab that holds one panel has no panel tab to drag, so drag the layout
tab itself. Escape cancels a drag. Dropping it on the tab or button itself adds it to
that layout in its usual place. The panel leaves the layout it came from, and a
layout tab left without a surface closes.

A layout tab is named after its panel. To give it a name of your own,
right-click the layout tabs and choose **Rename layout…**, or run **Workspace:
Rename this layout**; a blank name returns to the panel's. The same menu resets
or closes the layout on screen.

Each layout is found as you left it, including after a restart. To return a
destination's layout to its starting arrangement, right-click its title-bar
button (touch and hold on a touch screen) and choose **Reset layout**, or run
**Workspace: Reset this layout** for the layout on screen.

Agents, Conversations, Locations, Selection info and File tasks describe the
chat or file browser you selected last, so the same panels serve every layout.
Live views, such as Cluster metrics and logs, keep updating while their panel
is on screen.

A module can add panels of its own. Some describe the chat you selected last,
like Conversations; others belong to the whole workspace. A panel whose module
is turned off keeps its place in your layouts and says that it is unavailable;
close its tab to remove it.

A window narrower than 620 pixels shows one surface at a time, because panels
need room side by side; widening it brings the panels back. To always work that
way, set **Settings → Appearance → Workspace** to **Tabs**, or run **Workspace:
Tabs** from the command search. Chat and Files then keep their side panes
inside the surface, and Cluster shows one section at a time.

### Appearance of the graphical app

**Settings → Appearance** sets how the app looks:

- **Theme**: Light, Dark, Void (true black for OLED screens), or System, which
  follows your operating system.
- **Accent**: the color of selection, primary buttons, keyboard focus and links.
  Default is the theme's own; the others are tuned for each theme.
- **Text size**: scales reading text in messages, files and settings without
  resizing controls.
- **Density**: Compact makes buttons, fields and rows smaller to fit more on
  screen.

Each choice applies at once, is remembered on this device, and is also a
command, such as **Accent: Violet** or **Density: Compact**.

### Commands and shortcuts in the graphical app

Press Ctrl+K (Cmd+K on macOS), or choose **Search commands** in the title bar,
to search every command the app offers: opening a
destination, a Settings page or a Cluster section, opening and closing tabs, and
changing the theme, text size or file view. Type a few words, choose with the
arrow keys, and press Enter. A command that cannot run in the current state,
such as **Close tab** with no tab open, is not listed. Each result shows its
shortcut when it has one.

| Action | Shortcut |
|---|---|
| Show all commands | Ctrl+K or Ctrl+Shift+P |
| Go to Chat, Cluster, Evolution, Files, Settings | Ctrl+1 to Ctrl+5 |
| Open Settings | Ctrl+, |
| New conversation tab | Ctrl+T |
| Close tab | Ctrl+W |
| Next or previous tab | Ctrl+Tab, Ctrl+Shift+Tab |

On macOS, Cmd replaces Ctrl in every shortcut except the two tab-switching ones.

Commands that modules add are listed under **Modules**. A module may suggest a
shortcut for its command; it applies only while no app command and no shortcut
of yours uses the same keys.

To change a shortcut, open **Settings → Shortcuts**, which lists every command
with its shortcut. Select a shortcut and press the keys for the new one.
Backspace leaves the command without a shortcut, Escape keeps the old one, and
**Reset** returns a changed shortcut to its default. A shortcut another command
already uses is refused, with that command's name, so change that one first.
Changes take effect at once.

The page saves to `$SINOMO_DATA_DIR/configs/app/keymap.json`, which you can
also edit by hand; restart the app after doing so. The file maps a command ID
to a shortcut, or to `null` to leave the command without one:

```json
{
  "bindings": {
    "tabs.close": "Ctrl+F4",
    "theme.dark": "Mod+Alt+D",
    "view.files": null
  }
}
```

`Mod` means Cmd on macOS and Ctrl elsewhere. A shortcut needs Ctrl, Alt or Cmd
unless it is a function key, so it never takes a character you are typing.
Command IDs follow the palette's wording in lowercase with hyphens:
`view.<destination>`, `settings.<page>`, `cluster.<section>`, `tabs.new-chat`,
`tabs.new-files`, `tabs.close`, `tabs.next`, `tabs.previous`, `theme.<name>`,
`text-size.<size>`, `files.view.<view>`, `workspace.<mode>`, `panels.<panel>`,
`app.check-connection` and `palette.toggle`. The app ignores an entry it cannot use and keeps that
command's default shortcut.

## Settings

Graphical Settings groups its pages by task:

- **General**: **Appearance** and **System** (connection status, app version,
  and diagnostics). In **Appearance**, the **System** theme follows your operating
  system's light or dark setting on Windows, macOS, and Linux desktops, and changes
  with it while the app is open; it is dark where the system reports no setting.
- **AI**: **Providers**, **Agents**, and **Skills**.
- **This device**: **Storage** (SIFS host mounts, natively or over NFS) and
  **Host access**.
- **Cluster**: **Membership** and **Modules**.
- **Advanced**: **Configuration**, a browser for every setting key with a
  **Cluster** or **This device** scope.

Storage, Host access, Modules, and device-scoped Configuration have a **Node**
selector that chooses the node being managed.

Ordinary remote configuration requires cluster configuration authority, without
granting remote control of the host system. Host filesystem mount changes still
require remote-management consent on the selected node. Grant or revoke host
access locally on that node; selecting it in Settings does not grant permission.

**Host access → Device sharing** controls access to this node's default
microphone, speaker, camera, and motion/environment sensors. Change these switches on the
device that owns the hardware. Sharing is separate from unrestricted remote
management and is off by default. Other authenticated cluster nodes still need
the matching media capability. Turning sharing off revokes access; it does not
revoke Android's permission for local calls. Sensor capture depends on a platform
adapter; Android supplies motion, rotation, magnetic field, light, and pressure
readings where the hardware is available.

On Android, **Set up App Use** opens persistent Accessibility observation/control
and separate screen-sharing settings. App Use requires its packaged OS provider
and local resource grants; semantic observation does not require screen sharing.
See [App Use setup](computer-and-app-use.md#installation-and-local-consent).

## Models and Providers

Show the current default, list models, and change the selection:

```sh
PROVIDER=your-provider-id
MODEL=your-model-id
sinomo models
sinomo models list --provider "$PROVIDER"
sinomo models default --provider "$PROVIDER" --model "$MODEL"
```

Provider-specific reasoning, output, account, and vendor options are explicit:

```sh
sinomo models options show --provider "$PROVIDER"
sinomo models options set --provider "$PROVIDER" --reasoning-effort high
```

Codex model discovery includes GPT-6.2 Sol and Astra, GPT-6.1 Sol and Terra, GPT-6 Astra/Sol/Luna, and
GPT-5.6 Sol, Terra, and Luna when
available to your signed-in account. Astra, Sol, and Terra accept `max` and
`ultra` reasoning; Luna accepts up to `max`. Set options per model:

```sh
sinomo models list --provider codex
sinomo models options set --provider codex --model gpt-6-astra --reasoning-effort ultra --vendor-option service_tier=priority
sinomo models options set --provider codex --model gpt-6.1-sol --reasoning-effort max --vendor-option service_tier=priority
```

Service tiers affect account usage. Use `service_tier=default` to return to the
default tier. In the direct provider, `ultra` selects Codex's underlying model
effort (normally `max`); Sinomo Agent controls agent delegation. See
[Codex provider compatibility](../developer/provider-compatibility.md#codex)
for the source comparison and supported request formats.

The other providers also discover models from their configured endpoints.
OpenAI, Codex, and direct GitHub Copilot now default to `gpt-6.1-sol`;
Anthropic/Claude to `claude-sonnet-5-5`; Gemini to `gemini-3.8-flash`;
and DeepSeek to `deepseek-flash`. Explicit account/model selections are retained.
Claude 5.5 models reject forced tool selection. Sonnet's lowest thinking setting
is `between_tools`; Opus always uses adaptive thinking.
Native tool calls and their continuation state are supported across the HTTP
providers. See [provider compatibility](../developer/provider-compatibility.md)
for reasoning controls, current defaults, and protocol details.

Native model runtime locations and endpoints are cluster-scoped settings. Read
their current values before changing them:

```sh
sinomo models runtime
sinomo models help
```

On a cluster member, open **Settings →
Providers → Add provider → Choose provider**. From the CLI, run
`sinomo providers auth "$PROVIDER" --account "$ACCOUNT"`.

- For **Codex (device sign-in)**, select **Get Codex device code**, open the
  sign-in page, and enter the displayed code.
- For **Claude (account sign-in)**, select **Open Claude sign-in**, paste the
  returned authorization code including its state suffix, and select **Connect
  credential**.
- For an API-key provider, enter the key for the selected account.

Leave the account name empty to use the identity returned at sign-in. For an
API key, Sinomo Agent assigns a provider name with a suffix when needed. Signing in
again updates the matching account. For Codex, each user and workspace pair
can have its own credential. Use **Advanced** for a custom name, model or endpoint. Review the
capabilities and expand **Exact destinations** to inspect the addresses before
connecting. Sinomo Agent stores the credential in the vault and connects it to the
account. **Manage in Credentials** opens the linked item. Its **Used by provider
accounts** section shows which accounts share it. Deleting that item keeps
their configurations and requires each account to reconnect. See
[cluster credential vault](cluster-operations.md#cluster-credential-vault).

Shared provider accounts appear by name on every node. On the credential owner's
device, open **Settings → Providers → Manage sharing**. Choose **Share all with
cluster** to enable chat and model discovery for all eligible accounts owned
there. For a subset, check the accounts you want and choose **Save selection**.
Accounts linked to the same credential appear together. Expand **Show exact
destinations** to review the provider endpoints. If an account's endpoint has
changed, connect the new destination in Providers before sharing it.

Use a version with provider sharing on the credential owner and its approved
holders. Sharing covers current and future cluster members. Each request runs on an
approved credential holder and the holder checks current membership. To stop
cluster-wide access, clear the account and save. Grants approved separately
for particular devices still apply. To grant just one device access, use
**Settings → Credentials → Access → Grant use** on the credential owner.

Choose **Use this account** to select an authorized account for the current
chat. Unlock a holder or restore connectivity if access is unavailable.
Personal credential labels remain private to holders.

The graphical app's **Settings > Providers** page shows each account's API and
tool capabilities, including Responses, realtime voice, hosted search/image
tools, MCP, and local model discovery. Ollama and LM Studio can be added there
without credentials; their endpoint and model remain editable, and connection
testing discovers the locally served model catalog.

## Agents and Durable Sessions

Run the built-in agent or select an imported package:

```sh
sinomo agent run --prompt "Inspect the project and explain its entry points"
AGENT_ID=your-agent-id
sinomo agent run --agent "$AGENT_ID" --prompt "Continue the analysis"
```

Use `--provider`, `--model`, or `--account` for an explicit per-run selection.
Use `--session <session-id>` to continue a persisted session when the package
and provider support the intended workflow.

Inspect packages and readiness before relying on a custom agent:

```sh
sinomo agent inspect
sinomo agent validate
sinomo agent readiness
```

In the graphical app, open **Settings > Agents** to manage the same package
surface. The tool picker includes provider-backed web search and image
generation, and lists whether every packaged tool works in chat, realtime
voice, or both. Its **External integrations** area manages per-agent Streamable
HTTP MCP servers. Each server has a **Protocol** setting that defaults to
detecting whether the endpoint speaks the stateless MCP revision (2026-07-28) or
the older `initialize` handshake, and can be pinned to either when an endpoint
mishandles the probe. MCP credentials are environment-variable references rather
than stored secret values. Granting or revoking the required node-local
`external-integrations` permission is an explicit, confirmed action in the same
area; after saving an agent, **Test readiness** connects to enabled servers and
reports the negotiated protocol version, the server that answered, and the
discovered tool names. Realtime voice can also hand coding, research, or longer
work to the same regular agent and bring the result back into the live
conversation.

For a coding task in **Chat**, the default **main-agent** can use the complete
coding toolset; **coding-agent** remains available as a dedicated workspace
persona. Open the **Workspace** control in the composer and use **Add folder**
to grant the conversation a project directory. A conversation can hold several
folders: commands start in the default (first) folder, **Make default** changes
it, each folder's close button removes it, and **Remove all** revokes every
grant. Workspaces cannot change while a turn is active. Choose a model, then
describe the implementation and validation outcome you want. File reads,
edits, patches, and audited command execution use the granted folders as their
roots, while tool calls and captured command output appear in the
conversation's **Tool activity** expander.

The main agent can also inspect and update registered Sinomo Agent configuration,
read cluster health, and use available module, integration, and remote-node
tools. Operations that affect another node still require that node's explicit
local permission; selecting the main agent does not bypass those checks.

A host-local folder remains on the node that owns it and is not implicitly
copied into SIFS. A workspace selected from a live SIFS filesystem mount uses
that mount directly, so changes synchronize continuously without a copy-back
or checkpoint phase. Dependency directories such as `node_modules` and Python
virtual environments therefore stay local unless the workspace itself is a
SIFS-mounted directory.

An agent can start temporary subagents for parallel or focused subtasks. They
inherit the parent's model, tools, workspace, and permissions, cannot be given
more, are cancelled with their parent, and do not survive a process restart.

A chat runs on one node at a time. Other windows and nodes that open it share
the same conversation and turn; if the hosting node stops, another node takes
the chat over after about 45 seconds and resumes from the last saved session.
Deleting a chat cancels its live work and releases its automatic sandbox; its
stored content is purged 30 days later.

Live sessions expose explicit control commands:

```sh
SESSION_ID=your-session-id
sinomo agent session inspect "$SESSION_ID"
sinomo agent session progress "$SESSION_ID"
sinomo agent session steer "$SESSION_ID" "Recheck the failing test first"
sinomo agent session interrupt "$SESSION_ID" "Wait for my review"
sinomo agent session unpause "$SESSION_ID"
sinomo agent session cancel "$SESSION_ID" "The task is no longer needed"
```

Steering and follow-up queue input for a live runtime. Interrupt pauses the
session: no new model request starts, running tools and subagents finish and
keep their results, and the next message (or `unpause`) continues the work.
Cancel stops the turn now, including running tools and processes, and may lose
unfinished work. In the app, Esc or **Interrupt** pauses and **Cancel
response** stops immediately. Neither erases already committed files or
external effects.

## Indexed-File Memory

Register a directory of Markdown or text sources, build an index generation,
and retrieve evidence:

```sh
sinomo memory root add /absolute/path/to/notes
# Alternatively, select an existing SIFS directory through a running daemon.
sinomo memory root add /services/shared-notes --filesystem sifs
sinomo memory root list
ROOT_ID=your-root-id
sinomo memory index "$ROOT_ID"
sinomo memory query "where did we decide the retention policy?"
```

The source files remain the durable evidence. Indexes are derived and can be
rebuilt. SIFS source files are shared through DFS; root registrations and derived
indexes belong to the node running these commands. Register and index the source
on each node that needs indexed retrieval. Run `memory index` again to reconcile
source changes and deletions; queries recheck the source version and do not serve
changed or unavailable source content as current. Agent memory-note tools do not
automatically register or index their SIFS home.
Joining a different cluster does not rebind an existing SIFS index root;
register the intended source in the new cluster explicitly.

Keep secrets out of a registered root unless its storage and scope
policy are appropriate for those secrets.

## Skills

Sinomo Agent uses the open
[Agent Skills format](https://agentskills.io/home). A skill is a directory with
a required `SKILL.md` and optional `scripts/`, `references/`, `assets/`, or
other resources:

```sh
SKILL_ID=your-skill-id
SCOPE=your-scope
sinomo skill list
sinomo skill import /path/to/skill-name
sinomo skill show "$SKILL_ID" --text
sinomo skill activate "$SKILL_ID" --scope "$SCOPE"
sinomo skill export "$SKILL_ID" --output /path/to/exports
```

Inspect imported instructions and resources before activation. A skill can
guide an agent but cannot grant host, network, filesystem, device, secret, or
rollout permissions. In particular, the experimental `allowed-tools`
frontmatter field does not override Sinomo Agent authority checks.

## Shared Files and SIFS

The graphical app exposes the SIFS namespace in **Files**. Use **Locations** to
move between Sinomo Agent and this device, then use the visible **New**, **Import**,
and item-action controls for everyday work. Copy, move, and download dialogs
offer common Sinomo Agent destinations or the native folder picker, while retaining
an editable exact path for less common destinations.

Use **File view** in the toolbar to choose **Details**, **Small icons**, **Medium
icons**, **Large icons**, or **Flow**. Flow arranges image previews in variable-height
columns, like Pinterest; folders and other files use compact icon cards. JPEG, PNG,
and WebP previews load as you scroll. Selection, marked files, sorting, and file
actions work across views. Single-click to select and double-click to open; use the
arrow keys to move between cards, Space to mark an item, and Enter to open it.
The app remembers the view and sort order on this device and uses them for every
file browser you open afterwards.

On desktop, choose **Open externally** from a writable SIFS file’s selection
menu, or from its document view after saving your edits. Sinomo Agent opens the
file through a live, writable local mount when that mount covers the path.
Otherwise it opens a working copy of the selected version (up to 32 MiB).
For a managed working copy, set `SINOMO_EXTERNAL_EDITOR` to an editor
executable to choose it explicitly. VS Code, VSCodium and Sublime Text CLI
profiles use document waiting. On Windows the registered edit handler can
also supply a process handle. The Open With chooser remains available when
the association does not provide an edit handler. Opening the same active
copy again preserves local edits and adds another tracked open.

Use **External working copy → Working-copy status** to see the last sync result
and local path in Files tasks. **Storage health → External working copies** lists
active copies on this computer, including copies whose original file is no
longer visible. Refresh the sheet to update their status. Closing the Files
tab does not stop syncing.
Local saves can remain pending while offline. If the remote version changes,
Sinomo Agent keeps the local file and stops publication on a version conflict.
**Reveal working copy** opens its containing directory. **Keep a copy and
reload remote** preserves the previous local file beside the working copy and
loads the remote version; reopen or reload it in the external editor as needed.
When all tracked documents or editor processes close, Sinomo Agent checks the final
bytes and removes the synchronized working file. For ordinary launches it
also follows observable child processes. A fast launcher exit, a chooser
handoff without a process handle, or an interrupted monitor keeps the path
available. Close the document and choose **Finish external editing** to
release it manually, or let Sinomo Agent reclaim it on its first run in a later
verified OS boot. Reopening Sinomo Agent during the same boot preserves ambiguous
opens. Offline edits and conflicts remain recoverable until synchronization
succeeds. Preserved conflict copies remain available. Deleting the working
file in the editor does not delete the SIFS object.

Select a Sinomo Agent file or folder to manage its availability. The primary choices
are to inherit the folder default, keep copies available across devices, or
wait for every configured copy before publishing. Replica thresholds, zones,
node constraints, and policy impact stay under **Advanced settings**; every
change still requires a fresh preview before it can be applied.

For a selected file, **History & issues** saves named versions of its content
and lists the versions it keeps. From there you can preview, restore, or save a
version as a new file, add or release names, and review missing-copy records.
For a folder, the same sheet, or **Saved versions** in the folder overview,
lists versions saved from files in that folder, including deleted files that
can be recovered; **Show file** opens a listed file's current location.
Internal commit generations are not saved versions. See
[file content history](file-history.md#use-the-app) for details and the
equivalent commands; automatic retention rules are configured with the CLI.
**Run maintenance and refresh** requests ordinary DFS maintenance; it does not
claim that the client performed a path-scoped repair.

Use **Storage health** for the cluster-wide view. It keeps object/version
counts, pending writes, a bounded missing-copy list, and links to the Cluster
view, mount settings, and reconciliation activity out of the everyday file
list. Disaster-recovery operations such as clearing fenced placement authority
remain explicit operator commands; they are not ordinary Files actions.

On Windows and Linux, **Settings > System > Environment setup** checks the
components for simple-native SIFS workspaces on the computer running the app.
If a prerequisite needs attention at startup, choose **Review setup** to see
the proposed changes, or **Later** to dismiss the prompt for this session.
**Confirm setup** starts the listed actions and Sinomo Agent checks the results.
Git and the Rust compiler have separate, optional setup actions.

Windows uses Client for NFS for an [NFS-backed workspace](../nfs-architecture.md).
Linux checks bubblewrap, `fusermount3`, and `/dev/fuse`. Package setup uses
APT, DNF, or pacman where available. Use **Recheck** after changing device
access, installing tools manually, or completing a requested Windows restart.

On supported desktop platforms, an operator can also mount a subtree through
the host filesystem:

```sh
sinomo dfs mount /path/to/mount-point --root /sinomo
```

The mount command stays attached while mounted. Use `--read-only` when write
access is unnecessary, and choose a narrower SIFS root for everyday use. The
[SIFS reference](../sifs.md) explains the namespace and placement policies;
`sinomo dfs help` lists inspection, pinning, history, attachment, mount, and
repair commands.

On Windows, Cloud Files mounts are supervised by the main daemon and writable
synchronization must be explicit:

```powershell
sinomo dfs mount 'D:\sinomo' --root / --background --sync-local-changes
sinomo dfs mount --status --json
```

The same node-local mapping is available in the graphical app under
**Settings > Storage**. In **Mount settings**, set **Sync root** to the
absolute host directory (for example `D:\sinomo`) and **SIFS root** to the DFS
subtree to project (for example `/`). Enable **Durable writable cloud sync**
for a writable mount. The current supervisor supports one such mapping per
node, and the read-only live mount status appears on the same page.

Open **Sinomo** in File Explorer's navigation pane, or open the configured
sync root directly. In **Details** view, the **Status** column shows Windows'
standard Cloud Files availability and in-sync badges. It also shows **Waiting to upload**,
**Uploading**, **Retrying**, **Conflict**, or **Sync failed** while Sinomo Agent has
matching durable work or attention evidence. A successfully completed item
returns to the normal Windows in-sync status. Explorer reads these properties
from Windows. Browsing a folder or reading online-only content can separately
request directory entries or file bytes from SIFS.

Disable the mount through `sinomo dfs mount --disable` rather than deleting the
projected directory or unregistering it through Windows tools. The supervisor
preserves registration identity, pending local evidence, and the exact provider
needed after restart. The
[Cloud Files architecture](../cloud-files-architecture.md) describes the
Windows data paths and recovery model.

## Android attachments and media

Use Chat's attachment chooser to select images or files in Android's document
picker. The picker grants access to the selected documents; broad storage access
is not required. Sinomo Agent copies selections into private cache before validating
and attaching them. Each selection is limited to 32 files and 128 MiB in total.
Cancelling the picker leaves the draft unchanged.

Enabling the microphone or camera for setup or a call requests the corresponding
Android permission. A denial leaves that feature unavailable and shows an error;
allow access in Android's app settings and retry. Local calls do not enable
cluster device sharing. Camera capture uses the front camera when available and
adjusts frames for display rotation. Android's foreground and privacy controls
still govern capture, including capture requested by another node.

## Voice and Realtime Models

List local microphones, cameras, and speakers:

```sh
sinomo voice devices
sinomo voice help
```

`sinomo voice call` supports provider streams, native devices, recorded media,
optional video frames, and explicit input/output formats. Begin with a bounded
`--call-ms` and confirm the provider's audio format and privacy policy before
enabling native microphone or camera capture.

## Runtime Tests and Usage

The runtime has discoverable, opt-in checks:

```sh
sinomo test list
TEST_ID=your-test-id
sinomo test run "$TEST_ID"
sinomo usage --json
```

Tests marked live can contact providers, consume quota, or require a cluster.
They run live only when requested with the relevant flags.

## Automation

Prefer `--json` where the command advertises it. JSON makes node IDs, operation
IDs, errors, and evidence easier to preserve than parsing display output.

Automation should:

- set `SINOMO_DATA_DIR` explicitly;
- use stable IDs instead of display names;
- retain command version, target, and operation identity with results;
- apply timeouts outside commands that do not expose one;
- treat partial cluster fan-out as a partial result, not success for every
  node;
- avoid permission-changing, membership, and destructive recovery commands
  without an operator checkpoint.

For system health and incident workflows, continue with
[operations](operations.md).

## Publish a static site

With the Google Cloud module active, open **Cloud Resources** from the command
palette to inspect, take offline, restore or delete managed Hosting sites
inside the desktop app. Choose **Agent access…** on a site to let agents manage
it while the desktop is closed. Select the permitted actions, then authorize
Google access. The module node must stay online. Remove access at any time in
the dashboard under **Unattended agent access**. Open **Google Cloud Publications** from
the desktop command palette, review a site and publish it to a Firebase project
you control. To review an agent-generated site directly from SIFS, select its
`.sinomo-site.json` file in Files and run **Review selected site draft**.
[Google Cloud Publications setup and sharing](../../modules/cloud/google-cloud/README.md)
