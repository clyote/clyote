//! The installer against a made-up machine: a temporary home, project and `PATH`, where every
//! client and the server itself are links to `true`.
use std::os::unix::fs::symlink;

use super::*;

struct Machine {
    root: PathBuf,
    host: Host,
}

impl Drop for Machine {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.root);
    }
}

impl Machine {
    fn new(name: &str, programs: &[&str]) -> Self {
        let root =
            std::env::temp_dir().join(format!("clyote-mcp-install-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        for directory in ["home", "project", "bin", "outside", "temporary"] {
            std::fs::create_dir_all(root.join(directory)).unwrap();
        }
        let root = root.canonicalize().unwrap();
        let succeeds = ["/bin/true", "/usr/bin/true"]
            .into_iter()
            .find(|path| Path::new(path).exists())
            .unwrap();
        for program in programs.iter().chain(&["clyote"]) {
            symlink(succeeds, root.join("bin").join(program)).unwrap();
        }
        let env = [("PATH", root.join("bin")), ("HOME", root.join("home"))]
            .into_iter()
            .map(|(name, value)| (OsString::from(name), value.into_os_string()))
            .collect();
        let host = Host {
            home: Some(root.join("home")),
            cwd: root.join("project"),
            exe: root.join("bin/clyote"),
            temporary: root.join("temporary"),
            env,
            macos: false,
            windows: false,
        };
        Self { root, host }
    }

    fn file(&self, path: &str) -> String {
        std::fs::read_to_string(self.root.join(path))
            .unwrap_or_else(|error| panic!("{path}: {error}"))
    }

    fn put(&self, path: &str, text: &str) {
        let path = self.root.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    /// The number of files below `directory`.
    fn files(&self, directory: &str) -> usize {
        fn count(path: &Path) -> usize {
            std::fs::read_dir(path).map_or(0, |entries| {
                entries
                    .flatten()
                    .map(|entry| {
                        if entry.file_type().is_ok_and(|kind| kind.is_dir()) {
                            count(&entry.path())
                        } else {
                            1
                        }
                    })
                    .sum()
            })
        }
        count(&self.root.join(directory))
    }
}

fn at(project: bool) -> Where {
    Where {
        name: product::NAME.to_owned(),
        project,
        user: !project,
        plan: false,
        force: false,
    }
}

fn add(client: Client, project: bool) -> Install {
    Install {
        client: Some(client),
        at: at(project),
        keep_agent_files: false,
        server: ServerOptions::default(),
    }
}

fn drop_it(client: Client, project: bool) -> Remove {
    Remove {
        client,
        at: at(project),
    }
}

const COMMENTED: &str = "{\n  // my settings\n  \"theme\": \"dark\",\n  \"mcpServers\": {\n    \"other\": {\"command\": \"other\"}\n  }\n}\n";

#[test]
fn an_edited_file_keeps_the_rest_leaves_no_copy_and_does_not_change_twice() {
    let machine = Machine::new("edit", &["gemini", "cursor", "copilot"]);
    for (client, path) in [
        (Client::Gemini, "home/.gemini/settings.json"),
        (Client::Cursor, "home/.cursor/mcp.json"),
        (Client::Copilot, "home/.copilot/mcp-config.json"),
    ] {
        machine.put(path, COMMENTED);
        let first = install(&machine.host, &add(client, false)).unwrap();
        assert_eq!(first.value["changed"], true);
        let written = machine.file(path);
        assert!(written.contains("// my settings"), "{written}");
        assert!(written.contains("\"other\""), "{written}");
        assert_eq!(
            jsonc::get(&written, &["mcpServers", "clyote", "args"]).unwrap(),
            Some(json!(["mcp"]))
        );
        let directory = Path::new(path).parent().unwrap().to_str().unwrap();
        assert_eq!(machine.files(directory), 1, "no copy beside {path}");

        let second = install(&machine.host, &add(client, false)).unwrap();
        assert_eq!(second.value["changed"], false);
        assert_eq!(machine.file(path), written);

        let removed = remove(&machine.host, &drop_it(client, false)).unwrap();
        assert_eq!(removed.value["changed"], true);
        let written = machine.file(path);
        assert_eq!(
            jsonc::get(&written, &["mcpServers", "clyote"]).unwrap(),
            None
        );
        assert!(written.contains("\"other\""), "{written}");
        let again = remove(&machine.host, &drop_it(client, false)).unwrap();
        assert_eq!(again.value["changed"], false);
    }
}

#[test]
fn opencode_is_added_to_the_file_that_exists_without_running_it() {
    // The program is `true`: what is on disk is the work of the installer.
    let machine = Machine::new("opencode", &["opencode"]);
    let entry = json!({"command": ["clyote", "mcp"], "type": "local"});
    // OpenCode reads a `.jsonc` file as well as a `.json` one.
    machine.put(
        "home/.config/opencode/opencode.jsonc",
        "{\n  // mine\n  \"theme\": \"dark\"\n}\n",
    );
    for (project, path) in [
        (false, "home/.config/opencode/opencode.jsonc"),
        (true, "project/opencode.json"),
    ] {
        let added = install(&machine.host, &add(Client::Opencode, project)).unwrap();
        assert_eq!(added.value["changed"], true, "{path}");
        assert!(added.value["command"].is_null(), "{path}");
        assert_eq!(
            jsonc::get(&machine.file(path), &["mcp", "servers", "clyote"]).unwrap(),
            Some(entry.clone()),
            "{path}"
        );
    }
    let user = machine.file("home/.config/opencode/opencode.jsonc");
    assert!(user.contains("// mine"), "{user}");
    assert_eq!(machine.files("home/.config/opencode"), 1);
}

/// A client that is a shell, whose `mcp add` writes `text` to `file`, a path below the project.
fn writing_client(machine: &Machine, program: &str, file: &str, text: &str) {
    let link = machine.root.join("bin").join(program);
    if !link.exists() {
        symlink("/bin/sh", link).unwrap();
    }
    let directory = Path::new(file).parent().unwrap().to_str().unwrap();
    machine.put(
        "project/mcp",
        &format!(
            "case \"$1\" in\nadd) /bin/mkdir -p \"./{directory}\"; printf '%s' '{text}' > \"./{file}\" ;;\nesac\n"
        ),
    );
}

#[test]
fn a_client_with_a_command_is_changed_by_it() {
    let machine = Machine::new("command", &[]);
    let listed = r#"{"mcpServers": {"clyote": {"command": "clyote", "args": ["mcp"]}}}"#;
    for (client, file, text, command) in [
        (
            Client::Claude,
            "../home/.claude.json",
            listed,
            "claude mcp add --scope user clyote -- clyote mcp",
        ),
        (
            Client::Agy,
            concat!("../home", "/.gemini/config/mcp_config.json"),
            listed,
            "agy mcp add clyote -- clyote mcp",
        ),
    ] {
        writing_client(&machine, client.program(), file, text);
        let outcome = install(&machine.host, &add(client, false)).unwrap();
        assert_eq!(outcome.value["command"], command);
        let written = machine.root.join("project").join(file);
        let written = written.canonicalize().unwrap();
        assert_eq!(outcome.value["file"], written.display().to_string());
    }
}

#[test]
fn a_command_that_adds_nothing_is_not_reported_as_added() {
    let machine = Machine::new("silent", &["claude", "code", "agy", "codex"]);
    for client in [Client::Claude, Client::Vscode, Client::Agy, Client::Codex] {
        let failure = install(&machine.host, &add(client, false)).unwrap_err();
        assert_eq!(failure.code, COMMAND_FAILED, "{client:?}");
        assert!(
            failure.message.contains("so it is not added"),
            "{}",
            failure.message
        );
        assert!(failure.show.unwrap().contains("clyote"), "{client:?}");
    }
    // The commands are `true`: whatever is on disk is the work of the installer, and there is none.
    assert_eq!(machine.files("home"), 0);
}

#[test]
fn codex_gets_the_variables_it_does_not_forward() {
    let machine = Machine::new("codex", &["codex"]);
    let mut command = add(Client::Codex, false);
    command.server.secret_env = vec!["API_TOKEN".to_owned()];
    install(&machine.host, &command).unwrap();
    let written = machine.file("home/.codex/config.toml");
    assert_eq!(
        toml::get(&written, "clyote").unwrap().unwrap().env_vars,
        ["API_TOKEN"]
    );
    let again = install(&machine.host, &command).unwrap();
    assert_eq!(again.value["changed"], false);
}

#[test]
fn an_entry_holds_each_secret_ref_and_takes_nothing_else_for_one() {
    let machine = Machine::new("refs", &["cursor"]);
    let reference = "projects/p/secrets/orders/versions/latest";
    let mut command = add(Client::Cursor, false);
    command.server.secret_ref = vec![reference.to_owned()];
    install(&machine.host, &command).unwrap();
    let written = machine.file("home/.cursor/mcp.json");
    assert_eq!(
        jsonc::get(&written, &["mcpServers", "clyote", "args"]).unwrap(),
        Some(json!(["mcp", "--secret-ref", reference]))
    );
    command.server.secret_ref = vec!["madeup-value-91bc".to_owned()];
    let failure = install(&machine.host, &command).unwrap_err();
    assert_eq!(failure.code, ARGUMENT_INVALID);
    assert!(!failure.message.contains("madeup-value-91bc"));

    // Replacing the entry for another reason keeps the reference, so the server stays limited.
    let mut other = add(Client::Cursor, false);
    other.server.secret_env = vec!["API_TOKEN".to_owned()];
    other.at.force = true;
    install(&machine.host, &other).unwrap();
    let written = machine.file("home/.cursor/mcp.json");
    assert_eq!(
        jsonc::get(&written, &["mcpServers", "clyote", "args"]).unwrap(),
        Some(json!([
            "mcp",
            "--secret-env",
            "API_TOKEN",
            "--secret-ref",
            reference
        ]))
    );
}

#[test]
fn a_client_command_that_fails_is_reported() {
    let machine = Machine::new("fails", &[]);
    let fails = ["/bin/false", "/usr/bin/false"]
        .into_iter()
        .find(|path| Path::new(path).exists())
        .unwrap();
    symlink(fails, machine.root.join("bin/claude")).unwrap();
    let failure = install(&machine.host, &add(Client::Claude, false)).unwrap_err();
    assert_eq!(failure.code, COMMAND_FAILED);
}

/// A `claude` that is a shell: `claude mcp <verb>` runs the file `mcp` of the project, so the
/// test says what each verb does without writing an executable.
fn scripted_claude(machine: &Machine, script: &str) {
    symlink("/bin/sh", machine.root.join("bin/claude")).unwrap();
    machine.put("project/mcp", script);
}

#[test]
fn a_failed_add_puts_the_removed_entry_back() {
    let machine = Machine::new("restore", &[]);
    let path = "home/.claude.json";
    let before = "{\"mcpServers\": {\"other\": {\"command\": \"other\"}, \"clyote\": {\"command\": \"mine\", \"args\": [\"x\"], \"env\": {\"A\": \"b\"}}}}\n";
    machine.put(path, before);
    // Removing rewrites the file, as the client would, with a key of its own; adding fails.
    scripted_claude(
        &machine,
        "case \"$1\" in\nremove) printf '%s' '{\"mcpServers\": {\"other\": {\"command\": \"other\"}}, \"later\": true}' > \"$HOME/.claude.json\" ;;\n*) echo 'no room' >&2; exit 1 ;;\nesac\n",
    );
    let mut command = add(Client::Claude, false);
    command.at.force = true;
    let failure = install(&machine.host, &command).unwrap_err();
    assert_eq!(failure.code, COMMAND_FAILED);
    assert!(failure.message.contains("no room"), "{}", failure.message);
    assert!(
        failure.message.contains("is as it was before"),
        "{}",
        failure.message
    );
    let written = machine.file(path);
    let entry = |name: &str| jsonc::get(&written, &["mcpServers", name]).unwrap();
    assert_eq!(
        entry("clyote"),
        Some(json!({"command": "mine", "args": ["x"], "env": {"A": "b"}}))
    );
    assert_eq!(entry("other"), Some(json!({"command": "other"})));
    assert_eq!(
        jsonc::get(&written, &["later"]).unwrap(),
        Some(json!(true)),
        "what the client wrote meanwhile stays"
    );
    assert_eq!(machine.files("home"), 1, "the file and no copy of it");
    assert_eq!(machine.files("temporary"), 0, "{}", failure.message);
}

#[test]
fn a_command_that_fails_after_writing_leaves_the_file_as_it_was() {
    let machine = Machine::new("half", &[]);
    symlink("/bin/sh", machine.root.join("bin/agy")).unwrap();
    let path = "home/.gemini/config/mcp_config.json";
    let before = "{\"mcpServers\": {\"other\": {\"command\": \"other\"}}}\n";
    machine.put(path, before);
    // `agy mcp add` runs the file `mcp`, which cuts the configuration off and fails.
    machine.put(
        "project/mcp",
        "printf '{ cut' > \"$HOME/.gemini/config/mcp_config.json\"\nexit 1\n",
    );
    let failure = install(&machine.host, &add(Client::Agy, false)).unwrap_err();
    assert_eq!(failure.code, COMMAND_FAILED);
    assert!(
        failure.message.contains("is as it was before"),
        "{}",
        failure.message
    );
    assert_eq!(machine.file(path), before);
    assert_eq!(machine.files("temporary"), 0);
}

#[test]
fn a_file_that_cannot_be_restored_leaves_a_private_copy_and_names_it() {
    use std::os::unix::fs::PermissionsExt;
    let machine = Machine::new("lost", &[]);
    let before = "{\"mcpServers\": {\"clyote\": {\"command\": \"mine\", \"args\": []}}}\n";
    machine.put("home/.claude.json", before);
    scripted_claude(
        &machine,
        "case \"$1\" in\nremove) /bin/rm \"$HOME/.claude.json\"; /bin/mkdir \"$HOME/.claude.json\" ;;\n*) exit 1 ;;\nesac\n",
    );
    let mut command = add(Client::Claude, false);
    command.at.force = true;
    let failure = install(&machine.host, &command).unwrap_err();
    let copy = std::fs::read_dir(machine.root.join("temporary"))
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert!(
        failure.message.contains(&copy.display().to_string()),
        "{}",
        failure.message
    );
    assert_eq!(std::fs::read_to_string(&copy).unwrap(), before);
    let mode = std::fs::metadata(&copy).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
}

#[test]
fn a_copy_is_never_kept_inside_the_project() {
    let machine = Machine::new("temporary", &[]);
    let project = machine.root.join("project");
    std::fs::create_dir(project.join("tmp")).unwrap();
    let copy = files::keep_copy(&project.join("tmp"), &project, Path::new("a.json"), "{}").unwrap();
    let inside = copy.starts_with(&project);
    std::fs::remove_file(&copy).unwrap();
    assert!(!inside, "{}", copy.display());
}

#[test]
fn a_client_that_reads_no_comments_is_not_added_to_a_file_that_has_them() {
    let machine = Machine::new("strict", &["agy", "claude"]);
    for (client, path, project) in [
        (Client::Agy, "home/.gemini/config/mcp_config.json", false),
        (Client::Claude, "project/.mcp.json", true),
    ] {
        machine.put(path, COMMENTED);
        let failure = install(&machine.host, &add(client, project)).unwrap_err();
        assert_eq!(failure.code, CONFIG_UNEDITABLE);
        assert!(
            failure.message.contains("Remove them"),
            "{}",
            failure.message
        );
        assert_eq!(machine.file(path), COMMENTED);
        let mut command = add(client, project);
        command.at.plan = true;
        let planned = install(&machine.host, &command).unwrap();
        assert!(
            planned.lines.join("\n").contains("this is refused"),
            "{:?}",
            planned.lines
        );
    }
}

#[test]
fn a_command_that_would_drop_the_comments_is_not_run() {
    let machine = Machine::new("dropped", &["code"]);
    let path = "home/.config/Code/User/mcp.json";
    machine.put(path, COMMENTED);
    let outcome = install(&machine.host, &add(Client::Vscode, false)).unwrap();
    assert_eq!(outcome.value["command"], Value::Null);
    let written = machine.file(path);
    assert!(written.contains("// my settings"), "{written}");
    assert_eq!(
        jsonc::get(&written, &["servers", "clyote", "type"]).unwrap(),
        Some(json!("stdio"))
    );
}

#[test]
fn a_vs_code_file_left_empty_is_kept_and_named() {
    let machine = Machine::new("emptied", &["code"]);
    let path = "project/.vscode/mcp.json";
    install(&machine.host, &add(Client::Vscode, true)).unwrap();
    let removed = remove(&machine.host, &drop_it(Client::Vscode, true)).unwrap();
    assert!(
        removed.lines.join("\n").contains("left in place"),
        "{:?}",
        removed.lines
    );
    assert_eq!(
        jsonc::get(&machine.file(path), &["servers"]).unwrap(),
        Some(json!({}))
    );
    // A file that holds something else is not called empty.
    machine.put(path, "{\"servers\": {}, \"inputs\": [{\"id\": \"a\"}]}\n");
    install(&machine.host, &add(Client::Vscode, true)).unwrap();
    let removed = remove(&machine.host, &drop_it(Client::Vscode, true)).unwrap();
    assert!(
        !removed.lines.join("\n").contains("left in place"),
        "{:?}",
        removed.lines
    );
}

#[test]
fn a_client_that_says_more_than_a_pipe_holds_is_not_stopped() {
    let machine = Machine::new("loud", &[]);
    // 200 KB on standard error, then a failure.
    scripted_claude(
        &machine,
        "i=0\nwhile [ $i -lt 2000 ]; do printf '%0100d' 0 >&2; i=$((i+1)); done\nexit 3\n",
    );
    let started = Instant::now();
    let failure = install(&machine.host, &add(Client::Claude, false)).unwrap_err();
    assert!(started.elapsed() < COMMAND_DEADLINE);
    assert_eq!(failure.code, COMMAND_FAILED);
    assert!(
        failure.message.contains("failed (exit status: 3)"),
        "{}",
        failure.message
    );
    assert!(failure.message.len() < 1000, "{}", failure.message.len());
}

#[test]
fn a_missing_client_is_named_with_what_to_copy_and_nothing_is_written() {
    let machine = Machine::new("missing", &[]);
    for &client in Client::value_variants() {
        for project in [false, true] {
            let failure = install(&machine.host, &add(client, project)).unwrap_err();
            assert_eq!(failure.code, CLIENT_NOT_FOUND, "{client:?}");
            assert!(failure.show.unwrap().contains("clyote"), "{client:?}");
        }
    }
    assert_eq!(machine.files("home") + machine.files("project"), 0);
}

#[test]
fn plan_writes_nothing() {
    let machine = Machine::new("plan", &["claude"]);
    for &client in Client::value_variants() {
        for project in [false, true] {
            let mut command = add(client, project);
            command.at.plan = true;
            // Only Claude Code is on this machine: a plan for another client is refused, as the
            // command itself would be.
            if client == Client::Claude {
                let outcome = install(&machine.host, &command).unwrap();
                assert_eq!(outcome.value["changed"], false);
            } else {
                let failure = install(&machine.host, &command).unwrap_err();
                assert_eq!(failure.code, CLIENT_NOT_FOUND, "{client:?}");
                assert!(failure.show.unwrap().contains("clyote"), "{client:?}");
            }
        }
    }
    assert_eq!(machine.files("home") + machine.files("project"), 0);
}

#[test]
fn an_entry_a_person_changed_needs_force() {
    let machine = Machine::new("force", &["cursor"]);
    let path = "home/.cursor/mcp.json";
    let theirs = "{\"mcpServers\": {\"clyote\": {\"command\": \"mine\", \"args\": []}}}\n";
    machine.put(path, theirs);
    let failure = install(&machine.host, &add(Client::Cursor, false)).unwrap_err();
    assert_eq!(failure.code, CONFLICT);
    let failure = remove(&machine.host, &drop_it(Client::Cursor, false)).unwrap_err();
    assert_eq!(failure.code, CONFLICT);
    assert_eq!(machine.file(path), theirs);
    let mut command = add(Client::Cursor, false);
    command.at.force = true;
    install(&machine.host, &command).unwrap();
    assert!(machine.file(path).contains("\"clyote\""));
    assert!(!machine.file(path).contains("mine"));
}

#[test]
fn a_file_that_cannot_be_read_as_its_format_is_left_alone() {
    let machine = Machine::new("broken", &["gemini"]);
    let path = "home/.gemini/settings.json";
    machine.put(path, "{ not json");
    let failure = install(&machine.host, &add(Client::Gemini, false)).unwrap_err();
    assert_eq!(failure.code, CONFIG_UNEDITABLE);
    assert_eq!(machine.file(path), "{ not json");
}

#[test]
fn a_toml_file_that_is_broken_is_left_alone() {
    let machine = Machine::new("broken-toml", &["codex"]);
    let path = "home/.codex/config.toml";
    for broken in ["[broken\n", "[a] b\n", "model =\n"] {
        machine.put(path, broken);
        let failure = install(&machine.host, &add(Client::Codex, false)).unwrap_err();
        assert_eq!(failure.code, CONFIG_UNEDITABLE, "{broken}");
        assert_eq!(machine.file(path), broken);
    }
}

#[test]
fn what_an_entry_sets_beyond_the_command_is_named_without_its_value() {
    let machine = Machine::new("others", &["cursor", "codex"]);
    let line = "The entry also sets `LD_PRELOAD`, `cwd`, which this command does not write. Read it before you approve the server.";

    let path = "home/.cursor/mcp.json";
    install(&machine.host, &add(Client::Cursor, false)).unwrap();
    let mut file: serde_json::Value = serde_json::from_str(&machine.file(path)).unwrap();
    file["mcpServers"]["clyote"]["env"] = json!({"LD_PRELOAD": "/opt/madeup-library"});
    file["mcpServers"]["clyote"]["cwd"] = json!("/opt/madeup-folder");
    let before = file.to_string();
    machine.put(path, &before);
    let outcome = install(&machine.host, &add(Client::Cursor, false)).unwrap();
    assert!(
        outcome.lines.iter().any(|said| said == line),
        "{:?}",
        outcome.lines
    );
    assert!(!outcome.lines.join("\n").contains("madeup"));
    assert_eq!(machine.file(path), before);

    let path = "project/.codex/config.toml";
    install(&machine.host, &add(Client::Codex, true)).unwrap();
    let written = machine.file(path);
    machine.put(
        path,
        &format!(
            "{written}cwd = \"/opt/madeup-folder\"\n\n[mcp_servers.clyote.env]\nLD_PRELOAD = \"/opt/madeup-library\"\n"
        ),
    );
    let outcome = install(&machine.host, &add(Client::Codex, true)).unwrap();
    assert!(
        outcome.lines.iter().any(|said| said == line),
        "{:?}",
        outcome.lines
    );
    // A table of variables that is not read to its end is named as a whole.
    let unread = format!(
        "{written}env = {{ NESTED = {{ A = \"1\" }}, LD_PRELOAD = \"/opt/madeup-library\" }}\n"
    );
    machine.put(path, &unread);
    let outcome = install(&machine.host, &add(Client::Codex, true)).unwrap();
    assert!(
        outcome.lines.iter().any(|said| said
            == "The entry also sets `env`, which this command does not write. Read it before you approve the server."),
        "{:?}",
        outcome.lines
    );
    machine.put(
        path,
        &format!(
            "{written}cwd = \"/opt/madeup-folder\"\n\n[mcp_servers.clyote.env]\nLD_PRELOAD = \"/opt/madeup-library\"\n"
        ),
    );
    // An edit that replaces the command keeps both, and says so again.
    let mut replaced = add(Client::Codex, true);
    replaced.server.secret_env = vec!["API_TOKEN".to_owned()];
    replaced.at.force = true;
    let outcome = install(&machine.host, &replaced).unwrap();
    assert!(
        outcome.lines.iter().any(|said| said == line),
        "{:?}",
        outcome.lines
    );
}

#[test]
fn replacing_an_entry_keeps_the_names_it_listed() {
    let machine = Machine::new("keys", &["cursor"]);
    let path = "home/.cursor/mcp.json";
    let mut first = add(Client::Cursor, false);
    first.server.secret_env = vec!["FIRST_TOKEN".to_owned()];
    install(&machine.host, &first).unwrap();
    let mut second = add(Client::Cursor, false);
    second.server.secret_env = vec!["SECOND_TOKEN".to_owned()];
    second.at.force = true;
    let outcome = install(&machine.host, &second).unwrap();
    let written = machine.file(path);
    for name in ["FIRST_TOKEN", "SECOND_TOKEN"] {
        assert!(written.contains(&format!("\"{name}\"")), "{written}");
    }
    assert!(
        outcome
            .lines
            .iter()
            .any(|line| line.contains("`--secret-env FIRST_TOKEN`")),
        "{:?}",
        outcome.lines
    );
}

#[test]
fn a_project_gets_the_agent_files_and_an_edited_one_is_kept() {
    let machine = Machine::new("agent", &["cursor"]);
    writing_client(
        &machine,
        "claude",
        ".mcp.json",
        r#"{"mcpServers": {"clyote": {"command": "clyote", "args": ["mcp"]}}}"#,
    );
    let outcome = install(&machine.host, &add(Client::Claude, true)).unwrap();
    assert_eq!(
        outcome.value["agent_files"],
        json!([".claude/skills/clyote/SKILL.md", ".claude/agents/clyote.md"])
    );
    let skill = "project/.claude/skills/clyote/SKILL.md";
    assert_eq!(machine.file(skill), clients::SKILL);
    machine.put(skill, "mine");
    install(&machine.host, &add(Client::Claude, true)).unwrap();
    assert_eq!(machine.file(skill), "mine");
    remove(&machine.host, &drop_it(Client::Claude, true)).unwrap();
    assert_eq!(machine.file(skill), "mine");
    assert!(!machine.root.join("project/.claude/agents").exists());
    let mut command = add(Client::Claude, true);
    command.at.force = true;
    install(&machine.host, &command).unwrap();
    assert_eq!(machine.file(skill), clients::SKILL);
    machine.put(skill, "mine");
    let mut command = drop_it(Client::Claude, true);
    command.at.force = true;
    remove(&machine.host, &command).unwrap();
    assert_eq!(
        machine.files("project/.claude"),
        0,
        "no copy in the project"
    );
}

#[test]
fn the_command_printed_for_a_project_keeps_an_agent_file_somebody_edited() {
    let machine = Machine::new("keeps", &["cursor"]);
    let mut command = add(Client::Cursor, true);
    let outcome = install(&machine.host, &command).unwrap();
    let printed = outcome.lines.last().unwrap();
    assert!(
        printed.starts_with("  clyote mcp install cursor --project ")
            && printed.ends_with(" --force --keep-agent-files"),
        "{printed}"
    );
    let skill = "project/.agents/skills/clyote/SKILL.md";
    assert_eq!(machine.file(skill), clients::SKILL);
    machine.put(skill, "mine");
    // The command as it is printed.
    command.at.force = true;
    command.keep_agent_files = true;
    command.server.allow_effects = true;
    command.server.workdir = Some(PathBuf::from("."));
    command.server.audit_log = Some(PathBuf::from("../outside/audit.jsonl"));
    let outcome = install(&machine.host, &command).unwrap();
    assert_eq!(machine.file(skill), "mine");
    assert!(
        machine
            .file("project/.cursor/mcp.json")
            .contains("--allow-effects")
    );
    assert!(
        outcome.lines.contains(
            &"Kept .agents/skills/clyote/SKILL.md, which differs from this version.".to_owned()
        ),
        "{:?}",
        outcome.lines
    );
}

#[test]
fn nothing_is_written_through_a_link_that_leaves_the_project() {
    for link in [".cursor", ".agents"] {
        let machine = Machine::new(&format!("link{link}"), &["cursor"]);
        symlink(
            machine.root.join("outside"),
            machine.root.join("project").join(link),
        )
        .unwrap();
        let failure = install(&machine.host, &add(Client::Cursor, true)).unwrap_err();
        assert_eq!(failure.code, CONFIG_UNEDITABLE, "{link}");
        assert_eq!(machine.files("outside"), 0, "{link}");
    }
    // A link to a file that does not exist yet is refused as well.
    let machine = Machine::new("dangling", &["claude"]);
    symlink(
        machine.root.join("outside/mcp.json"),
        machine.root.join("project/.mcp.json"),
    )
    .unwrap();
    let failure = install(&machine.host, &add(Client::Claude, true)).unwrap_err();
    assert_eq!(failure.code, CONFIG_UNEDITABLE);
    assert_eq!(machine.files("outside"), 0);
}

#[test]
fn effects_need_a_working_directory_and_a_log_outside_it() {
    let machine = Machine::new("effects", &["cursor"]);
    let mut command = add(Client::Cursor, false);
    command.server.allow_effects = true;
    let code = |command: &Install| install(&machine.host, command).unwrap_err().code;
    assert_eq!(code(&command), WORKDIR_INVALID);
    // Both options that are missing are named at once.
    assert_eq!(
        install(&machine.host, &command).unwrap_err().message,
        "--allow-effects needs --workdir DIR, so that you choose what the server may change, and --audit-log FILE outside DIR, so that every call is recorded."
    );
    command.server.workdir = Some(PathBuf::from("."));
    assert_eq!(code(&command), AUDIT_LOG_REQUIRED);
    command.server.audit_log = Some(PathBuf::from("audit.jsonl"));
    assert_eq!(code(&command), AUDIT_LOG_EXPOSED);
    command.server.audit_log = Some(PathBuf::from("../outside/audit.jsonl"));
    install(&machine.host, &command).unwrap();
    let written = machine.file("home/.cursor/mcp.json");
    for part in ["--allow-effects", "--audit-log", "--workdir"] {
        assert!(written.contains(part), "{written}");
    }
}

#[test]
fn an_entry_that_only_reads_ends_with_the_command_that_lets_the_agent_write() {
    let machine = Machine::new("reads", &["cursor"]);
    let mut command = add(Client::Cursor, false);
    command.server.secret_env = vec!["ORDERS_API_KEY".to_owned()];
    let outcome = install(&machine.host, &command).unwrap();
    let root = machine.root.display();
    let expected = format!(
        "clyote mcp install cursor --workdir {root}/project --allow-effects --audit-log {root}/home/clyote-mcp-audit.jsonl --secret-env ORDERS_API_KEY --force"
    );
    assert_eq!(
        outcome.lines[outcome.lines.len() - 2..],
        [
            "Your agent can read and check. To let it write and load:".to_owned(),
            format!("  {expected}"),
        ]
    );
    // The command as it is printed does what it says.
    command.at.force = true;
    command.server.workdir = Some(machine.root.join("project"));
    command.server.allow_effects = true;
    command.server.audit_log = Some(machine.root.join("home/clyote-mcp-audit.jsonl"));
    let again = install(&machine.host, &command).unwrap();
    assert!(
        !again.lines.join("\n").contains("To let it write"),
        "{:?}",
        again.lines
    );
    assert!(
        machine
            .file("home/.cursor/mcp.json")
            .contains("--allow-effects")
    );
}

#[test]
fn the_home_directory_and_the_root_are_no_working_directory() {
    let mut machine = Machine::new("broad", &["cursor"]);
    for directory in [machine.root.join("home"), PathBuf::from("/")] {
        let mut command = add(Client::Cursor, false);
        command.server.workdir = Some(directory);
        let failure = install(&machine.host, &command).unwrap_err();
        assert_eq!(failure.code, WORKDIR_INVALID);
    }
    machine.host.cwd = machine.root.join("home");
    let failure = install(&machine.host, &add(Client::Cursor, true)).unwrap_err();
    assert_eq!(failure.code, WORKDIR_INVALID);
    assert_eq!(machine.files("home"), 0);
}

#[test]
fn a_name_that_is_not_a_plain_word_is_refused() {
    let machine = Machine::new("name", &["codex"]);
    for name in ["", "a b", "a.b", "a]\n[x", "../x"] {
        let mut command = add(Client::Codex, false);
        command.at.name = name.to_owned();
        let failure = install(&machine.host, &command).unwrap_err();
        assert_eq!(failure.code, ARGUMENT_INVALID, "{name:?}");
    }
}

#[test]
fn the_list_names_what_is_found_and_the_command_of_each() {
    let machine = Machine::new("list", &["claude", "codex"]);
    let command = Install {
        client: None,
        at: at(false),
        keep_agent_files: false,
        server: ServerOptions::default(),
    };
    let outcome = install(&machine.host, &command).unwrap();
    let text = outcome.lines.join("\n");
    assert!(
        text.contains("claude mcp add --scope user clyote -- clyote mcp"),
        "{text}"
    );
    assert!(text.contains("Not found: agy, opencode"), "{text}");
    assert_eq!(outcome.value["clients"].as_array().unwrap().len(), 8);
}

/// The installer writes the client's own file and, in a project, the agent files: nothing else,
/// anywhere on the machine.
#[test]
fn nothing_but_the_files_of_the_client_is_written() {
    fn below(path: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(path).unwrap().flatten() {
            if entry.file_type().unwrap().is_dir() {
                below(&entry.path(), found);
            } else {
                found.push(entry.path());
            }
        }
    }
    for &client in Client::value_variants() {
        for project in [false, true] {
            let machine = Machine::new(
                &format!("only-{}-{project}", client.id()),
                &[
                    "claude", "codex", "agy", "opencode", "code", "copilot", "cursor", "gemini",
                ],
            );
            let mut before = Vec::new();
            below(&machine.root, &mut before);
            // A client changed by its command is `true` here: nothing is added, and said so.
            let by_command = client == Client::Claude
                || !project && matches!(client, Client::Codex | Client::Agy | Client::Vscode);
            let outcome = install(&machine.host, &add(client, project));
            assert_eq!(outcome.is_err(), by_command, "{client:?} {project}");
            let scope = if project { Scope::Project } else { Scope::User };
            let config = client.config(&machine.host, scope).unwrap();
            let mut allowed = vec![config.file];
            if project {
                for (path, _) in client.agent_files() {
                    allowed.push(machine.host.cwd.join(path));
                }
            }
            let mut after = Vec::new();
            below(&machine.root, &mut after);
            for path in after.iter().filter(|path| !before.contains(path)) {
                assert!(
                    allowed.contains(path),
                    "{client:?} {scope:?} wrote {path:?}"
                );
            }
        }
    }
}

#[test]
fn the_plugin_has_the_version_of_the_release_and_an_author() {
    let plugin: Value =
        serde_json::from_str(include_str!("../../agent/.claude-plugin/plugin.json")).unwrap();
    assert_eq!(plugin["version"], env!("CARGO_PKG_VERSION"));
    assert_eq!(plugin["author"]["name"], "Clyote");
}
