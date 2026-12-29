//! The line at the end of a command: who is told, when, and what it costs. No network: the answers
//! and the clock are the test's.
use super::*;
use crate::commands::source_pull::FetchFault;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

const NOW: u64 = 2_000_000_000;
const REGISTRY: &str = "https://registry.example.invalid";
const WAIT: Duration = Duration::from_secs(20);

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        let path = std::env::temp_dir().join(format!("clyote-notice-{}", uuid::Uuid::new_v4()));
        std::fs::create_dir_all(&path).unwrap();
        Self(path)
    }

    fn put(&self, relative: &str, text: &str) {
        let path = self.0.join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
    }

    fn cache(&self) -> PathBuf {
        self.0.join("cache/update.json")
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn addresses() -> Addresses {
    Addresses {
        release: "https://releases.example.invalid/latest".to_owned(),
        registry: REGISTRY.to_owned(),
        own_release: false,
        own_registry: false,
    }
}

/// Answers that release `newest` is out, and an empty index; counts the requests.
fn answers(
    newest: &'static str,
    requests: &Arc<AtomicUsize>,
) -> impl Fn(&str, usize, bool) -> Result<Vec<u8>, FetchFault> + Send + Sync + 'static {
    let requests = Arc::clone(requests);
    move |url: &str, _: usize, _: bool| {
        requests.fetch_add(1, Ordering::SeqCst);
        Ok(if url.ends_with("/index.json") {
            br#"{"schema_version":1,"sources":{}}"#.to_vec()
        } else {
            format!(r#"{{"tag_name":"v{newest}"}}"#).into_bytes()
        })
    }
}

/// One command at `now`: the line it ends with.
fn command(folder: &Folder, now: u64, requests: &Arc<AtomicUsize>) -> Option<String> {
    command_saying(folder, now, "999.0.0", 0, requests)
}

fn command_saying(
    folder: &Folder,
    now: u64,
    newest: &'static str,
    sources: usize,
    requests: &Arc<AtomicUsize>,
) -> Option<String> {
    let watch = begin(folder.cache(), addresses(), now, answers(newest, requests))?;
    watch.finish(
        now,
        WAIT,
        "1.0.0",
        Version::parse("1.0.0").unwrap(),
        |index| {
            assert!(index.is_some());
            sources
        },
    )
}

#[test]
fn the_line_says_what_is_newer_and_the_command() {
    let newest = Version::parse("0.1.3");
    assert_eq!(
        line("0.1.2", newest, 0).as_deref(),
        Some("Clyote 0.1.3 is out (this is 0.1.2): clyote list updates")
    );
    assert_eq!(
        line("0.1.2", None, 1).as_deref(),
        Some("1 source of this project has a newer version: clyote list updates")
    );
    assert_eq!(
        line("0.1.2", None, 2).as_deref(),
        Some("2 sources of this project have a newer version: clyote list updates")
    );
    assert_eq!(
        line("0.1.2", newest, 2).as_deref(),
        Some(
            "Clyote 0.1.3 is out (this is 0.1.2) and 2 sources of this project have a newer version: clyote list updates"
        )
    );
    assert_eq!(line("0.1.2", None, 0), None);
}

#[test]
fn it_is_said_once_a_day_after_two_requests() {
    let folder = Folder::new();
    let requests = Arc::default();
    assert_eq!(
        command(&folder, NOW, &requests).as_deref(),
        Some("Clyote 999.0.0 is out (this is 1.0.0): clyote list updates")
    );
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    for later in [1, 60, DAY - 1] {
        assert_eq!(command(&folder, NOW + later, &requests), None, "{later}");
    }
    assert_eq!(requests.load(Ordering::SeqCst), 2);
    assert!(command(&folder, NOW + DAY, &requests).is_some());
    assert_eq!(requests.load(Ordering::SeqCst), 4);
}

#[test]
fn the_sources_of_the_project_are_counted_from_the_index() {
    let folder = Folder::new();
    let requests = Arc::default();
    assert_eq!(
        command_saying(&folder, NOW, "1.0.0", 2, &requests).as_deref(),
        Some("2 sources of this project have a newer version: clyote list updates")
    );
}

#[test]
fn nothing_newer_says_nothing() {
    let folder = Folder::new();
    let requests = Arc::default();
    assert_eq!(command_saying(&folder, NOW, "1.0.0", 0, &requests), None);
    assert_eq!(Cache::read(&folder.cache()).said_at, 0);
}

#[test]
fn a_failure_is_silent_and_is_not_tried_again_that_day() {
    let folder = Folder::new();
    let requests = Arc::new(AtomicUsize::new(0));
    let failing = || {
        let requests = Arc::clone(&requests);
        move |_: &str, _: usize, _: bool| {
            requests.fetch_add(1, Ordering::SeqCst);
            Err(FetchFault::Unreachable)
        }
    };
    let running = Version::parse("1.0.0").unwrap();
    for now in [NOW, NOW + 1] {
        let watch = begin(folder.cache(), addresses(), now, failing()).unwrap();
        assert_eq!(watch.finish(now, WAIT, "1.0.0", running, |_| 0), None);
    }
    assert_eq!(requests.load(Ordering::SeqCst), 2);
}

#[test]
fn a_slow_answer_is_not_waited_for() {
    let folder = Folder::new();
    let slow = |_: &str, _: usize, _: bool| {
        std::thread::sleep(Duration::from_secs(30));
        Err(FetchFault::Unreachable)
    };
    let started = Instant::now();
    let watch = begin(folder.cache(), addresses(), NOW, slow).unwrap();
    let running = Version::parse("1.0.0").unwrap();
    let said = watch.finish(NOW, Duration::from_millis(100), "1.0.0", running, |_| 0);
    assert_eq!(said, None);
    assert!(
        started.elapsed() < Duration::from_secs(15),
        "{:?}",
        started.elapsed()
    );
}

/// With no place to keep the time of the look, it would be asked again at every command.
#[test]
fn nothing_is_asked_when_the_look_cannot_be_kept() {
    let folder = Folder::new();
    folder.put("cache", "a file where the folder would be");
    let requests = Arc::default();
    assert_eq!(command(&folder, NOW, &requests), None);
    assert_eq!(requests.load(Ordering::SeqCst), 0);
}

fn words_of(command: &str) -> Vec<OsString> {
    command.split_whitespace().map(OsString::from).collect()
}

fn told(command: &str, variables: &[(&str, &str)], terminal: bool, image: bool) -> bool {
    let variable = |name: &str| {
        variables
            .iter()
            .find(|(found, _)| *found == name)
            .map(|(_, value)| (*value).to_owned())
    };
    allowed(&words_of(command), variable, terminal, image)
}

#[test]
fn only_a_person_at_a_terminal_is_told() {
    let person = "clyote run orders";
    assert!(told(person, &[], true, false));
    assert!(told("clyote", &[], true, false));
    assert!(!told(person, &[], false, false), "no terminal");
    assert!(!told(person, &[], true, true), "the image");
    for variable in [
        ("CI", "true"),
        ("CLYOTE_NO_UPDATE_CHECK", "1"),
        ("CLYOTE_QUIET", "1"),
        ("CLYOTE_TRANSFORM_QUIET", "1"),
        ("CLYOTE_ENRICH_QUIET", "1"),
    ] {
        assert!(!told(person, &[variable], true, false), "{variable:?}");
    }
    for variable in [("CI", ""), ("CLYOTE_NO_UPDATE_CHECK", "0")] {
        assert!(told(person, &[variable], true, false), "{variable:?}");
    }
    for command in [
        "clyote run orders --json",
        "clyote --json status orders",
        "clyote run orders --quiet",
        "clyote run orders -q",
        "clyote run orders --log-format json",
        "clyote run orders --log-format=json",
        "clyote serve orders",
        "clyote --log-level debug serve orders",
        "clyote mcp --workdir .",
        "clyote list updates",
        "clyote completions bash",
        "clyote ops completions bash",
        "clyote --log-level debug enrich completions bash",
        "clyote transform serve orders",
    ] {
        assert!(!told(command, &[], true, false), "{command}");
    }
    // A word of the command's own argument is not a command, and what follows `--` is not an
    // option of this one.
    assert!(told("clyote run serve", &[], true, false));
    assert!(told("clyote ops x -- --json", &[], true, false));
}

#[test]
fn the_project_is_the_one_the_command_names() {
    let (here, config) = (Folder::new(), Folder::new());
    let of =
        |command: &str, located: bool| project_of(&words_of(command), located, &here.0, &config.0);
    assert_eq!(of("clyote list destinations", false), None);
    config.put("pipelines/a/pipeline.yaml", "");
    assert_eq!(
        of("clyote list destinations", false),
        Some(config.0.clone())
    );
    here.put("pipelines/b/pipeline.yaml", "");
    assert_eq!(of("clyote list destinations", false), Some(here.0.clone()));
    here.put("other/pipelines/c.yaml", "");
    assert_eq!(
        of("clyote list pipelines --dir other", false),
        Some(here.0.join("other"))
    );
    assert_eq!(
        of("clyote validate pipeline other/pipelines/c.yaml", false),
        Some(here.0.join("other"))
    );
    assert_eq!(
        of("clyote run b --config-location gs://bucket/x", false),
        None
    );
    assert_eq!(of("clyote run b", true), None);
}

#[test]
fn the_settings_of_a_folder_turn_it_off() {
    let folder = Folder::new();
    let asks = || silenced(&[folder.0.as_path()]);
    assert!(!asks());
    let head = "api_version: clyote/v1\nkind: settings\n";
    for (lines, off) in [
        ("update_check: false\n", true),
        ("update_check: true\n", false),
        ("log:\n  format: json\n", true),
        ("log:\n  level: warn\n", false),
        ("unknown_key: 1\n", true),
    ] {
        folder.put("settings.yaml", &format!("{head}{lines}"));
        assert_eq!(asks(), off, "{lines}");
    }
}

#[test]
fn the_look_is_kept_in_the_cache_folder_of_the_person() {
    let file = |xdg: Option<&str>, home: Option<&str>| {
        look::cache_file(xdg.map(OsString::from), home.map(OsString::from))
    };
    let root = std::env::temp_dir();
    let (xdg, home) = (root.join("xdg"), root.join("home"));
    assert_eq!(
        file(xdg.to_str(), home.to_str()),
        Some(xdg.join("clyote/update.json"))
    );
    let below = if cfg!(target_os = "macos") {
        "Library/Caches/clyote/update.json"
    } else {
        ".cache/clyote/update.json"
    };
    // A relative folder is not one the variable may name.
    assert_eq!(file(Some("cache"), home.to_str()), Some(home.join(below)));
    assert_eq!(file(None, None), None);
}

/// A mirror may be named with a password in its address: it is not written to the cache.
#[test]
fn the_password_of_a_mirror_is_not_kept() {
    let folder = Folder::new();
    let requests = Arc::new(AtomicUsize::new(0));
    let mirror = || Addresses {
        registry: "https://ana:hunter2@mirror.example.invalid/sources".to_owned(),
        ..addresses()
    };
    let running = Version::parse("1.0.0").unwrap();
    for now in [NOW, NOW + 1] {
        let watch = begin(folder.cache(), mirror(), now, answers("999.0.0", &requests)).unwrap();
        watch.finish(now, WAIT, "1.0.0", running, |_| 0);
    }
    assert_eq!(
        requests.load(Ordering::SeqCst),
        2,
        "once a day all the same"
    );
    let kept = std::fs::read_to_string(folder.cache()).unwrap();
    assert!(!kept.contains("hunter2"), "{kept}");
    assert_eq!(
        Cache::read(&folder.cache()).registry,
        "https://mirror.example.invalid/sources"
    );
}
