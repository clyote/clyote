use super::*;
use serde_json::json;

#[test]
fn lines_are_names_and_values_with_quotes_and_comments() {
    let (values, bad) = parse(
        "\u{feff}# keys of the shop\n\nPLAIN=made-up-value\nSPACED = two words  # why\n\
         DOUBLE=\"kept # as is\" # why\nSINGLE='$NOT_EXPANDED'\nHASH=a#b\nEMPTY=\nPLAIN=later\r\n",
    );
    assert!(bad.is_empty(), "{bad:?}");
    let read: Vec<(&str, &str)> = values
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    assert_eq!(
        read,
        [
            ("DOUBLE", "kept # as is"),
            ("EMPTY", ""),
            ("HASH", "a#b"),
            ("PLAIN", "later"),
            ("SINGLE", "$NOT_EXPANDED"),
            ("SPACED", "two words"),
        ]
    );
}

#[test]
fn a_bad_line_is_known_by_its_number() {
    let (values, bad) =
        parse("no equals sign\n1NAME=x\nOPEN=\"made-up\nAFTER='a' b\nexport NAME=x\nGOOD=kept\n");
    assert_eq!(bad, [1, 2, 3, 4, 5]);
    assert_eq!(values.len(), 1);
}

#[test]
fn only_state_on_this_machine_reads_the_file_unasked() {
    for connector in ["", "local", "devnull"] {
        assert!(state_is_local(connector, None), "{connector}");
    }
    for connector in ["bigquery", "gcs", "s3", "postgres", "snowflake", "pubsub"] {
        assert!(!state_is_local(connector, None), "{connector}");
    }
    assert!(state_is_local("pubsub", Some(&json!({"type": "local"}))));
    assert!(!state_is_local("pubsub", Some(&json!({"type": "gcs"}))));
}

#[test]
fn a_listed_name_is_a_whole_name() {
    assert!(is_listed("ORDERS_KEY,SHOP_KEY", "SHOP_KEY"));
    for name in ["SHOP", "KEY", "ORDERS_KEY,SHOP_KEY", ""] {
        assert!(!is_listed("ORDERS_KEY,SHOP_KEY", name), "{name}");
    }
    assert!(!is_listed("", "SHOP_KEY"));
}

#[test]
fn a_secret_that_is_in_the_unread_file_is_said_with_the_command_that_reads_it() {
    assert_eq!(
        said_unread(&["PGPASS"], Some("pg")),
        "PGPASS is in `.env`, which is not read for this destination. Run: clyote run pg --dotenv"
    );
    assert_eq!(
        said_unread(&["PGPASS", "PGUSER"], None),
        "PGPASS and PGUSER are in `.env`, which is not read for this destination. Run the command \
         again with --dotenv"
    );
    assert_eq!(called(Path::new("/x/pipelines/pg/pipeline.yaml")), "pg");
    assert_eq!(called(Path::new("jobs/pg.yaml")), "jobs/pg.yaml");
}

#[test]
fn over_mcp_the_advice_is_about_the_entry_of_the_server() {
    let text = unread_here("it", true);
    assert!(!text.contains("--dotenv"), "{text}");
    assert!(text.contains("`--secret-env NAME`"), "{text}");
    assert!(text.contains("`--pass-env CLYOTE_DOTENV`"), "{text}");
    assert!(unread_here("it", false).contains("pass `--dotenv`"));
}

#[test]
fn a_server_masks_the_names_it_asks_for_and_no_other() {
    let folder = std::env::temp_dir().join(format!("clyote-dotenv-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join(FILE), "ASKED=made-up-one\nOTHER=made-up-two\n").unwrap();
    assert_eq!(values_of(&folder, &["ASKED", "ABSENT"]), ["made-up-one"]);
    std::fs::remove_dir_all(&folder).unwrap();
}

#[test]
fn the_setting_takes_the_usual_spellings_of_off_in_any_letter_case() {
    for word in ["off", "OFF", "Off", "0", "false", "no", "never", " off "] {
        assert_eq!(setting_of(word), Some(false), "{word}");
    }
    assert_eq!(setting_of("always"), Some(true));
    assert_eq!(setting_of("ALWAYS"), Some(true));
    assert_eq!(setting_of(""), None);
    // A word that is none of them leaves the file unread.
    assert_eq!(setting_of("of"), Some(false));
}

#[test]
fn only_a_regular_file_of_text_is_read() {
    let folder = std::env::temp_dir().join(format!("clyote-dotenv-kinds-{}", std::process::id()));
    std::fs::create_dir_all(folder.join("directory")).unwrap();
    assert_eq!(text_of(&folder.join("absent")), None);
    assert_eq!(
        text_of(&folder.join("directory")),
        Some(Err(Unread::NotAFile))
    );
    std::fs::write(folder.join("bytes"), [0xff, 0xfe]).unwrap();
    assert_eq!(text_of(&folder.join("bytes")), Some(Err(Unread::NotText)));
    // A pipe with no writer: opening it would wait for ever.
    #[cfg(unix)]
    {
        let pipe = folder.join("pipe");
        let made = std::process::Command::new("mkfifo").arg(&pipe).status();
        if made.is_ok_and(|status| status.success()) {
            assert_eq!(text_of(&pipe), Some(Err(Unread::NotAFile)));
        }
    }
    std::fs::remove_dir_all(&folder).unwrap();
}

/// A line of the file answers an `env:` reference and is no setting of Clyote, so a project cannot
/// name a host for the login of this machine. The folder of the file is state of the whole
/// process, so the check runs in a process of its own.
#[test]
fn a_line_of_the_file_names_no_host_for_the_login_of_this_machine() {
    let folder =
        std::env::temp_dir().join(format!("clyote-dotenv-identity-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join(FILE), "CLYOTE_IDENTITY_HOSTS=gateway.example\n").unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "secrets::dotenv::tests::identity_hosts_child",
            "--ignored",
            "--nocapture",
        ])
        .current_dir(&folder)
        .env_remove(env::IDENTITY_HOSTS)
        .env_remove(env::DOTENV)
        .env_remove(env::DOTENV_NAMES)
        .output()
        .unwrap();
    std::fs::remove_dir_all(&folder).unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{said}");
    assert!(said.contains("1 passed"), "the child test did not run");
}

/// Run only by `a_line_of_the_file_names_no_host_for_the_login_of_this_machine`, from a folder
/// whose `.env` names a host.
#[test]
#[ignore = "runs in a child process, from a folder with a .env"]
fn identity_hosts_child() {
    pin(&std::env::current_dir().unwrap());
    // The file is read: a reference finds its line.
    assert_eq!(
        value(env::IDENTITY_HOSTS).as_deref(),
        Some("gateway.example")
    );
    let checked = crate::destinations::check_identity_host(
        crate::destinations::Identity {
            name: "Example",
            domains: &["login.example"],
        },
        "https://gateway.example/v1",
        None,
        "a token of your own",
    );
    assert!(checked.is_err());
}
