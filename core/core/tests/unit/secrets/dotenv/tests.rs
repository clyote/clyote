use super::*;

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
fn a_listed_name_is_a_whole_name() {
    assert!(is_listed("ORDERS_KEY,SHOP_KEY", "SHOP_KEY"));
    for name in ["SHOP", "KEY", "ORDERS_KEY,SHOP_KEY", ""] {
        assert!(!is_listed("ORDERS_KEY,SHOP_KEY", name), "{name}");
    }
    assert!(!is_listed("", "SHOP_KEY"));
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
        assert!(!reads(word), "{word}");
    }
    for word in ["", "always", "ALWAYS"] {
        assert!(reads(word), "{word}");
    }
    // A word that is none of them leaves the file unread.
    assert!(!reads("of"));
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

/// The folders and what was taken are state of the whole process, so the check runs in a process
/// of its own.
#[test]
fn a_name_taken_from_a_file_is_said_once_and_a_second_folder_holds_the_rest() {
    let root = std::env::temp_dir().join(format!("clyote-dotenv-taken-{}", std::process::id()));
    let (here, own) = (root.join("here"), root.join("own"));
    std::fs::create_dir_all(&here).unwrap();
    std::fs::create_dir_all(&own).unwrap();
    std::fs::write(here.join(FILE), "TAKEN_FIRST=made-up-one\n").unwrap();
    std::fs::write(
        own.join(FILE),
        "TAKEN_FIRST=made-up-other\nTAKEN_SECOND=made-up-two\n",
    )
    .unwrap();
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "secrets::dotenv::tests::taken_names_child",
            "--ignored",
            "--nocapture",
        ])
        .current_dir(&here)
        .env("CLYOTE_CONFIG_DIR", &own)
        .env_remove(env::DOTENV)
        .env_remove(env::DOTENV_NAMES)
        .output()
        .unwrap();
    std::fs::remove_dir_all(&root).unwrap();
    let said = String::from_utf8_lossy(&output.stdout);
    assert!(output.status.success(), "{said}");
    assert!(said.contains("1 passed"), "the child test did not run");
}

/// Run only by `a_name_taken_from_a_file_is_said_once_and_a_second_folder_holds_the_rest`.
#[test]
#[ignore = "runs in a child process, from a folder with a .env"]
fn taken_names_child() {
    let here = std::env::current_dir().unwrap();
    pin_for_source(&here, true);
    assert_eq!(value("TAKEN_FIRST").as_deref(), Some("made-up-one"));
    assert_eq!(value("TAKEN_SECOND").as_deref(), Some("made-up-two"));
    // Looking is not taking.
    assert!(unsaid().is_empty());
    for _ in 0..2 {
        took("TAKEN_SECOND");
        took("TAKEN_FIRST");
    }
    let said = unsaid();
    let names: Vec<&[String]> = said.iter().map(|(_, names)| names.as_slice()).collect();
    assert_eq!(names.len(), 2, "{said:?}");
    assert!(said.iter().all(|(file, _)| file.ends_with(FILE)));
    took("TAKEN_FIRST");
    assert!(unsaid().is_empty());
}
