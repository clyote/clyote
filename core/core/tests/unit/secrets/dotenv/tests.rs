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
fn a_server_masks_the_names_it_asks_for_and_no_other() {
    let folder = std::env::temp_dir().join(format!("clyote-dotenv-{}", std::process::id()));
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(folder.join(FILE), "ASKED=made-up-one\nOTHER=made-up-two\n").unwrap();
    assert_eq!(values_of(&folder, &["ASKED", "ABSENT"]), ["made-up-one"]);
    std::fs::remove_dir_all(&folder).unwrap();
}
