use serde_json::json;

use super::*;

fn scratch(name: &str) -> std::path::PathBuf {
    let folder = std::env::temp_dir().join(format!("clyote-reach-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    std::fs::create_dir_all(&folder).unwrap();
    folder
}

/// UX-A 3: a `local` path that cannot be made is named, with the reason.
#[test]
fn a_folder_behind_a_file_is_named() {
    let folder = scratch("file");
    std::fs::write(folder.join("data"), "").unwrap();
    let wanted = folder.join("data/orders");
    assert_eq!(
        destination_reason("local", &json!({"path": wanted}), false),
        Some(format!(
            "{} is a file, not a folder, so {} cannot be made.",
            folder.join("data").display(),
            wanted.display()
        ))
    );
}

#[test]
fn a_folder_that_can_be_made_has_no_reason_and_leaves_nothing() {
    let folder = scratch("fine");
    assert_eq!(folder_reason(&folder.join("a/b")), None);
    assert_eq!(std::fs::read_dir(&folder).unwrap().count(), 0);
}

/// UX-A 3: "Nothing answers at 127.0.0.1:59999".
#[test]
fn a_server_that_is_off_is_named_with_its_port() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let reason = destination_reason(
        "postgres",
        &json!({"host": "127.0.0.1", "port": port}),
        true,
    )
    .unwrap();
    assert_eq!(
        reason,
        format!(
            "Nothing answers at 127.0.0.1:{port}: the connection was refused. Check that the server runs and that the host and port are right."
        )
    );
}

#[test]
fn a_host_name_that_is_not_found_is_said() {
    let reason =
        destination_reason("mysql", &json!({"host": "nothing-here.invalid"}), true).unwrap();
    assert!(
        reason.starts_with(
            "Nothing answers at nothing-here.invalid:3306: the host name was not found."
        ),
        "{reason}"
    );
}

/// UX-A 3: a refused password is said without the password.
#[test]
fn a_server_that_refuses_is_said_without_a_secret_value() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let document = json!({"host": "127.0.0.1", "port": port, "username": "loader",
        "password_secret": "env:PGPASS", "database": "shop"});
    assert_eq!(
        destination_reason("postgres", &document, true).unwrap(),
        format!(
            "PostgreSQL at 127.0.0.1:{port} answers and did not let Clyote in: check the user `loader`, the password in `env:PGPASS` and the database `shop`."
        )
    );
    assert_eq!(destination_reason("postgres", &document, false), None);
    let inline = json!({"host": "127.0.0.1", "port": port, "password_secret": "hunter2"});
    assert!(
        !destination_reason("postgres", &inline, true)
            .unwrap()
            .contains("hunter2")
    );
}

#[cfg(unix)]
#[test]
fn a_folder_of_the_tables_that_cannot_be_written_is_named() {
    use std::os::unix::fs::PermissionsExt;
    let folder = scratch("locked");
    let data = folder.join("data");
    std::fs::create_dir(&data).unwrap();
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o555)).unwrap();
    // A user who may write anywhere has nothing to be told.
    let locked = std::fs::write(data.join("probe"), "").is_err();
    let reason = destination_reason("local", &json!({"path": folder}), false);
    std::fs::set_permissions(&data, std::fs::Permissions::from_mode(0o755)).unwrap();
    if locked {
        assert_eq!(
            reason,
            Some(format!(
                "Cannot write in the folder {}: no permission.",
                data.display()
            ))
        );
    }
}

#[cfg(unix)]
#[test]
fn a_table_folder_of_a_destination_without_a_path_that_cannot_be_written_is_named() {
    use std::os::unix::fs::PermissionsExt;
    let root = scratch("locked-root");
    let store = root.join("control/orders");
    let table = root.join("data/orders/lines");
    let other = root.join("data/other/lines");
    for folder in [&store, &table, &other] {
        std::fs::create_dir_all(folder).unwrap();
    }
    let mode = |folder: &std::path::Path, mode| {
        std::fs::set_permissions(folder, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    let document = json!({"path": store, "data_root": root});
    // The folder of another Pipeline is not its concern.
    mode(&other, 0o555);
    assert_eq!(destination_reason("local", &document, false), None);
    mode(&other, 0o755);

    mode(&table, 0o555);
    // A user who may write anywhere has nothing to be told.
    let locked = std::fs::write(table.join("probe"), "").is_err();
    let reason = destination_reason("local", &document, false);
    let staged = json!({"path": store, "data_root": root, "layout": "staging"});
    let staged = destination_reason("local", &staged, false);
    mode(&table, 0o755);
    // `layout: staging` no longer keeps the tables out of the folder.
    assert_eq!(staged, reason);
    if locked {
        assert_eq!(
            reason,
            Some(format!(
                "Cannot write in the folder {}: no permission.",
                table.display()
            ))
        );
    }

    // A table in the folder of its source is found by its marker.
    std::fs::remove_dir_all(root.join("data/orders")).unwrap();
    let shared = root.join("data/shop/lines");
    std::fs::create_dir_all(&shared).unwrap();
    std::fs::write(shared.join(".owner.json"), r#"{"pipeline_id":"orders"}"#).unwrap();
    mode(&shared, 0o555);
    let reason = destination_reason("local", &document, false);
    mode(&shared, 0o755);
    if locked {
        assert_eq!(
            reason,
            Some(format!(
                "Cannot write in the folder {}: no permission.",
                shared.display()
            ))
        );
    }

    // Before the first run, the folder the tables will be made in.
    let data = root.join("data");
    std::fs::remove_dir_all(&data).unwrap();
    std::fs::create_dir(&data).unwrap();
    mode(&data, 0o555);
    let reason = destination_reason("local", &document, false);
    mode(&data, 0o755);
    if locked {
        assert_eq!(
            reason,
            Some(format!(
                "Cannot write in the folder {}: no permission.",
                data.display()
            ))
        );
    }
}
