use super::*;

fn postgres_at(text: &str) -> PostgresLocation {
    match Location::parse(text).unwrap() {
        Location::Postgres(server) => server,
        other => panic!("{text} read as {other}"),
    }
}

#[test]
fn every_kind_of_location_is_read_and_named() {
    for (text, shown) in [
        ("project", "project"),
        ("./config/dir", "./config/dir"),
        ("gs://bucket", "gs://bucket"),
        ("s3://bucket/team/a/", "s3://bucket/team/a"),
        ("az://container/x", "az://container/x"),
        (
            "postgres://db.internal/clyote",
            "postgres://db.internal:5432/clyote",
        ),
        (
            "postgres://[::1]:5433/clyote?target_schema=ops",
            "postgres://[::1]:5433/clyote?target_schema=ops",
        ),
        (
            "postgres://db/clyote?username=reader&password_secret=env:CONFIG_PASSWORD",
            "postgres://db:5432/clyote",
        ),
    ] {
        assert_eq!(Location::parse(text).unwrap().to_string(), shown, "{text}");
    }
    let server = postgres_at(
        "postgres://db/clyote?username=env%3AWHO&password_secret=env:P&ssl_mode=disable",
    );
    assert_eq!(server.parameters["username"], "env:WHO");
    assert_eq!(server.schema(), DEFAULT_SCHEMA);
}

/// An address with a password, however it is written, is refused and nothing of it is repeated.
#[test]
fn a_password_in_an_address_is_refused_without_being_repeated() {
    for text in [
        "postgres://bob:hunter2@db/clyote",
        "postgres://hunter2@db/clyote",
        "postgresql://bob:hunter2@db/clyote",
        "POSTGRES://bob:hunter2@db/clyote",
        "postgres://db/clyote?password=hunter2",
        "postgres://db/clyote?pass%77ord=hunter2",
        "postgres://db/clyote?PWD=hunter2",
        "postgres://db/clyote?sslpassword=hunter2",
        "postgres://db/clyote?other=1&access_token=hunter2",
        "postgres://db/clyote?secret=hunter2",
        "host=db user=bob password=hunter2",
        "gs://hunter2@bucket",
        "az://container?sig=hunter2",
        "s3://bucket/a?X-Amz-Signature=hunter2",
    ] {
        let refusal = Location::parse(text).unwrap_err();
        assert!(!refusal.contains("hunter2"), "{text}: {refusal}");
        assert!(
            refusal.contains("password") || refusal.contains("parameter"),
            "{text}: {refusal}"
        );
    }
}

#[test]
fn an_address_that_names_no_store_is_refused() {
    for text in [
        "",
        "ftp://host/x",
        "https://host/x",
        "postgresql://db/clyote",
        "postgres:clyote",
        "postgres://db",
        "postgres:///clyote",
        "postgres://db:0/clyote",
        "postgres://db/a/b",
        "postgres://db/clyote?sslmode=disable",
        "postgres://db/clyote?username=a&username=b",
        "gs://",
        "gs://bucket/_clyote/config",
        "s3://bucket/a/../b",
    ] {
        assert!(Location::parse(text).is_err(), "{text}");
    }
}
