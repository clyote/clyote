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
        "s3://bucket/a%3fX-Amz-Signature=hunter2",
        "s3://bucket/a%253FX-Amz-Signature=hunter2",
        "postgres://db/clyote?username=me&password_secret=hunter2",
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

/// Whether a command may print `text`.
fn repeated(text: &str) -> bool {
    Location::parse(text).is_ok_and(|location| location.can_be_repeated())
}

#[test]
fn an_address_that_can_hold_a_credential_is_not_repeated() {
    for text in [
        // Refused when it is read.
        "postgres://me:hunter2@db/clyote",
        "postgresql://me:hunter2@db/clyote",
        "postgres://db/clyote?password=hunter2",
        "postgres://db/clyote?username=me&sslpassword=hunter2",
        "postgres://me:hunter2/clyote",
        "https://host/x?X-Amz-Signature=hunter2",
        "s3://KEY:hunter2@bucket",
        "s3://bucket/a?X-Amz-Signature=hunter2",
        "az://container/a?sv=1&sig=hunter2",
        "gs://bucket/a#hunter2",
        // The same, escaped once or twice.
        "postgres://me%3Ahunter2%40db/clyote",
        "postgres://db/clyote%3Fpassword%3Dhunter2",
        "postgres://db/clyote%253Fpassword%253Dhunter2",
        "postgres://db/me%3Ahunter2%40db",
        "s3://bucket/a%3FX-Amz-Signature=hunter2",
        "s3://bucket/KEY%3Ahunter2%40b",
        // In a place that takes a text of another meaning.
        "postgres://db/clyote?username=me&password_secret=hunter2",
        "postgres://db/clyote?username=me&password_secret=env%3Ahunter-2",
        "postgres://db/clyote?username=me%3Ahunter2&password_secret=env:P",
        "postgres://db/clyote?username=me:hunter2&password_secret=env:P",
        "postgres://db/clyote?username=me/hunter2",
        "postgres://db/clyote?ssl_mode=a%26password%3Dhunter2",
        "s3://AKIAIOSFODNN7EXAMPLE/hunter2",
        "s3://bucket/X-Amz-Signature=hunter2",
        "s3://bucket/a&sig=hunter2",
        "s3://bucket/me:hunter2@b",
        "s3://bucket/accessKey=hunter2",
        // Read as the name of a folder, of which there is none.
        "me:hunter2@db.example/clyote",
        "//me:hunter2@db.example/clyote",
        "postgres%3A%2F%2Fme%3Ahunter2%40db",
        "https:/me:hunter2@host/x",
        "host=db user=me pass=hunter2",
        "DefaultEndpointsProtocol=https;AccountName=a;AccountKey=hunter2",
        "bucket/a?X-Amz-Signature=hunter2",
        "AKIAIOSFODNN7EXAMPLE:hunter2",
    ] {
        assert!(!repeated(text), "{text}");
    }
}

#[test]
fn an_address_of_plain_names_is_repeated() {
    let folder = std::env::temp_dir().join(format!("clyote me@shop {}", uuid::Uuid::new_v4()));
    assert!(!repeated(folder.to_str().unwrap()));
    std::fs::create_dir(&folder).unwrap();
    assert!(repeated(folder.to_str().unwrap()));
    std::fs::remove_dir(folder).unwrap();
    for text in [
        ".",
        "..",
        "gs://bucket",
        "s3://my-bucket.eu/team a/env=prod/",
        "az://container/x",
        "postgres://db.internal/clyote",
        "postgres://[::1]:5433/clyote?target_schema=ops&ssl_mode=disable",
        "postgres://db/clyote?username=reader&password_secret=env:CONFIG_PASSWORD",
        "postgres://db/clyote?username=env%3AWHO&password_secret=env%3ACONFIG_PASSWORD",
        "postgres://db/clyote?username=me@corp&password_secret=projects/p/secrets/s/versions/1",
        "postgres://db/clyote?username=me&connect_timeout_seconds=5",
    ] {
        assert!(repeated(text), "{text}");
    }
}
