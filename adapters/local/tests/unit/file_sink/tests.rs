use super::*;
use clyote_core::attachments::SensitiveUrl;
use clyote_core::execution::{
    ExecutionError, HttpPort, HttpRequest, HttpResponse, HttpStreamResponse,
};
use clyote_core::file_download::{
    FileFetchPolicy, FileFetchTimeouts, FileOutcome, FileRequest, OriginPolicy, fetch_file,
};
use clyote_core::mapping::file_columns::FileStatus;
use std::io::Cursor;
use std::time::Duration;

fn temp_root(case: &str) -> PathBuf {
    let root =
        std::env::temp_dir().join(format!("clyote-local-files-{case}-{}", std::process::id()));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    root
}

fn request(name: &str) -> FileCreate<'_> {
    FileCreate {
        name,
        content_type: "audio/ogg",
        expected_bytes: None,
        max_bytes: 1 << 20,
        timeout: Duration::from_secs(5),
    }
}

struct FailsAfter(usize);
impl Read for FailsAfter {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        if self.0 == 0 {
            return Err(std::io::Error::other("source failed"));
        }
        let n = buffer.len().min(self.0).min(10);
        buffer[..n].fill(1);
        self.0 -= n;
        Ok(n)
    }
}

#[test]
fn a_file_lands_as_a_plain_file_and_a_second_create_of_the_name_is_refused() {
    let root = temp_root("create");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/example/c1/r1.opus";
    let created = sink
        .create(&request(name), &mut Cursor::new(b"audio-bytes".to_vec()))
        .unwrap();
    assert_eq!(created.generation, None);
    let path = root.join(name);
    assert_eq!(fs::read(&path).unwrap(), b"audio-bytes");
    assert_eq!(created.path, format!("file://{}", path.display()));
    let sealed = sink
        .seal(&created, "digest", 11, "audio/ogg")
        .expect("size matches");
    assert_eq!(sealed.bytes, 11);
    assert_eq!(
        sink.create(&request(name), &mut Cursor::new(b"other".to_vec())),
        Err(FileSinkError::Exists)
    );
    assert_eq!(fs::read(&path).unwrap(), b"audio-bytes", "never replaced");
    // No temporary file is left in the directory.
    let names = fs::read_dir(path.parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["r1.opus"]);
}

#[test]
fn a_source_error_leaves_no_file_and_no_temporary_file() {
    let root = temp_root("source-error");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r2.opus";
    assert_eq!(
        sink.create(&request(name), &mut FailsAfter(35)),
        Err(FileSinkError::Source)
    );
    assert!(!root.join(name).exists());
    assert_eq!(
        fs::read_dir(root.join("raw/c/_files/s")).unwrap().count(),
        0
    );
    assert_eq!(sink.existing(name), Ok(None));
}

#[test]
fn an_existing_file_is_hashed_by_a_bounded_read() {
    let root = temp_root("adopt");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r3.opus";
    sink.create(&request(name), &mut Cursor::new(b"payload".to_vec()))
        .unwrap();
    let existing = sink.existing(name).unwrap().expect("exists");
    assert_eq!((existing.bytes, existing.sha256.clone()), (7, None));
    let adopted = sink.adopt(&existing, 1 << 20).unwrap();
    assert_eq!(adopted.bytes, 7);
    assert_eq!(adopted.sha256, clyote_core::digest::sha256_hex(b"payload"));
    assert_eq!(
        sink.adopt(&existing, 3),
        Err(FileSinkError::InvalidInput),
        "a file over the bound is not read to the end"
    );
}

#[test]
fn a_temporary_name_a_crashed_process_left_is_skipped_never_reused() {
    let root = temp_root("leftover");
    let name = "raw/c/_files/s/r4.opus";
    let directory = root.join("raw/c/_files/s");
    fs::create_dir_all(&directory).unwrap();
    // A crashed process with this process ID left the next temporary names behind.
    let next = TEMPORARY_COUNTER.load(Ordering::Relaxed);
    let leftovers = (next..next + 3)
        .map(|count| directory.join(format!("{TEMPORARY_PREFIX}{}-{count}", std::process::id())))
        .collect::<Vec<_>>();
    for leftover in &leftovers {
        fs::write(leftover, b"half a file").unwrap();
    }
    let mut sink = LocalFileSink::new(&root);
    sink.create(&request(name), &mut Cursor::new(b"whole".to_vec()))
        .expect("the next free name is used");
    assert_eq!(fs::read(root.join(name)).unwrap(), b"whole");
    for leftover in &leftovers {
        assert_eq!(fs::read(leftover).unwrap(), b"half a file", "left as found");
    }
}

#[test]
fn racing_creators_of_one_name_leave_exactly_one_whole_file_and_no_temporary() {
    let root = temp_root("race");
    let name = "raw/c/_files/s/r5.opus";
    let outcomes = std::thread::scope(|scope| {
        let handles = (0..8)
            .map(|writer| {
                let root = root.clone();
                scope.spawn(move || {
                    let mut sink = LocalFileSink::new(&root);
                    let body = vec![b'a' + writer as u8; 200_000];
                    sink.create(&request(name), &mut Cursor::new(body))
                })
            })
            .collect::<Vec<_>>();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect::<Vec<_>>()
    });
    assert_eq!(outcomes.iter().filter(|outcome| outcome.is_ok()).count(), 1);
    assert!(
        outcomes
            .iter()
            .filter_map(|outcome| outcome.as_ref().err())
            .all(|error| *error == FileSinkError::Exists)
    );
    let bytes = fs::read(root.join(name)).unwrap();
    assert_eq!(bytes.len(), 200_000);
    assert!(
        bytes.iter().all(|byte| *byte == bytes[0]),
        "one writer's bytes"
    );
    let names = fs::read_dir(root.join("raw/c/_files/s"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["r5.opus"]);
}

#[test]
fn adopting_and_touching_set_the_modification_time_to_now() {
    let root = temp_root("touch");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r6.opus";
    sink.create(&request(name), &mut Cursor::new(b"payload".to_vec()))
        .unwrap();
    let path = root.join(name);
    let age = |path: &Path| {
        std::time::SystemTime::now()
            .duration_since(fs::metadata(path).unwrap().modified().unwrap())
            .unwrap_or_default()
    };
    let backdate = || {
        OpenOptions::new()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(std::time::SystemTime::now() - Duration::from_secs(30 * 86_400))
            .unwrap();
    };
    let existing = sink.existing(name).unwrap().unwrap();
    backdate();
    assert!(age(&path) > Duration::from_secs(86_400));
    sink.adopt(&existing, 1 << 20).unwrap();
    assert!(
        age(&path) < Duration::from_secs(60),
        "adopt refreshes the age"
    );
    backdate();
    sink.touch(&existing).unwrap();
    assert!(
        age(&path) < Duration::from_secs(60),
        "touch refreshes the age"
    );
}

#[test]
fn a_name_that_leaves_the_directory_is_refused() {
    let root = temp_root("names");
    let mut sink = LocalFileSink::new(&root);
    for name in ["../x", "files/../../x", "/etc/x", "files//x", ""] {
        assert_eq!(
            sink.create(&request(name), &mut Cursor::new(Vec::new())),
            Err(FileSinkError::InvalidInput),
            "{name}"
        );
        assert_eq!(
            sink.existing(name),
            Err(FileSinkError::InvalidInput),
            "{name}"
        );
    }
}

#[test]
fn a_file_that_vanished_after_it_was_seen_is_not_found_and_a_directory_is_invalid_input() {
    let root = temp_root("vanished");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r6.opus";
    sink.create(&request(name), &mut Cursor::new(b"payload".to_vec()))
        .unwrap();
    let existing = sink.existing(name).unwrap().expect("exists");
    fs::remove_file(root.join(name)).unwrap();
    assert_eq!(sink.adopt(&existing, 1 << 20), Err(FileSinkError::NotFound));
    assert_eq!(sink.touch(&existing), Err(FileSinkError::NotFound));
    // A directory at the name is not a file the sink may read or replace.
    fs::create_dir_all(root.join(name)).unwrap();
    assert_eq!(sink.existing(name), Err(FileSinkError::InvalidInput));
}

#[test]
fn a_failing_call_reports_the_class_of_its_error_and_the_next_call_clears_it() {
    let root = temp_root("class");
    let mut sink = LocalFileSink::new(&root);
    let name = "raw/c/_files/s/r7.opus";
    sink.create(&request(name), &mut Cursor::new(b"payload".to_vec()))
        .unwrap();
    let existing = sink.existing(name).unwrap().expect("exists");
    fs::remove_file(root.join(name)).unwrap();
    assert_eq!(sink.touch(&existing), Err(FileSinkError::NotFound));
    assert_eq!(sink.storage_class(), Some(StorageClass::NotFound));
    // A failure that has no file-system error names no class, and neither does a success.
    assert_eq!(
        sink.create(&request("../x"), &mut Cursor::new(Vec::new())),
        Err(FileSinkError::InvalidInput)
    );
    assert_eq!(sink.storage_class(), None);
    assert!(sink.existing(name).unwrap().is_none());
    assert_eq!(sink.storage_class(), None);
}

#[test]
fn a_temporary_file_that_cannot_be_removed_is_said_with_its_step_and_class_and_no_text() {
    let root = temp_root("cleanup");
    let blocker = root.join("secret-blocker-name");
    fs::write(&blocker, b"x").unwrap();
    // A name below a regular file fails with "not a directory", not "not found".
    let temporary = blocker.join("secret-temporary-name");
    let ((), events) = clyote_core::object_failure::capture(|| {
        remove_quietly(&temporary, step::FILE_TEMP_REMOVE);
    });
    assert_eq!(events.len(), 1, "{events:?}");
    let event = &events[0];
    assert_eq!(event["severity"], "WARNING");
    assert_eq!(event["message"], "clyote_destination_cleanup_failed");
    assert_eq!(event["component"], "local");
    assert_eq!(event["step"], "file_temp_remove");
    assert_eq!(event["reason"], "other");
    let line = event.to_string();
    for text in [
        "secret-blocker-name",
        "secret-temporary-name",
        "clyote-local",
    ] {
        assert!(!line.contains(text), "{line}");
    }
    // A name that is already gone is the normal case and says nothing.
    let ((), quiet) = clyote_core::object_failure::capture(|| {
        remove_quietly(&root.join("absent"), step::FILE_TEMP_REMOVE);
    });
    assert!(quiet.is_empty(), "{quiet:?}");
}

#[test]
fn every_cleanup_step_is_a_closed_label() {
    for step in crate::durable::step::ALL {
        assert!(clyote_core::sources::failure::is_safe_token(step), "{step}");
    }
}

/// A file host with one file. It counts what it is asked.
struct Host {
    status: u16,
    body: Vec<u8>,
    asked: usize,
}

impl Host {
    fn serving(body: &[u8]) -> Self {
        Self {
            status: 200,
            body: body.to_vec(),
            asked: 0,
        }
    }
}

impl HttpPort for Host {
    fn streams_bodies(&self) -> bool {
        true
    }

    fn send(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpResponse, ExecutionError> {
        unreachable!("the engine streams")
    }

    fn send_streaming(
        &mut self,
        _: &HttpRequest,
        _: usize,
        _: Duration,
    ) -> Result<HttpStreamResponse, ExecutionError> {
        self.asked += 1;
        Ok(HttpStreamResponse {
            status: self.status,
            headers: [
                ("content-type".to_owned(), "audio/ogg".to_owned()),
                ("content-length".to_owned(), self.body.len().to_string()),
            ]
            .into(),
            body: Box::new(Cursor::new(self.body.clone())),
        })
    }
}

const LANDED: &str = "raw/c/_files/s/t1.opus";

fn land(root: &Path, host: &mut Host) -> FileOutcome {
    let policy = FileFetchPolicy::new(
        OriginPolicy::new(&["https://files.example.com"]).unwrap(),
        vec!["audio/ogg".to_owned()],
        1 << 20,
        FileFetchTimeouts {
            first_byte: Duration::from_secs(5),
            idle: Duration::from_secs(5),
            file: Duration::from_secs(30),
        },
    );
    let request = FileRequest {
        name: LANDED.to_owned(),
        url: Some(SensitiveUrl::new("https://files.example.com/t1".to_owned())),
        headers: Default::default(),
        credential_origin: None,
    };
    let mut sink = LocalFileSink::new(root);
    fetch_file(host, &mut sink, &policy, &request, None).unwrap()
}

/// A file as an earlier release left it: in place, with nothing written about it.
fn place(root: &Path, body: &[u8]) {
    let path = root.join(LANDED);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, body).unwrap();
}

fn assert_reused(outcome: &FileOutcome, body: &[u8], content_type: Option<&str>) {
    assert_eq!(outcome.status, FileStatus::Reused, "{outcome:?}");
    assert_eq!(outcome.content_type.as_deref(), content_type, "{outcome:?}");
    let object = outcome.object.as_ref().expect("a reused file has one");
    assert_eq!(object.bytes, body.len() as u64);
    assert_eq!(object.sha256, clyote_core::digest::sha256_hex(body));
}

#[test]
fn a_reused_file_keeps_the_type_and_the_digest_it_was_landed_with() {
    let root = temp_root("record");
    let mut host = Host::serving(b"audio-bytes");
    let stored = land(&root, &mut host);
    assert_eq!(stored.status, FileStatus::Stored);
    let reused = land(&root, &mut host);
    assert_reused(&reused, b"audio-bytes", Some("audio/ogg"));
    assert_eq!(host.asked, 1, "the second run asks the source for nothing");
    // What Clyote writes about a file is never beside the person's files.
    let names = fs::read_dir(root.join(LANDED).parent().unwrap())
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect::<Vec<_>>();
    assert_eq!(names, ["t1.opus"]);
}

#[test]
fn a_file_with_no_record_is_downloaded_once_and_its_type_is_recorded() {
    let root = temp_root("no-record");
    place(&root, b"audio-bytes");
    let mut host = Host::serving(b"audio-bytes");
    assert_reused(&land(&root, &mut host), b"audio-bytes", Some("audio/ogg"));
    assert_reused(&land(&root, &mut host), b"audio-bytes", Some("audio/ogg"));
    assert_eq!(host.asked, 1);
    assert_eq!(fs::read(root.join(LANDED)).unwrap(), b"audio-bytes");
}

#[test]
fn a_record_of_another_size_is_ignored() {
    let root = temp_root("stale-record");
    place(&root, b"audio-bytes");
    let record = root.join(format!(
        "_clyote/files/{}.json",
        clyote_core::digest::sha256_hex(LANDED)
    ));
    fs::create_dir_all(record.parent().unwrap()).unwrap();
    fs::write(
        &record,
        format!(
            "{{\"bytes\":3,\"sha256\":\"{}\",\"content_type\":\"text/plain\"}}",
            clyote_core::digest::sha256_hex(b"old")
        ),
    )
    .unwrap();
    let mut host = Host::serving(b"audio-bytes");
    assert_reused(&land(&root, &mut host), b"audio-bytes", Some("audio/ogg"));
    assert_eq!(host.asked, 1);
}

#[test]
fn a_file_the_source_now_sends_differently_is_left_as_it_is_and_asked_once() {
    let root = temp_root("changed");
    place(&root, b"what was landed");
    let mut host = Host::serving(b"something else now");
    assert_reused(&land(&root, &mut host), b"what was landed", None);
    assert_reused(&land(&root, &mut host), b"what was landed", None);
    assert_eq!(
        host.asked, 1,
        "a type no download can vouch for is not guessed"
    );
    assert_eq!(fs::read(root.join(LANDED)).unwrap(), b"what was landed");
}

#[test]
fn a_file_whose_link_is_gone_stays_reused_and_is_asked_again() {
    let root = temp_root("gone");
    place(&root, b"audio-bytes");
    let mut host = Host::serving(b"audio-bytes");
    host.status = 404;
    assert_reused(&land(&root, &mut host), b"audio-bytes", None);
    assert_reused(&land(&root, &mut host), b"audio-bytes", None);
    assert_eq!(host.asked, 2);
}
