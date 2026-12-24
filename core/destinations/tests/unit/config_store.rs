use super::*;
use clyote_core::commit::{CasResult, CommitError, ObjectRef, VersionedObject};
use clyote_core::execution::ExecutionError;
use std::collections::BTreeMap;

/// A bucket in memory: the objects with their generations, the writes it took, and what the next
/// conditional write does.
#[derive(Default)]
struct Bucket {
    objects: BTreeMap<String, (Vec<u8>, u64)>,
    writes: usize,
    swap: Swap,
}

#[derive(Clone, Copy, Default)]
enum Swap {
    #[default]
    Answers,
    /// The write is made and its answer is lost.
    LandsAndFails,
    /// The write is not made and no answer says so.
    Fails,
}

impl Bucket {
    fn write(&mut self, object: &str, data: Vec<u8>) -> u64 {
        self.writes += 1;
        let generation = self.writes as u64;
        self.objects.insert(object.to_owned(), (data, generation));
        generation
    }
}

impl clyote_object_store::StorageClient for Bucket {
    fn read_latest_bounded(
        &mut self,
        _bucket: &str,
        object: &str,
        max_bytes: usize,
        _timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        match self.objects.get(object) {
            Some((bytes, _)) if bytes.len() > max_bytes => Err(CommitError::StoreFailure),
            found => Ok(found.map(|(bytes, generation)| VersionedObject {
                bytes: bytes.clone(),
                generation: *generation,
            })),
        }
    }

    fn check_write_access(&mut self, _: &str, _: Duration) -> Result<(), ExecutionError> {
        Ok(())
    }

    fn put(
        &mut self,
        _bucket: &str,
        object: &str,
        data: Vec<u8>,
        _timeout: Duration,
    ) -> Result<u64, ExecutionError> {
        if self.objects.contains_key(object) {
            return Err(ExecutionError::Sink);
        }
        Ok(self.write(object, data))
    }

    fn read_control(
        &mut self,
        bucket: &str,
        object: &str,
        timeout: Duration,
    ) -> Result<Option<VersionedObject>, CommitError> {
        self.read_latest_bounded(bucket, object, usize::MAX, timeout)
    }

    fn compare_exchange_control(
        &mut self,
        _bucket: &str,
        object: &str,
        expected_generation: Option<u64>,
        data: Vec<u8>,
        _timeout: Duration,
    ) -> Result<CasResult, CommitError> {
        if self.objects.get(object).map(|(_, generation)| *generation) != expected_generation {
            return Ok(CasResult::Conflict);
        }
        match self.swap {
            Swap::Answers => Ok(CasResult::Written {
                generation: self.write(object, data),
            }),
            Swap::LandsAndFails => {
                self.write(object, data);
                Err(CommitError::StoreFailure)
            }
            Swap::Fails => Err(CommitError::StoreFailure),
        }
    }

    fn verify_output_control(
        &mut self,
        _: &str,
        _: &ObjectRef,
        _: Duration,
    ) -> Result<(), CommitError> {
        Ok(())
    }
}

fn store() -> BucketStore<Bucket> {
    BucketStore::new(
        Bucket::default(),
        &BucketLocation {
            scheme: "s3",
            bucket: "config".to_owned(),
            prefix: String::new(),
        },
    )
}

fn files(content: &str) -> Files {
    Files::from([(
        "pipelines/orders/pipeline.yaml".to_owned(),
        content.as_bytes().to_vec(),
    )])
}

fn number(outcome: Result<Outcome, StoreError>) -> u64 {
    match outcome.unwrap() {
        Outcome::Current(version) => version.number,
        Outcome::Unchanged(version) => panic!("version {} was already current", version.number),
    }
}

#[test]
fn a_publication_is_read_back_and_an_older_one_can_be_current_again() {
    let mut store = store();
    assert_eq!(store.read(None), Err(StoreError::NotPublished));
    assert_eq!(number(store.publish(None, &files("one"))), 1);
    assert_eq!(number(store.publish(Some(1), &files("two"))), 2);
    assert_eq!(store.read(None).unwrap().files, files("two"));
    assert_eq!(store.read(Some(1)).unwrap().files, files("one"));
    assert_eq!(number(store.make_current(Some(2), 1)), 1);
    assert_eq!(store.read(None).unwrap().files, files("one"));
    assert_eq!(store.versions().unwrap().len(), 2);
    assert_eq!(store.read(Some(9)), Err(StoreError::NoSuchVersion(9)));
    // The number of a new version is never used again.
    assert_eq!(number(store.publish(Some(1), &files("three"))), 3);
}

#[test]
fn publishing_what_is_current_writes_nothing() {
    let mut store = store();
    number(store.publish(None, &files("one")));
    let writes = store.client.writes;
    let again = store.publish(Some(1), &files("one")).unwrap();
    assert!(matches!(again, Outcome::Unchanged(version) if version.number == 1));
    assert_eq!(store.client.writes, writes);
}

#[test]
fn the_second_publisher_is_refused_with_the_version_that_got_in_between() {
    let mut store = store();
    number(store.publish(None, &files("one")));
    number(store.publish(Some(1), &files("theirs")));
    assert_eq!(
        store.publish(Some(1), &files("mine")),
        Err(StoreError::Moved { current: 2 })
    );
    assert_eq!(store.read(None).unwrap().files, files("theirs"));
}

#[test]
fn a_write_without_an_answer_is_settled_by_reading() {
    let mut store = store();
    number(store.publish(None, &files("one")));
    store.client.swap = Swap::LandsAndFails;
    assert_eq!(number(store.publish(Some(1), &files("two"))), 2);
    store.client.swap = Swap::Fails;
    assert!(matches!(
        store.publish(Some(2), &files("three")),
        Err(StoreError::Unavailable(message)) if message.contains("was not made current")
    ));
    store.client.swap = Swap::Answers;
    assert_eq!(store.read(None).unwrap().files, files("two"));
}

#[test]
fn a_file_that_was_changed_in_the_bucket_is_refused() {
    let mut store = store();
    number(store.publish(None, &files("one")));
    let name = store
        .client
        .objects
        .keys()
        .find(|name| name.ends_with("pipeline.yaml"))
        .unwrap()
        .clone();
    store.client.write(&name, b"changed".to_vec());
    assert!(matches!(store.read(None), Err(StoreError::Damaged(_))));
}

#[test]
fn an_object_a_run_still_reads_by_its_address_is_named() {
    let mut store = store();
    assert_eq!(store.also_named(&files("one")), Vec::<String>::new());
    store
        .client
        .write("_clyote/config/pipelines/orders.yaml", b"by hand".to_vec());
    assert_eq!(
        store.also_named(&files("one")),
        ["_clyote/config/pipelines/orders.yaml"]
    );
}
