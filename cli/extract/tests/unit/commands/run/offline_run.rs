//! A run over the in-memory `Store`, which also holds the objects its checkpoints publish.
//!
//! `clyote_runtime::object::run_with_ports` publishes each checkpoint through the client of the
//! configured destination. For the `example-bucket` of these tests that is the real service: every
//! checkpoint waited for the network, and a test of eight checkpoints took minutes. The tests of a
//! run use this function in its place, so a checkpoint publishes beside the objects of the test.
use super::*;
use crate::tests::Store;
use clyote_core::commit::{CommitControlPort, CommitError, ObjectRef, RunFailure, RunManifest};
use clyote_core::execution::{Clock, HttpPort, Limits, SecretPort};
use clyote_gcs::flat_parts::PublishedObjectPort;
use sha2::Digest;
use std::time::Duration;

/// Where the checkpoints of a run over this store publish.
pub(super) trait Publishes: clyote_core::execution::ObjectPort {
    fn publishes(&self) -> Box<dyn PublishedObjectPort>;
}

impl Publishes for Store {
    fn publishes(&self) -> Box<dyn PublishedObjectPort> {
        Box::new(self.clone())
    }
}

/// A folder of this machine stands in for the bucket: what it publishes goes beside the folder.
#[cfg(feature = "localfs")]
impl Publishes for clyote_local::LocalObjectStore {
    fn publishes(&self) -> Box<dyn PublishedObjectPort> {
        let beside = self.root().parent().unwrap();
        Box::new(clyote_local::LocalPublished::open(self.root(), beside).unwrap())
    }
}

#[allow(clippy::too_many_arguments)]
pub(super) fn run_with_ports(
    loaded: &clyote_core::ValidatedConfiguration,
    run_id: &str,
    attempt_id: &str,
    owner: &str,
    limits: &Limits,
    objects: impl Publishes,
    control: &mut impl CommitControlPort,
    http: &mut impl HttpPort,
    secrets: &mut impl SecretPort,
    clock: &mut impl Clock,
    cancellation: &impl CancellationPort,
    lease_policy: clyote_core::commit::LeasePolicy,
) -> Result<(RunManifest, bool), RunFailure> {
    let prepared = clyote_runtime::object::prepare_iceberg_catalog(loaded, secrets)?;
    let mut data = Some(objects.publishes());
    clyote_runtime::object::run_staging_parts_prepared_with_checkpoint_publication(
        loaded,
        run_id,
        attempt_id,
        owner,
        limits,
        clyote_formats::BatchLimits::run_default(),
        objects,
        control,
        http,
        secrets,
        clock,
        cancellation,
        lease_policy,
        &[],
        prepared,
        clyote_runtime::flat_parts::checkpoint_publication(loaded, run_id, move || {
            Ok(data
                .take()
                .expect("one client for every checkpoint of a run"))
        }),
    )
}

impl PublishedObjectPort for Store {
    fn copy_create_only(
        &mut self,
        source: &ObjectRef,
        name: &str,
        _: Duration,
    ) -> Result<Option<u64>, CommitError> {
        // A staged object's generation is its place in the list (`ObjectPort::put`).
        let bytes = usize::try_from(source.generation)
            .ok()
            .and_then(|generation| generation.checked_sub(1))
            .and_then(|index| self.objects.lock().unwrap().get(index).cloned())
            .filter(|(path, _)| *path == source.path)
            .map(|(_, bytes)| bytes)
            .ok_or(CommitError::InvalidPreparedOutput)?;
        let mut published = self.published.lock().unwrap();
        if published.objects.contains_key(name) {
            return Ok(None);
        }
        Ok(Some(published.insert(name, bytes)))
    }

    fn holds_exactly(
        &mut self,
        name: &str,
        bytes: u64,
        sha256: &str,
        _: Duration,
    ) -> Result<bool, CommitError> {
        let published = self.published.lock().unwrap();
        Ok(published.objects.get(name).is_some_and(|(_, held)| {
            held.len() as u64 == bytes && hex::encode(sha2::Sha256::digest(held)) == sha256
        }))
    }

    fn list_published(
        &mut self,
        prefix: &str,
        _: usize,
        _: Duration,
    ) -> Result<Vec<clyote_core::commit::StagedListing>, CommitError> {
        let published = self.published.lock().unwrap();
        Ok(published
            .objects
            .iter()
            .filter(|(path, _)| path.starts_with(prefix))
            .map(
                |(path, (generation, bytes))| clyote_core::commit::StagedListing {
                    path: path.clone(),
                    generation: *generation,
                    updated_at: chrono::DateTime::UNIX_EPOCH,
                    bytes: bytes.len() as u64,
                },
            )
            .collect())
    }

    fn delete_published(
        &mut self,
        name: &str,
        generation: u64,
        _: Duration,
    ) -> Result<bool, CommitError> {
        let mut published = self.published.lock().unwrap();
        let held = published.objects.get(name).map(|(held, _)| *held);
        if held != Some(generation) {
            return Ok(false);
        }
        published.objects.remove(name);
        Ok(true)
    }

    fn put_create_only(
        &mut self,
        name: &str,
        bytes: Vec<u8>,
        _: Duration,
    ) -> Result<u64, CommitError> {
        let mut published = self.published.lock().unwrap();
        if published.objects.contains_key(name) {
            return Err(CommitError::ConcurrentModification);
        }
        Ok(published.insert(name, bytes))
    }
}
