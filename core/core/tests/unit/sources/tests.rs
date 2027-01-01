use super::*;
use crate::mapping::value_forms::{NumberColumn, NumberColumns};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

struct TestAdapter {
    id: &'static str,
    calls: Arc<AtomicUsize>,
}

#[test]
fn source_document_plan_accepts_family_neutral_stream_metadata() {
    let plan = SourceDocumentPlan {
        adapter_plan: serde_json::json!({}),
        streams: vec![SourceStreamDefinition {
            name: "orders".into(),
            namespace: Some("sales".into()),
            json_schema: Some(serde_json::json!({"type":"object"})),
            supported_sync_modes: vec![crate::execution::SyncMode::FullRefresh],
            primary_key: vec![vec!["id".into()]],
            cursor_field: None,
            cursor_kind: None,
            partitioned_cursor_state: false,
        }],
        selected_streams: vec![SelectedSourceStream {
            source_index: 0,
            sync_mode: crate::execution::SyncMode::FullRefresh,
        }],
    };
    assert!(plan.validate().is_ok());
}

#[test]
fn source_document_plan_rejects_duplicate_streams_and_inconsistent_cursor_metadata() {
    let stream = SourceStreamDefinition {
        name: "orders".into(),
        namespace: None,
        json_schema: None,
        supported_sync_modes: vec![crate::execution::SyncMode::FullRefresh],
        primary_key: Vec::new(),
        cursor_field: None,
        cursor_kind: None,
        partitioned_cursor_state: false,
    };
    let duplicate = SourceDocumentPlan {
        adapter_plan: serde_json::json!({}),
        streams: vec![stream.clone(), stream.clone()],
        selected_streams: vec![SelectedSourceStream {
            source_index: 0,
            sync_mode: crate::execution::SyncMode::FullRefresh,
        }],
    };
    assert_eq!(
        duplicate.validate().unwrap_err().code,
        "CLY-MANIFEST-STREAM-DUPLICATE"
    );
    assert_eq!(
        SourceDocumentPlan {
            adapter_plan: serde_json::json!({}),
            streams: vec![SourceStreamDefinition {
                cursor_field: Some("updated_at".into()),
                cursor_kind: Some(SourceCursorKind::Datetime),
                ..stream
            }],
            selected_streams: vec![SelectedSourceStream {
                source_index: 0,
                sync_mode: crate::execution::SyncMode::FullRefresh,
            }],
        }
        .validate()
        .unwrap_err()
        .code,
        "CLY-MANIFEST-STREAM-METADATA-INVALID"
    );
    assert_eq!(
        SourceDocumentPlan {
            adapter_plan: serde_json::json!({}),
            streams: vec![SourceStreamDefinition {
                json_schema: Some(serde_json::json!({"type":"not-a-json-schema-type"})),
                ..SourceStreamDefinition {
                    name: "orders".into(),
                    namespace: None,
                    json_schema: None,
                    supported_sync_modes: vec![crate::execution::SyncMode::FullRefresh],
                    primary_key: Vec::new(),
                    cursor_field: None,
                    cursor_kind: None,
                    partitioned_cursor_state: false,
                }
            }],
            selected_streams: vec![SelectedSourceStream {
                source_index: 0,
                sync_mode: crate::execution::SyncMode::FullRefresh,
            }],
        }
        .validate()
        .unwrap_err()
        .code,
        "CLY-MANIFEST-STREAM-SCHEMA-INVALID"
    );
}

#[test]
fn source_document_plan_bounds_adapter_owned_execution_payload() {
    let plan = SourceDocumentPlan {
        adapter_plan: serde_json::json!({"query":"x".repeat(1024 * 1024)}),
        streams: vec![SourceStreamDefinition {
            name: "orders".into(),
            namespace: None,
            json_schema: None,
            supported_sync_modes: vec![crate::execution::SyncMode::FullRefresh],
            primary_key: Vec::new(),
            cursor_field: None,
            cursor_kind: None,
            partitioned_cursor_state: false,
        }],
        selected_streams: vec![SelectedSourceStream {
            source_index: 0,
            sync_mode: crate::execution::SyncMode::FullRefresh,
        }],
    };
    assert_eq!(
        plan.validate().unwrap_err().code,
        "CLY-MANIFEST-PLAN-TOO-LARGE"
    );
}

impl SourceAdapter for TestAdapter {
    fn source_type(&self) -> &'static str {
        self.id
    }

    fn record_shape(&self) -> crate::sources::RecordShape {
        crate::sources::RecordShape::Document
    }

    fn specification(&self) -> Option<serde_json::Value> {
        Some(serde_json::json!({
            "type":"Spec",
            "connection_specification":{"type":"object","required":["schema_name"],"additionalProperties":false,"properties":{"schema_name":{"type":"string"}}}
        }))
    }

    fn execute(
        &self,
        mut context: SourceRunContext<'_>,
    ) -> Result<crate::execution::ExecutionOutcome, crate::execution::ExecutionError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        assert_eq!(
            context
                .secret_references
                .get("api_key")
                .map(SecretRef::as_ref),
            Some("projects/test/secrets/api-key/versions/latest")
        );
        assert!(matches!(context.mode, crate::execution::Mode::Check));
        context
            .sink
            .page(0, &[serde_json::json!({"source":"registered"})])?;
        Err(crate::execution::ExecutionError::Unsupported)
    }
}

struct TestHttp;
impl crate::execution::HttpPort for TestHttp {
    fn send(
        &mut self,
        _: &crate::execution::HttpRequest,
        _: usize,
        _: std::time::Duration,
    ) -> Result<crate::execution::HttpResponse, crate::execution::ExecutionError> {
        Err(crate::execution::ExecutionError::Unsupported)
    }
}

struct TestSecrets;
impl crate::execution::SecretPort for TestSecrets {
    fn access(
        &mut self,
        _: &str,
        _: std::time::Duration,
    ) -> Result<crate::execution::SecretValue, crate::execution::ExecutionError> {
        Err(crate::execution::ExecutionError::Unsupported)
    }
}

struct TestClock;
impl crate::execution::Clock for TestClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now()
    }
    fn elapsed(&self) -> std::time::Duration {
        std::time::Duration::ZERO
    }
    fn sleep(&mut self, _: std::time::Duration) {}
}

#[derive(Default)]
struct TestSink(usize);
impl crate::execution::RecordSink for TestSink {
    fn page(
        &mut self,
        _: usize,
        records: &[serde_json::Value],
    ) -> Result<(), crate::execution::ExecutionError> {
        self.0 += records.len();
        Ok(())
    }
}

#[test]
fn registration_makes_an_adapter_selectable_and_is_idempotent() {
    let calls = Arc::new(AtomicUsize::new(0));
    let adapter: SharedSourceAdapter = Arc::new(TestAdapter {
        id: "test-relational",
        calls: calls.clone(),
    });
    assert!(register(adapter.clone()).unwrap());
    assert!(!register(adapter).unwrap());
    let duplicate_calls = Arc::new(AtomicUsize::new(0));
    assert!(matches!(
        register(Arc::new(TestAdapter {
            id: "test-relational",
            calls: duplicate_calls.clone(),
        })),
        Ok(false)
    ));

    assert!(
        validate_configuration(
            "test-relational",
            &serde_json::json!({"schema_name":"analytics"}),
            &BTreeSet::new()
        )
        .is_empty()
    );
    let invalid = validate_configuration(
        "test-relational",
        &serde_json::json!({"api_key":"SECRET-canary"}),
        &BTreeSet::new(),
    );
    assert_eq!(invalid[0].code, "CLY-SOURCE-CONFIG-INVALID");
    assert!(
        invalid
            .iter()
            .all(|error| !error.message.contains("SECRET-canary"))
    );
    assert!(
        invalid
            .iter()
            .all(|error| error.path.starts_with("/config"))
    );

    let mut http = TestHttp;
    let mut secrets = TestSecrets;
    let mut clock = TestClock;
    let limits = crate::execution::Limits::default();
    let pins = BTreeMap::new();
    let mut sink = TestSink::default();
    let secret_references = BTreeMap::from([(
        "api_key".to_owned(),
        SecretRef::from_backend("projects/test/secrets/api-key/versions/latest".to_owned()),
    )]);
    let built_in = TestAdapter {
        id: SourceType::API.as_str(),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let result = execute_selected(
        &built_in,
        "test-relational",
        SourceRunContext {
            config: &serde_json::Map::new(),
            secret_references: &secret_references,
            selected_streams: Vec::new(),
            adapter_plan: None,
            committed_cursor_states: BTreeMap::new(),
            limits: &limits,
            mode: crate::execution::Mode::Check,
            allow_incremental: false,
            pins: &pins,
            http: &mut http,
            secrets: &mut secrets,
            clock: &mut clock,
            sink: crate::protect::SourceSink::new(&mut sink, &crate::protect::UNPROTECTED),
            lease_supervisor: None,
            cancellation: None,
        },
    );
    assert!(matches!(
        result,
        Err(crate::execution::ExecutionError::Unsupported)
    ));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert_eq!(duplicate_calls.load(Ordering::SeqCst), 0);
    assert_eq!(sink.0, 1);
}

#[test]
fn registration_rejects_the_builtin_adapter_and_malformed_ids() {
    assert_eq!(
        register(Arc::new(TestAdapter {
            id: SourceType::API.as_str(),
            calls: Arc::new(AtomicUsize::new(0)),
        })),
        Err(RegistrationError::BuiltInId)
    );
    assert_eq!(
        register(Arc::new(TestAdapter {
            id: "Not-valid",
            calls: Arc::new(AtomicUsize::new(0)),
        })),
        Err(RegistrationError::InvalidId)
    );
    assert_eq!(
        register(Arc::new(TestAdapter {
            id: "",
            calls: Arc::new(AtomicUsize::new(0)),
        })),
        Err(RegistrationError::EmptyId)
    );
}

#[test]
fn built_in_source_adapter_identifier_is_valid() {
    assert!(SourceType::is_valid_selector(SourceType::API.as_str()));
    assert_eq!(SourceType::parse("api"), Some(SourceType::API));
    assert_eq!(SourceType::API.to_string(), "api");
}

#[test]
fn opaque_source_selector_resolves_only_builtin_and_registered_adapters() {
    assert_eq!(SourceType::parse("test-opaque-selector"), None);
    let selector = SourceType::new("test-opaque-selector");
    assert!(SourceType::is_valid_selector(selector.as_str()));
    register(Arc::new(TestAdapter {
        id: selector.as_str(),
        calls: Arc::new(AtomicUsize::new(0)),
    }))
    .unwrap();
    assert_eq!(SourceType::parse(selector.as_str()), Some(selector));
    assert!(registered_types().contains(&selector));
    for other in ["legacy_manifest", "transform", "unregistered", "API", ""] {
        assert_eq!(SourceType::parse(other), None, "{other}");
    }
    for invalid in ["API", "Not-valid", "1abc", ""] {
        assert!(!SourceType::is_valid_selector(invalid), "{invalid}");
    }
}

struct KindAdapter {
    id: &'static str,
    kind: &'static str,
}

impl SourceAdapter for KindAdapter {
    fn source_type(&self) -> &'static str {
        self.id
    }

    fn record_shape(&self) -> crate::sources::RecordShape {
        crate::sources::RecordShape::Document
    }

    fn document_kind(&self) -> &'static str {
        self.kind
    }

    fn execute(
        &self,
        _context: SourceRunContext<'_>,
    ) -> Result<crate::execution::ExecutionOutcome, crate::execution::ExecutionError> {
        Err(crate::execution::ExecutionError::Unsupported)
    }
}

#[test]
fn registration_rejects_a_shared_document_kind_and_a_conflicting_reregistration() {
    let adapter = |id, kind| Arc::new(KindAdapter { id, kind });
    assert_eq!(register(adapter("reg-one", "reg-kind-one")), Ok(true));
    // The same selector with the same kind is the same adapter registered again.
    assert_eq!(register(adapter("reg-one", "reg-kind-one")), Ok(false));
    // The same selector with another kind is a different adapter: an error, not a silent drop.
    assert_eq!(
        register(adapter("reg-one", "reg-kind-other")),
        Err(RegistrationError::ConflictingRegistration)
    );
    // Another selector may not read a kind that is already read.
    assert_eq!(
        register(adapter("reg-two", "reg-kind-one")),
        Err(RegistrationError::DocumentKindTaken)
    );
    assert_eq!(
        register(adapter("reg-three", "")),
        Err(RegistrationError::EmptyDocumentKind)
    );
    assert!(!registered_types().iter().any(|t| t.as_str() == "reg-two"));
}

/// A registered adapter that keeps the forms the sink says.
struct FormsSeen(Arc<std::sync::Mutex<Option<ValueForms>>>);

impl SourceAdapter for FormsSeen {
    fn source_type(&self) -> &'static str {
        "test-forms-seen"
    }

    fn record_shape(&self) -> crate::sources::RecordShape {
        crate::sources::RecordShape::Document
    }

    fn execute(
        &self,
        context: SourceRunContext<'_>,
    ) -> Result<crate::execution::ExecutionOutcome, crate::execution::ExecutionError> {
        *self.0.lock().unwrap() = Some(context.sink.value_forms(0));
        Ok(crate::execution::ExecutionOutcome::new())
    }
}

/// Keeps the time its clock gives it, and the share of it the plan leaves to a stream.
struct TimeSeen(Arc<std::sync::Mutex<Option<(std::time::Duration, f64)>>>);

impl SourceAdapter for TimeSeen {
    fn source_type(&self) -> &'static str {
        "test-time-seen"
    }

    fn record_shape(&self) -> crate::sources::RecordShape {
        crate::sources::RecordShape::Table
    }

    fn execute(
        &self,
        context: SourceRunContext<'_>,
    ) -> Result<crate::execution::ExecutionOutcome, crate::execution::ExecutionError> {
        *self.0.lock().unwrap() = Some((context.clock.elapsed(), context.sink.soft_stop()));
        Ok(crate::execution::ExecutionOutcome::new())
    }
}

/// A clock that an earlier run of the chain has used for an hour.
struct UsedClock;
impl crate::execution::Clock for UsedClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        chrono::Utc::now()
    }
    fn elapsed(&self) -> std::time::Duration {
        std::time::Duration::from_secs(3600)
    }
    fn sleep(&mut self, _: std::time::Duration) {}
}

#[test]
fn each_run_of_a_chain_has_the_whole_deadline_for_its_source() {
    let seen = Arc::new(std::sync::Mutex::new(None));
    register(Arc::new(TimeSeen(seen.clone()))).unwrap();
    let plan = one_stream_plan(None, None);
    execute_selected(
        &plan,
        "test-time-seen",
        SourceRunContext {
            config: &serde_json::Map::new(),
            secret_references: &BTreeMap::new(),
            selected_streams: plan.selected_stream_descriptors(),
            adapter_plan: None,
            committed_cursor_states: BTreeMap::new(),
            limits: &crate::execution::Limits::default(),
            mode: crate::execution::Mode::Extract,
            allow_incremental: true,
            pins: &BTreeMap::new(),
            http: &mut TestHttp,
            secrets: &mut TestSecrets,
            clock: &mut UsedClock,
            sink: crate::protect::SourceSink::new(
                &mut TestSink::default(),
                &crate::protect::UNPROTECTED,
            ),
            lease_supervisor: None,
            cancellation: None,
        },
    )
    .unwrap();
    assert_eq!(
        *seen.lock().unwrap(),
        Some((std::time::Duration::ZERO, plan.soft_stop()))
    );
}

/// The plan of one stream, with the mapper and the identity a load would give it.
fn one_stream_plan(
    mapper: Option<crate::mapping::Mapper>,
    identity: Option<crate::mapping::OutputIdentity>,
) -> crate::execution::ExecutionPlan {
    crate::execution::ExecutionPlan::from_source_document_plan(
        SourceDocumentPlan {
            adapter_plan: serde_json::json!({}),
            streams: vec![SourceStreamDefinition {
                name: "orders".into(),
                namespace: None,
                json_schema: None,
                supported_sync_modes: vec![crate::execution::SyncMode::FullRefresh],
                primary_key: Vec::new(),
                cursor_field: None,
                cursor_kind: None,
                partitioned_cursor_state: false,
            }],
            selected_streams: vec![SelectedSourceStream {
                source_index: 0,
                sync_mode: crate::execution::SyncMode::FullRefresh,
            }],
        },
        serde_json::Map::new(),
        crate::execution::SecretRefs::from_map(BTreeMap::new()),
        mapper,
        None,
        identity,
        vec![crate::commit::WriteMode::Append],
    )
    .unwrap()
}

#[test]
fn a_registered_adapter_sees_the_forms_the_plan_declares() {
    let seen = Arc::new(std::sync::Mutex::new(None));
    register(Arc::new(FormsSeen(seen.clone()))).unwrap();
    let mapper = crate::mapping::Mapper::compile(
        &serde_json::json!({
            "type": "object",
            "properties": {"code": {"type": "string"}, "quantity": {"type": "integer"}}
        }),
        "parquet",
    )
    .unwrap();
    let identity = mapper.identity();
    let plan = one_stream_plan(Some(mapper), Some(identity.clone()));

    let mut sink = TestSink::default();
    execute_selected(
        &plan,
        "test-forms-seen",
        SourceRunContext {
            config: &serde_json::Map::new(),
            secret_references: &BTreeMap::new(),
            selected_streams: plan.selected_stream_descriptors(),
            adapter_plan: None,
            committed_cursor_states: BTreeMap::new(),
            limits: &crate::execution::Limits::default(),
            mode: crate::execution::Mode::Check,
            allow_incremental: false,
            pins: &BTreeMap::new(),
            http: &mut TestHttp,
            secrets: &mut TestSecrets,
            clock: &mut TestClock,
            sink: crate::protect::SourceSink::new(&mut sink, &crate::protect::UNPROTECTED),
            lease_supervisor: None,
            cancellation: None,
        },
    )
    .unwrap();
    let quantity = BTreeMap::from([("quantity".to_owned(), NumberColumn::Integer)]);
    assert_eq!(
        *seen.lock().unwrap(),
        Some(ValueForms {
            numbers: NumberColumns::Only(quantity),
            ..ValueForms::default()
        })
    );

    // With no destination every column takes a number; with tables of their own, none does.
    assert_eq!(
        one_stream_plan(None, None).value_forms(0).numbers,
        NumberColumns::All
    );
    assert_eq!(
        one_stream_plan(None, Some(identity)).value_forms(0),
        ValueForms::default()
    );
}
