//! The `response` paths a cursor paginator reads, and the sparse document a page read
//! incrementally keeps of them. A probe names one object-key path; a streamed page keeps only the
//! values at those paths, so a paginator can run on a page it never holds whole.
use crate::strict_json::RetainedGuard;
use serde_json::{Map, Value};
use std::{
    cell::{Cell, RefCell},
    collections::BTreeMap,
};

/// The retained bytes one page may capture: 16 times the largest page token
/// (`MAX_TOKEN_BYTES`, `pagination.rs`).
pub(crate) const MAX_PROBE_BYTES: usize = 256 * 1024;

/// The most values an envelope probe keeps of one page, and the longest text it keeps.
const MAX_ENVELOPE_VALUES: usize = 512;
pub(crate) const MAX_ENVELOPE_TEXT: usize = 2 * 1024;

/// The probes of one page as a trie: `Capture` where a probe ends, `Branch` where the probes
/// continue through an object key, `Envelope` where every key is read: its booleans, numbers and
/// short texts are kept, and its objects are entered while there is a node below.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum ProbeNode {
    Capture,
    Branch(BTreeMap<String, ProbeNode>),
    Envelope(Option<Box<ProbeNode>>),
    /// An envelope with paths through it: the named keys are walked for their probes, the others
    /// as the envelope `rest`.
    Paths {
        named: BTreeMap<String, ProbeNode>,
        rest: Box<ProbeNode>,
    },
}

/// The object-key paths a paginator reads from `response`. Sorted, unique and prefix-free: a
/// path that extends another is dropped, because the shorter path already captures its value.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct ProbeSet {
    paths: Vec<Vec<String>>,
    /// For an envelope probe, how many keys below the response objects are entered.
    envelope: Option<usize>,
}

impl ProbeSet {
    /// The set of `paths`, in any order and with repeats.
    pub(crate) fn new(mut paths: Vec<Vec<String>>) -> Self {
        paths.sort();
        paths.dedup();
        // A prefix sorts before its extensions, and the extensions of a path follow it at once, so
        // only the last kept path can be a prefix of the next one.
        let mut kept: Vec<Vec<String>> = Vec::with_capacity(paths.len());
        for path in paths {
            if !kept.last().is_some_and(|last| path.starts_with(last)) {
                kept.push(path);
            }
        }
        Self {
            paths: kept,
            envelope: None,
        }
    }

    /// Every scalar of the response outside its lists and the selected records, in objects down
    /// to `depth` keys. What it keeps is bounded, and it never fails a page.
    pub(crate) fn envelope(depth: usize) -> Self {
        Self {
            paths: Vec::new(),
            envelope: Some(depth),
        }
    }

    /// The probes of this set, and beside them the envelope down to `depth` keys.
    pub(crate) fn with_envelope(mut self, depth: usize) -> Self {
        self.envelope = Some(depth);
        self
    }

    /// Whether the set holds no probe.
    pub(crate) fn is_empty(&self) -> bool {
        self.paths.is_empty() && self.envelope.is_none()
    }

    /// The probes, sorted and prefix-free.
    #[allow(dead_code)]
    pub(crate) fn paths(&self) -> &[Vec<String>] {
        &self.paths
    }

    /// Whether no probe is a prefix of `selection` and `selection` is a prefix of no probe.
    pub(crate) fn disjoint_from(&self, selection: &[String]) -> bool {
        self.paths
            .iter()
            .all(|probe| !probe.starts_with(selection) && !selection.starts_with(probe))
    }

    /// The probes as a trie of their keys.
    pub(crate) fn trie(&self) -> ProbeNode {
        if let Some(depth) = self.envelope {
            let mut node = ProbeNode::Envelope(None);
            // One node more than the depth: the keys of the deepest object are still kept.
            for _ in 0..=depth {
                node = ProbeNode::Envelope(Some(Box::new(node)));
            }
            if self.paths.is_empty() {
                return node;
            }
            let paths: Vec<&[String]> = self.paths.iter().map(Vec::as_slice).collect();
            return overlay(node, trie_node(&paths, 0));
        }
        let paths: Vec<&[String]> = self.paths.iter().map(Vec::as_slice).collect();
        trie_node(&paths, 0)
    }
}

/// The trie of `paths` laid over the envelope node at the same place: a capture stays one.
fn overlay(envelope: ProbeNode, paths: ProbeNode) -> ProbeNode {
    let ProbeNode::Branch(children) = paths else {
        return paths;
    };
    let below = match &envelope {
        ProbeNode::Envelope(Some(below)) => (**below).clone(),
        other => other.clone(),
    };
    ProbeNode::Paths {
        named: children
            .into_iter()
            .map(|(key, node)| (key, overlay(below.clone(), node)))
            .collect(),
        rest: Box::new(envelope),
    }
}

/// The trie of `paths`, which are sorted, prefix-free and all share their first `depth` keys.
fn trie_node(paths: &[&[String]], depth: usize) -> ProbeNode {
    if paths.iter().any(|path| path.len() == depth) {
        return ProbeNode::Capture;
    }
    // Sorted paths that share a key at `depth` are adjacent, so each run is one child.
    let children: BTreeMap<String, ProbeNode> = paths
        .chunk_by(|a, b| a[depth] == b[depth])
        .map(|run| (run[0][depth].clone(), trie_node(run, depth + 1)))
        .collect();
    ProbeNode::Branch(children)
}

/// Insert `value` at `path` into a sparse document, creating objects on the way. A value that is
/// not an object where a key must go is replaced by one: the document holds only what probes put
/// there.
pub(crate) fn insert_sparse(document: &mut Value, path: &[String], value: Value) {
    let Some((key, rest)) = path.split_first() else {
        *document = value;
        return;
    };
    if !document.is_object() {
        *document = Value::Object(Map::new());
    }
    if let Value::Object(object) = document {
        insert_sparse(
            object.entry(key.clone()).or_insert(Value::Null),
            rest,
            value,
        );
    }
}

/// What one streamed page keeps of its probes while it walks the document: the probes and their
/// trie, the sparse document of the values captured so far, and a guard of its own, so that the
/// captures are bounded by `MAX_PROBE_BYTES` across the page.
pub(crate) struct ProbeSink {
    set: ProbeSet,
    trie: ProbeNode,
    captured: RefCell<Value>,
    guard: RetainedGuard,
    /// Values an envelope probe may still keep.
    envelope_values: Cell<usize>,
}

impl ProbeSink {
    /// An empty sink for the probes of `set`.
    pub(crate) fn new(set: &ProbeSet) -> Self {
        Self {
            set: set.clone(),
            trie: set.trie(),
            captured: RefCell::new(Value::Null),
            guard: RetainedGuard::capped(MAX_PROBE_BYTES),
            envelope_values: Cell::new(MAX_ENVELOPE_VALUES),
        }
    }

    /// Keep a value of the envelope at `path`, while there is room for one.
    pub(crate) fn keep(&self, path: &[String], value: Value) {
        if let Some(left) = self.envelope_values.get().checked_sub(1) {
            self.envelope_values.set(left);
            self.store(path, value);
        }
    }

    pub(crate) fn trie(&self) -> &ProbeNode {
        &self.trie
    }

    /// The guard the captured values are parsed under.
    pub(crate) fn guard(&self) -> &RetainedGuard {
        &self.guard
    }

    /// Keep `value` at `path` of the sparse document.
    pub(crate) fn store(&self, path: &[String], value: Value) {
        insert_sparse(&mut self.captured.borrow_mut(), path, value);
    }

    /// Whether the captures outgrew `MAX_PROBE_BYTES`.
    pub(crate) fn exceeded(&self) -> bool {
        self.guard.exceeded()
    }

    /// Whether no probe overlaps `selection` (see [`ProbeSet::disjoint_from`]).
    pub(crate) fn disjoint_from(&self, selection: &[String]) -> bool {
        self.set.disjoint_from(selection)
    }

    /// The sparse document the page captured; `Null` when nothing was captured.
    pub(crate) fn take(self) -> Value {
        self.captured.into_inner()
    }
}

/// Where a walk stands in the probe trie: the sub-trie of the probes at a value, and the sink that
/// keeps what they capture.
#[derive(Clone, Copy)]
pub(crate) struct ProbeCursor<'a> {
    pub(crate) node: &'a ProbeNode,
    pub(crate) sink: &'a ProbeSink,
}

impl<'a> ProbeCursor<'a> {
    /// The probes at the root of a walk.
    pub(crate) fn root(sink: &'a ProbeSink) -> Self {
        Self {
            node: sink.trie(),
            sink,
        }
    }

    /// The probes below the object key `key`, if any.
    pub(crate) fn below(self, key: &str) -> Option<Self> {
        match self.node {
            ProbeNode::Branch(children) => children.get(key).map(|node| Self {
                node,
                sink: self.sink,
            }),
            ProbeNode::Capture => None,
            ProbeNode::Envelope(below) => Some(Self {
                // The deepest node is its own child: its values are kept, its objects are not.
                node: below.as_deref().unwrap_or(self.node),
                sink: self.sink,
            }),
            ProbeNode::Paths { named, rest } => match named.get(key) {
                Some(node) => Some(Self {
                    node,
                    sink: self.sink,
                }),
                None => Self {
                    node: rest,
                    sink: self.sink,
                }
                .below(key),
            },
        }
    }

    /// The probes of the value of `key` in an object met as part of the envelope: none where the
    /// envelope goes no deeper and no path leads there.
    pub(crate) fn entered(self, key: &str) -> Option<Self> {
        match self.node {
            ProbeNode::Envelope(None) => None,
            ProbeNode::Paths { named, rest } if !named.contains_key(key) => Self {
                node: rest,
                sink: self.sink,
            }
            .entered(key),
            _ => self.below(key),
        }
    }
}

#[cfg(test)]
#[path = "../../tests/unit/execution/response_probe/tests.rs"]
mod tests;
