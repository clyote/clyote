//! The read-only resources: the published JSON Schemas of the documents, the manifest reference,
//! the guide to writing a connector from documentation and the glossary, compiled into the binary so an agent reads the contract of this version.
use std::borrow::Cow;

use serde_json::{Value, json};

pub(crate) struct Resource {
    pub(crate) uri: &'static str,
    pub(crate) name: &'static str,
    pub(crate) title: &'static str,
    pub(crate) description: &'static str,
    pub(crate) mime_type: &'static str,
    pub(crate) text: Text,
}

/// The text of a resource: compiled in, or made from what the server offers.
pub(crate) enum Text {
    Fixed(&'static str),
    Made(fn() -> String),
}

impl Text {
    fn get(&self) -> Cow<'static, str> {
        match self {
            Self::Fixed(text) => Cow::Borrowed(text),
            Self::Made(make) => Cow::Owned(make()),
        }
    }
}

const SCHEMA: &str = "application/schema+json";
const MARKDOWN: &str = "text/markdown";

pub(crate) const RESOURCES: &[Resource] = &[
    Resource {
        uri: clyote_core::resource_uri!("schemas/clyote-manifest.schema.json"),
        name: "clyote-manifest.schema.json",
        title: "Manifest schema",
        description: "JSON Schema of a `kind: manifest` document: the description of one HTTP API.",
        mime_type: SCHEMA,
        text: Text::Fixed(include_str!(
            "../packaged/schemas/clyote-manifest.schema.json"
        )),
    },
    Resource {
        uri: clyote_core::resource_uri!("schemas/clyote-pipeline.schema.json"),
        name: "clyote-pipeline.schema.json",
        title: "Pipeline schema",
        description: "JSON Schema of a `kind: pipeline` document: it links a source to a destination and selects streams.",
        mime_type: SCHEMA,
        text: Text::Fixed(include_str!(
            "../packaged/schemas/clyote-pipeline.schema.json"
        )),
    },
    Resource {
        uri: clyote_core::resource_uri!("docs/reference/clyote-manifest.md"),
        name: "clyote-manifest.md",
        title: "Manifest reference",
        description: "The manifest reference: authentication, pagination, incremental reads and worked examples.",
        mime_type: MARKDOWN,
        text: Text::Fixed(include_str!(
            "../packaged/docs/reference/clyote-manifest.md"
        )),
    },
    Resource {
        uri: crate::prompts::GUIDE_URI,
        name: "connector-from-documentation.md",
        title: "Create a connector from documentation",
        description: "How to write a connector from documentation of an API: the order of the tools and what to extract, with the manifest key each item becomes.",
        mime_type: MARKDOWN,
        text: Text::Fixed(include_str!(
            "../packaged/docs/operations/connector-from-documentation.md"
        )),
    },
    Resource {
        uri: clyote_core::resource_uri!("docs/reference/glossary.md"),
        name: "glossary.md",
        title: "Glossary",
        description: "One term for each concept of the product, and the terms not to use.",
        mime_type: MARKDOWN,
        text: Text::Fixed(include_str!("../packaged/docs/reference/glossary.md")),
    },
    Resource {
        uri: clyote_core::resource_uri!("mcp/output-schemas.json"),
        name: "output-schemas.json",
        title: "Result schemas",
        description: "The full JSON Schema of the structured result of every tool.",
        mime_type: SCHEMA,
        text: Text::Made(crate::tools::output_schema_catalog),
    },
];

/// The `resources/list` result.
pub(crate) fn list() -> Value {
    let resources: Vec<Value> = RESOURCES
        .iter()
        .map(|resource| {
            json!({
                "uri": resource.uri,
                "name": resource.name,
                "title": resource.title,
                "description": resource.description,
                "mimeType": resource.mime_type,
                "size": resource.text.get().len(),
            })
        })
        .collect();
    json!({ "resources": resources })
}

/// The `resources/read` result of `uri`, or `None` when no resource has it.
pub(crate) fn read(uri: &str) -> Option<Value> {
    let resource = RESOURCES.iter().find(|resource| resource.uri == uri)?;
    Some(json!({
        "contents": [{
            "uri": resource.uri,
            "mimeType": resource.mime_type,
            "text": resource.text.get(),
        }]
    }))
}
