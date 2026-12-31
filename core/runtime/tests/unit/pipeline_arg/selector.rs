use std::path::PathBuf;

use clyote_core::transform::Tool;
use serde_json::json;

use super::{Part, Places, Refused, Takes, choose, fill, part, split, split_after, stage_word};

struct Scratch(PathBuf);

impl Scratch {
    fn new(name: &str) -> Self {
        let directory =
            std::env::temp_dir().join(format!("selector-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory).unwrap();
        Self(directory)
    }

    fn pipeline(&self, name: &str, document: &str) -> PathBuf {
        let path = self
            .0
            .join(format!("project/pipelines/{name}/pipeline.yaml"));
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, document).unwrap();
        path
    }

    fn places(&self) -> Places {
        Places {
            project: self.0.join("project"),
            config: self.0.join("config-root"),
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

const ORDERS: &str = "kind: pipeline
streams:
  - name: items
  - name: both
  - name: daily
    namespace: public
transform:
  orders_clean:
    inputs:
      - items
  both:
    inputs:
      - items
";

#[test]
fn a_value_is_split_at_the_longest_pipeline_name() {
    let scratch = Scratch::new("split");
    scratch.pipeline("orders", ORDERS);
    scratch.pipeline("orders.v2", ORDERS);
    let places = scratch.places();
    let known = places.pipelines();
    for (value, expected) in [
        ("orders", ("orders", None)),
        ("orders.items", ("orders", Some("items"))),
        ("orders.v2", ("orders.v2", None)),
        ("orders.v2.items", ("orders.v2", Some("items"))),
        ("orders.extract.a.b", ("orders", Some("extract.a.b"))),
        ("orders.public/daily", ("orders", Some("public/daily"))),
        // A file that is not there stays a file, and a name nobody has stays whole.
        ("orders.yaml", ("orders.yaml", None)),
        ("ordres.items", ("ordres.items", None)),
    ] {
        assert_eq!(split(&places, &known, value), expected, "{value}");
    }
}

/// The MCP server checks one file and gives its child `FILE.PART`: a file of that whole name, or a
/// shorter one the value starts with, is another document.
#[test]
fn a_part_of_the_checked_file_is_never_another_file() {
    let scratch = Scratch::new("checked");
    let places = scratch.places();
    let folder = places.project.join("a.yaml.d");
    std::fs::create_dir_all(&folder).unwrap();
    let checked = folder.join("orders.yaml");
    let checked = checked.to_str().unwrap();
    for other in [
        checked.to_owned(),
        format!("{checked}.extract"),
        format!("{checked}.extract.x.yaml"),
        places.project.join("a.yaml").display().to_string(),
    ] {
        std::fs::write(other, ORDERS).unwrap();
    }
    for part in ["extract", "extract.x.yaml", "extract.x.yaml.y"] {
        assert_eq!(
            split_after(Some(checked), &format!("{checked}.{part}")),
            Some((checked, Some(part)))
        );
    }
    assert_eq!(split_after(Some(checked), checked), Some((checked, None)));
    // Any other value is read as before.
    for value in ["orders", &format!("{checked}x")] {
        assert_eq!(split_after(Some(checked), value), None);
    }
    assert_eq!(split_after(None, checked), None);
    assert_eq!(split_after(Some(""), ".extract"), None);
}

#[test]
fn a_word_names_a_step_a_stage_or_a_stream() {
    let document = json!({
        "streams": [{"name": "items"}, {"name": "both"}, {"name": "daily", "namespace": "public"}],
        "transform": {"orders_clean": {}, "both": {}},
    });
    let named = |text| part(&document, "orders", text);
    assert_eq!(named("extract"), Ok(Part::Extract));
    assert_eq!(named("transform"), Ok(Part::Tool(Tool::Transform)));
    assert_eq!(named("enrich"), Ok(Part::Tool(Tool::Enrich)));
    assert_eq!(
        named("orders_clean"),
        Ok(Part::Stage("orders_clean".to_owned()))
    );
    assert_eq!(named("items"), Ok(Part::Stream("items".to_owned())));
    assert_eq!(
        named("public/daily"),
        Ok(Part::Stream("public/daily".to_owned()))
    );
    assert_eq!(named("other"), Ok(Part::Word("other".to_owned())));
    assert_eq!(named("extract.both"), Ok(Part::Stream("both".to_owned())));
    assert_eq!(named("transform.both"), Ok(Part::Stage("both".to_owned())));
    assert_eq!(
        named("both"),
        Err(
            "`orders.both` is a stage and a stream: write `orders.transform.both` for the stage \
             or `orders.extract.both` for the stream."
                .to_owned()
        )
    );
}

#[test]
fn a_stage_named_like_a_step_is_said_in_full_unless_it_is_the_whole_step() {
    let alone = json!({"transform": {"transform": {}}});
    assert_eq!(
        part(&alone, "orders", "transform"),
        Ok(Part::Tool(Tool::Transform))
    );
    let beside = json!({"transform": {"transform": {}, "other": {}}});
    assert_eq!(
        part(&beside, "orders", "transform"),
        Err(
            "`orders.transform` is a stage and a step: write `orders.transform.transform` for \
             the stage."
                .to_owned()
        )
    );
}

/// What a hint writes for a stage always names the stage.
#[test]
fn a_stage_is_written_with_its_step_where_its_name_alone_means_something_else() {
    let document = json!({
        "streams": [{"name": "both"}, {"name": "notes"}],
        "transform": {"orders_clean": {}, "both": {}, "extract": {}},
        "enrich": {"notes": {}},
    });
    for (id, word) in [
        ("orders_clean", "orders_clean"),
        ("both", "transform.both"),
        ("extract", "transform.extract"),
        ("notes", "enrich.notes"),
    ] {
        assert_eq!(stage_word(&document, id), word);
        assert_eq!(
            part(&document, "orders", word),
            Ok(Part::Stage(id.to_owned()))
        );
    }
    let whole_step = json!({"transform": {"transform": {}}});
    assert_eq!(stage_word(&whole_step, "transform"), "transform.transform");
}

#[test]
fn a_pipeline_is_chosen_once_with_each_part_once() {
    let scratch = Scratch::new("choose");
    scratch.pipeline("orders", ORDERS);
    scratch.pipeline("customers", "kind: pipeline\n");
    let values: Vec<String> = [
        "orders.orders_clean",
        "customers",
        "orders.orders_clean",
        "orders.extract",
        "customers.items",
    ]
    .map(str::to_owned)
    .to_vec();
    let chosen = choose(&scratch.places(), &values).unwrap();
    let names: Vec<&str> = chosen.iter().map(|one| one.name.as_str()).collect();
    assert_eq!(names, ["orders", "customers"]);
    let parts: Vec<&Part> = chosen[0].parts.iter().map(|(part, _)| part).collect();
    assert_eq!(
        parts,
        [&Part::Stage("orders_clean".to_owned()), &Part::Extract]
    );
    // The whole pipeline, named beside a part of it, is the whole.
    assert!(chosen[1].parts.is_empty());

    let unknown = choose(&scratch.places(), &["ordres".to_owned()]).unwrap_err();
    assert_eq!(
        unknown,
        Refused::Unknown {
            name: "ordres".to_owned(),
            names: vec!["customers".to_owned(), "orders".to_owned()],
        }
    );
}

#[test]
fn a_step_with_two_stages_says_how_to_export_the_tables_of_both() {
    let scratch = Scratch::new("both-tables");
    scratch.pipeline(
        "orders",
        "kind: pipeline\ntransform:\n  a:\n    outputs:\n      one: {}\n  b:\n    outputs:\n      two: {}\n",
    );
    let chosen = choose(&scratch.places(), &["orders.transform".to_owned()])
        .unwrap()
        .remove(0);
    let (mut stage, mut stream) = (None, None);
    let takes = Takes::StageOrStream(&mut stage, &mut stream, Some(" --out x"));
    assert_eq!(
        fill(takes, &chosen, "export"),
        Err(
            "`orders.transform` names 2 stages: name one (orders.a, orders.b).\nTheir tables \
             together: clyote export pipeline orders.transformed --out x"
                .to_owned()
        )
    );
}
