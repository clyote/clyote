//! "Only what is new", beside streams that can only be read in full. Appending those would add all
//! their rows again on every run: where each stream may say its write mode their rows are
//! replaced, else the Pipeline is made of the streams that can, and the command for the others is
//! printed.
use super::super::selection::Chosen;
use super::CreateArgs;
use super::database::TableRead;

/// The streams of `chosen` to write `overwrite` on their own, and what is said of those that were
/// taken out of `chosen`, `tables` and the flags. `replaces` is whether the destination replaces
/// the rows of one stream beside the others; `answered` whether a person chose it at the question,
/// which names every stream that cannot; `command` writes the flags that make a Pipeline.
pub(super) fn settle(
    args: &mut CreateArgs,
    id: &str,
    chosen: &mut Vec<Chosen>,
    tables: &mut Vec<TableRead>,
    replaces: bool,
    answered: bool,
    command: impl FnOnce(&CreateArgs) -> String,
) -> (Vec<usize>, Option<String>) {
    let whole = |item: &Chosen| item.mode == "full_refresh";
    let mixed = chosen.iter().any(whole) && !chosen.iter().all(whole);
    if args.mode.as_deref() != Some("incremental") || args.write_mode.is_some() || !mixed {
        return (Vec::new(), None);
    }
    if replaces {
        let replaced = (0..chosen.len())
            .filter(|index| whole(&chosen[*index]))
            .collect();
        return (replaced, None);
    }
    // A stream somebody named to be read in full stays.
    let out: Vec<bool> = chosen
        .iter()
        .enumerate()
        .map(|(index, item)| {
            let named = args.stream.get(index);
            whole(item)
                && (answered || !named.is_some_and(|request| request.ends_with(":full_refresh")))
        })
        .collect();
    let names: Vec<String> = chosen
        .iter()
        .zip(&out)
        .filter(|(_, out)| **out)
        .map(|(item, _)| match &item.stream.namespace {
            Some(namespace) => format!("{namespace}/{}", item.stream.name),
            None => item.stream.name.clone(),
        })
        .collect();
    if names.is_empty() {
        return (Vec::new(), None);
    }
    let mut taken = out.iter();
    chosen.retain(|_| taken.next() != Some(&true));
    let mut taken = out.iter();
    tables.retain(|_| taken.next() != Some(&true));
    let mut taken = out.iter();
    args.stream.retain(|_| taken.next() != Some(&true));
    let said = format!(
        "Warning: left out, so that no run adds their rows again: {}. They cannot read only what is new, and this destination writes one way for a whole pipeline. For them: ",
        names.join(", ")
    );
    let other = CreateArgs {
        name: Some(format!("{id}-full")),
        stream: names,
        stream_path: None,
        mode: None,
        cursor: Vec::new(),
        force: false,
        ..args.clone()
    };
    (Vec::new(), Some(said + &command(&other)))
}
