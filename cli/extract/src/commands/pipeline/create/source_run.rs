//! The Pipeline that `run source` makes, by the same way as `create pipeline`.
use super::{CreateArgs, SourceRequest, Stepping, Terminal, alone, create, fill, print_problems};
use clyote_runtime::exit::EXIT_NOT_STARTED;
use std::{io::IsTerminal, path::PathBuf, process::ExitCode};

/// The Pipeline `run source` makes: what `create pipeline NAME --source SOURCE --destination
/// local` writes, asking at a terminal for what must be filled. Its file, and what there is to
/// say of it.
pub(crate) fn of_run_source(
    request: &SourceRequest<'_>,
    json: bool,
) -> Result<(PathBuf, String), ExitCode> {
    let terminal = std::io::stdin().is_terminal() && crate::commands::ask_key::may_question();
    let mut args = CreateArgs::of_source(request, None);
    args.yes = request.yes || !terminal;
    args.settle_dir();
    if !args.yes
        && !json
        && let Some(asked) = &args.source
    {
        args.from_sample = crate::commands::samples::source::remembered(asked, &args.dir)
            .map(|(day, given)| alone::FromSample { day, given });
    }
    let mut at_terminal = Terminal;
    let mut stepping = Stepping::new(&mut at_terminal);
    let outcome = loop {
        let outcome = create(args.clone(), &mut stepping, terminal);
        if !stepping.again() {
            break outcome;
        }
    };
    match outcome {
        Ok(done) => {
            let mut said = String::new();
            for line in done.warnings.iter().chain(&done.experimental) {
                said.push_str(line);
                said.push('\n');
            }
            said.push_str(&fill::to_fill_lines(&done));
            Ok((done.dir.join(&done.pipeline), said))
        }
        Err(problems) => {
            print_problems(&problems, json);
            Err(ExitCode::from(EXIT_NOT_STARTED))
        }
    }
}
