//! The line that says which variables a command took from `.env`: their names and the file, never a
//! value. A person at a terminal reads it as words and a log holds it as an event, so that a `.env`
//! a scheduled job finds in its folder shows there. `--quiet` lowers the level below it.

use std::io::IsTerminal;

use clyote_core::product::event;
use clyote_core::secrets::dotenv;
use serde_json::json;

use crate::{log, view};

/// Say what was taken from `.env` and not said yet.
pub fn say() {
    for (file, names) in dotenv::unsaid() {
        let listed = names.join(", ");
        let read = if view::for_people() || std::io::stderr().is_terminal() {
            clyote_core::home::shown(&file)
        } else {
            file.display().to_string()
        };
        let notice = format!("From .env: {listed} ({read})");
        let file = file.display().to_string();
        // A command with no view of its own, such as `ops`: a person there reads the words too.
        if !view::for_people() && !view::json_asked() && std::io::stderr().is_terminal() {
            if log::enabled("INFO") {
                eprintln!("{notice}");
            }
        } else {
            log::emit(&json!({
                "severity": "INFO",
                "event": event::DOTENV_USED,
                // Where the file is stays out of the message, which a collector receives.
                "message": format!("[INFO] From .env: {listed}"),
                "names": names,
                "file": file,
                "notice": notice,
            }));
        }
    }
}

/// Says at the end of a command what was taken and not said before.
pub struct SaidAtEnd;

impl Drop for SaidAtEnd {
    fn drop(&mut self) {
        say();
    }
}
