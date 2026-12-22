//! What a database source warns about while it reads or checks. The run goes on, and the command
//! says each warning once, at its end.

use std::cell::RefCell;

thread_local! {
    static NOTED: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
}

/// Note a warning of the read this thread is executing, for [`take`]: names and counts, never a
/// value of a row.
pub fn note(warning: String) {
    NOTED.with(|noted| noted.borrow_mut().push(warning));
}

/// The warnings noted on this thread since the last take, taken.
pub fn take() -> Vec<String> {
    NOTED.with(|noted| std::mem::take(&mut *noted.borrow_mut()))
}
