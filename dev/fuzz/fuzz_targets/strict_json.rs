#![no_main]

use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    clyote_core::fuzz_api::strict_json(data);
});
