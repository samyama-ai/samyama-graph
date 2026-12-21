#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| samyama_fuzz::checks::sgsnap(data));
