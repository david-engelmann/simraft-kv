#![no_main]
#![forbid(unsafe_code)]

use libfuzzer_sys::fuzz_target;
use simraft_core::Node;

fuzz_target!(|data: &[u8]| {
    if let Ok(node) = Node::restore_state(data) {
        let reencoded = node.snapshot_state();
        assert_eq!(reencoded.as_slice(), data);
        let round_trip = Node::restore_state(&reencoded).expect("re-encoded node must restore");
        assert_eq!(round_trip, node);
    }
});
