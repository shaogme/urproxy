use std::collections::HashSet;

use urproxy_io::{BufferPath, Capabilities, EngineChoice, OperatingMode};

#[test]
fn strict_ring_never_becomes_epoll_and_numbers_do_not_prove_availability() {
    for choice in [EngineChoice::Uring, EngineChoice::Epoll, EngineChoice::Auto] {
        assert!(!choice.permits(None));
    }
    assert!(!EngineChoice::Uring.permits(Some(OperatingMode::Epoll)));
    for path in [BufferPath::Pool, BufferPath::Provided] {
        assert!(EngineChoice::Uring.permits(Some(OperatingMode::Ring(path))));
        assert!(EngineChoice::Auto.permits(Some(OperatingMode::Ring(path))));
        assert!(!EngineChoice::Epoll.permits(Some(OperatingMode::Ring(path))));
    }
    assert!(EngineChoice::Auto.permits(Some(OperatingMode::Epoll)));
    let unique: HashSet<_> = Capabilities::required_operations()
        .iter()
        .map(|op| op.opcode)
        .collect();
    assert_eq!(unique.len(), 7);
}
