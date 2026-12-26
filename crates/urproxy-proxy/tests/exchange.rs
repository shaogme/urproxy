use urproxy_contract::ConnSlot;
use urproxy_proxy::ExchangeId;

#[test]
fn sequential_exchanges_are_distinct_on_the_same_connection() {
    let id = ConnSlot::new(7).activate().unwrap();
    let a = ExchangeId::first(id);
    let b = a.successor().unwrap();
    assert_eq!(a.owner(), b.owner());
    assert_ne!(a.ordinal(), b.ordinal());
}
