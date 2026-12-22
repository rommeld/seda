#[test]
fn handler_contracts() {
    trybuild::TestCases::new().compile_fail("tests/ui/*.rs");
}
