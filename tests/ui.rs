#[test]
fn wrong_parameter_type_points_to_registration() {
    trybuild::TestCases::new().compile_fail("tests/ui/wrong_handler.rs");
}
