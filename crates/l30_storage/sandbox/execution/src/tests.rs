#[test]
fn names_the_pod_of_the_row_it_is_given() {
    assert_eq!(
        crate::k8s_execution!("carrier"),
        "carrier.execution_pod_name IS NOT NULL"
    );
}

#[test]
fn run_time_form_matches_the_macro() {
    assert_eq!(
        crate::k8s_execution("carrier"),
        crate::k8s_execution!("carrier")
    );
}
