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

#[test]
fn a_direct_route_is_active_and_has_no_pod() {
    assert_eq!(
        crate::direct_route!("carrier"),
        "(carrier.execution_active AND carrier.execution_pod_name IS NULL)"
    );
}
