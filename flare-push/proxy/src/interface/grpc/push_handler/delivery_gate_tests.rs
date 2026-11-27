#[test]
fn refusal_reason_becomes_unavailable_and_absence_allows_enqueue() {
    fn gate(refusal: Option<&str>) -> Result<(), tonic::Status> {
        match refusal {
            None => Ok(()),
            Some(reason) => Err(tonic::Status::unavailable(reason)),
        }
    }
    let refused = gate(Some("Push Proxy is paused")).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unavailable);
    assert!(gate(None).is_ok());
}
