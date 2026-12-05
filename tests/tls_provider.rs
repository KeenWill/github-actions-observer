use std::sync::Arc;

#[test]
fn sqlx_verify_ca_and_http_can_select_the_default_provider() {
    // SQLx's verify-ca path constructs this verifier without an explicit provider.
    // Adding a second provider can panic here before certificate validation begins.
    let verifier =
        rustls::client::WebPkiServerVerifier::builder(Arc::new(rustls::RootCertStore::empty()))
            .build();
    assert!(matches!(
        verifier,
        Err(rustls::client::VerifierBuilderError::NoRootAnchors)
    ));
    reqwest::Client::builder().build().unwrap();
}
