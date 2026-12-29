use super::*;

#[test]
fn a_written_message_is_masked_and_on_one_line_also_under_protect() {
    let secrets = RunSecrets::default();
    secrets.hide("sk-live-0123456789");
    secrets.protect();
    let shown = secrets
        .written("Key sk-live-0123456789\treads no smaller window")
        .unwrap();
    assert!(!shown.as_str().contains("sk-live"), "{}", shown.as_str());
    assert!(!shown.as_str().contains('\t'), "{}", shown.as_str());
    assert!(shown.as_str().ends_with("reads no smaller window"));
}

#[test]
fn an_address_is_masked_and_not_given_where_a_mask_could_miss_a_value() {
    let page = "https://api.example.invalid/sk-live-0123456789/page";
    let secrets = RunSecrets::default();
    secrets.hide("sk-live-0123456789");
    let shown = secrets.address(page).unwrap();
    assert!(!shown.as_str().contains("sk-live"), "{}", shown.as_str());
    assert!(shown.as_str().ends_with("/page"), "{}", shown.as_str());

    let short = RunSecrets::default();
    short.hide_value(&serde_json::json!("{\"pin\":\"1234\"}"));
    assert!(
        short
            .address("https://api.example.invalid/1234/page")
            .is_none()
    );
    let number = RunSecrets::default();
    number.hide_value(&serde_json::json!("{\"pin\":123456}"));
    assert!(
        number
            .address("https://api.example.invalid/123456/page")
            .is_none()
    );
    let protects = RunSecrets::default();
    protects.protect();
    assert!(protects.address(page).is_none());
}

fn refused_answer(said: &str) -> HttpResponse {
    HttpResponse {
        status: 401,
        headers: Default::default(),
        body: serde_json::to_vec(&serde_json::json!({ "message": said })).unwrap(),
    }
}

fn request_with(headers: &[(&str, &str)]) -> HttpRequest {
    HttpRequest {
        url: "https://api.example.invalid/items".to_owned(),
        method: crate::execution::HttpMethod::Get,
        headers: headers
            .iter()
            .map(|(name, value)| ((*name).to_owned(), (*value).to_owned()))
            .collect(),
        body: None,
        json_rpc_id: None,
        transport: Default::default(),
    }
}

/// An answer may echo a secret in Base64 of the URL alphabet.
#[test]
fn the_url_form_of_base64_is_masked() {
    use base64::Engine as _;
    let secret = "key>>>???value-000001";
    let secrets = RunSecrets::default();
    secrets.hide(secret);
    for form in [
        base64::engine::general_purpose::URL_SAFE.encode(secret),
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(secret),
    ] {
        let shown = secrets
            .answer(
                &refused_answer(&format!("bad key {form} here")),
                &request_with(&[]),
            )
            .unwrap();
        assert!(!shown.as_str().contains(&form), "{}", shown.as_str());
    }
}

/// Every header of authentication is masked, not `Authorization` alone: by its name, or because it
/// holds a secret of the run. Any other header is quoted as the source says it.
#[test]
fn what_any_header_of_authentication_sent_is_masked() {
    let secrets = RunSecrets::default();
    secrets.hide("sk-live-0123456789");
    let request = request_with(&[
        ("X-Api-Key", "composite-Zm9vOmJhcg"),
        ("Cookie", "sid=cookievalue-4455; theme=dark"),
        ("X-Vendor", "v1 sk-live-0123456789 tail-7788"),
        ("Accept-Version", "2024-01-01"),
    ]);
    let said = "no: composite-Zm9vOmJhcg and cookievalue-4455 and v1 sk-live-0123456789 tail-7788 at 2024-01-01";
    let shown = secrets.answer(&refused_answer(said), &request).unwrap();
    for echoed in ["composite", "cookievalue", "sk-live", "tail-7788"] {
        assert!(!shown.as_str().contains(echoed), "{}", shown.as_str());
    }
    assert!(shown.as_str().contains("2024-01-01"), "{}", shown.as_str());
}

/// A JSON secret with a short field cannot be masked in an answer, so none is quoted. A message the
/// manifest writes out whole still is.
#[test]
fn no_answer_is_quoted_beside_a_json_secret_with_a_short_field() {
    for secret in [
        r#"{"user": "somebody@example.invalid", "pin": "123456"}"#,
        r#"{"user": "somebody@example.invalid", "pin": 123456}"#,
    ] {
        let secrets = RunSecrets::default();
        secrets.hide_value(&Value::String(secret.to_owned()));
        assert!(
            secrets
                .answer(&refused_answer("wrong pin 123456"), &request_with(&[]))
                .is_none()
        );
        assert!(secrets.written("Ask for a new pin").is_some());
    }
}
