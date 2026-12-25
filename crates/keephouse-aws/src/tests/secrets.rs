//! Passwords.

use keephouse_core::Error;
use secrecy::ExposeSecret as _;
use serde_json::json;

use crate::fake::Fake;

const PASSWORD: &str = "correct horse";

fn fake() -> Fake {
    let fake = Fake::default();
    let mut state = fake.lock();
    state.parameters.insert("/ch/admin", ("SecureString", PASSWORD));
    state.parameters.insert("/ch/plain", ("String", PASSWORD));
    for (name, secret) in [
        ("text", json!({ "SecretString": PASSWORD })),
        ("fields", json!({ "SecretString": json!({ "username": "x", "password": PASSWORD }).to_string() })),
        ("number", json!({ "SecretString": "123456" })),
        ("odd", json!({ "SecretString": json!({ "user": "x", "pass": PASSWORD }).to_string() })),
        ("binary", json!({ "SecretBinary": "Y29ycmVjdCBob3JzZQ==" })),
    ] {
        state.secrets.insert(name, secret);
    }
    drop(state);
    fake
}

#[tokio::test(start_paused = true)]
async fn passwords_are_read() {
    let aws = fake().aws();
    assert_eq!(aws.parameter("/ch/admin").await.unwrap().expose_secret(), PASSWORD);
    assert_eq!(aws.secret("text").await.unwrap().expose_secret(), PASSWORD);
    assert_eq!(aws.secret("fields").await.unwrap().expose_secret(), PASSWORD);
    assert_eq!(aws.secret("number").await.unwrap().expose_secret(), "123456");
}

#[tokio::test(start_paused = true)]
async fn what_is_no_password_is_an_error_that_does_not_show_it() {
    let aws = fake().aws();
    let results = [aws.parameter("/ch/plain").await, aws.secret("odd").await, aws.secret("binary").await];
    for result in results {
        let error = result.expect_err("no password");
        assert!(matches!(error, Error::Config(_)), "{error}");
        let text = format!("{error} {error:?}");
        assert!(!text.contains("horse") && !text.contains("Y29"), "{text}");
    }
    for missing in [aws.parameter("/ch/x").await, aws.secret("x").await] {
        assert!(matches!(missing, Err(Error::NotFound(_))));
    }
}

#[tokio::test(start_paused = true)]
async fn a_password_is_not_shown_by_accident() {
    let password = fake().aws().secret("text").await.unwrap();
    assert!(!format!("{password:?}").contains("horse"));
}

/// A proxy cuts the answer, or changes it. The SDK's own error quotes all of it.
#[tokio::test(start_paused = true)]
async fn an_answer_that_cannot_be_read_does_not_show_the_password() {
    let fake = fake();
    for (action, body) in [
        ("GetSecretValue", format!("{{\"SecretString\":\"{PASSWORD}\"")),
        ("GetSecretValue", format!("{{\"SecretString\":\"{PASSWORD}\",\"VersionStages\":7}}")),
        ("GetSecretValue", format!("{{\"SecretString\":\"{PASSWORD}\"horse}}")),
        ("GetParameter", format!("{{\"Parameter\":{{\"Type\":\"SecureString\",\"Value\":\"{PASSWORD}\"")),
    ] {
        fake.answer(action, 6, 200, &body);
        let result = if action == "GetParameter" {
            fake.aws().parameter("/ch/admin").await
        } else {
            fake.aws().secret("text").await
        };
        let error = result.expect_err("half an answer");
        let text = format!("{error} {error:?}");
        assert!(text.contains(action) && text.contains("HTTP status 200"), "{text}");
        assert!(!text.contains("correct") && !text.contains("horse") && !text.contains("'h'"), "{text}");
        fake.lock().forget_faults();
    }
}
