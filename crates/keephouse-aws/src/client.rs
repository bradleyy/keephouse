//! How keephouse talks to AWS, and how it words what AWS answers.

use std::time::Duration;

use aws_config::retry::RetryConfig;
use aws_config::timeout::TimeoutConfig;
use aws_config::{BehaviorVersion, ConfigLoader, Region, SdkConfig};
use aws_sdk_ec2::config::http::HttpResponse;
use aws_sdk_ec2::error::{ProvideErrorMetadata, SdkError};
use aws_smithy_http_client::tls::{Provider, rustls_provider::CryptoMode};
use keephouse_core::{Error, NodeId, Result};

/// The SDK sets no limit on how long a call may take, so a connection that goes silent would hang
/// forever.
pub(crate) fn timeouts() -> TimeoutConfig {
    TimeoutConfig::builder()
        .connect_timeout(Duration::from_secs(5))
        .operation_attempt_timeout(Duration::from_secs(30))
        .operation_timeout(Duration::from_secs(120))
        .build()
}

/// EC2 and SSM throttle readily. The SDK waits longer after each attempt.
pub(crate) fn retries() -> RetryConfig {
    RetryConfig::standard().with_max_attempts(6)
}

pub(crate) async fn load(region: Option<&str>) -> Result<SdkConfig> {
    let http = aws_smithy_http_client::Builder::new().tls_provider(Provider::Rustls(CryptoMode::Ring)).build_https();
    let loader: ConfigLoader = aws_config::defaults(BehaviorVersion::latest())
        .http_client(http)
        .timeout_config(timeouts())
        .retry_config(retries());
    let loader = match region {
        Some(region) => loader.region(Region::new(region.to_owned())),
        None => loader,
    };
    let config = loader.load().await;
    if config.region().is_none() {
        return Err(Error::Config(
            "no AWS region is set: add `region` to the cluster in kh.toml, or set AWS_REGION".into(),
        ));
    }
    Ok(config)
}

/// Whether the same call may work later. The request may also have worked, and only its answer got
/// lost.
pub(crate) fn may_pass<E: ProvideErrorMetadata, R>(error: &SdkError<E, R>) -> bool {
    match error {
        SdkError::ServiceError(_) => match error.code() {
            None => true, // An error page from something in between, not from the service.
            Some(code) => {
                throttled(code)
                    || [
                        "ConcurrentTagAccess",
                        "HealthUnavailable",
                        "InternalError",
                        "InternalFailure",
                        "InternalServerError",
                        "ServiceUnavailable",
                        "Unavailable",
                    ]
                    .contains(&code)
            }
        },
        SdkError::ConstructionFailure(_) => false,
        _ => true,
    }
}

pub(crate) fn throttled(code: &str) -> bool {
    ["RequestLimitExceeded", "Throttling", "ThrottlingException", "TooManyRequestsException"].contains(&code)
}

/// Whether nothing was sent, because there was nothing to sign it with.
pub(crate) fn unsigned<E, R>(error: &SdkError<E, R>) -> bool {
    // The SDK does not let its type for this through. All of its texts have this word.
    matches!(error, SdkError::DispatchFailure(e) if e.as_connector_error().is_some_and(|e| causes(e).contains("credential")))
}

/// What an error and its causes say. Never their `Debug` form: it holds the whole answer of AWS, and
/// that may be a password.
fn causes(error: &dyn std::error::Error) -> String {
    let causes = std::iter::successors(Some(error), |e| e.source());
    causes.map(ToString::to_string).filter(|words| words != "other").collect::<Vec<_>>().join(": ")
}

/// Put an AWS error into words. `call` says what was attempted and on what, such as
/// `StopInstances i-0123`.
pub(crate) fn failed<E>(call: impl Into<String>, error: &SdkError<E, HttpResponse>) -> Error
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    // EC2 models no errors at all, so the code is the only thing that every service has.
    let message = match (error, error.code()) {
        (SdkError::ServiceError(_), Some(code)) => {
            let advice = match code {
                "UnauthorizedOperation" | "AccessDenied" | "AccessDeniedException" | "AuthFailure" => {
                    ". docs/iam.md lists the permissions that kh needs"
                }
                "IdempotentInstanceTerminated" => ". Start the operation again under a new id",
                "RequestExpired" | "ExpiredToken" | "ExpiredTokenException" => ". Sign in to AWS again",
                _ => "",
            };
            format!("{code}: {}{advice}", error.message().unwrap_or("AWS gave no reason"))
        }
        // Not even what is wrong with the answer: that can quote a letter of it.
        (SdkError::ServiceError(_) | SdkError::ResponseError(_), _) => {
            let status = error.raw_response().map_or(0, |answer| answer.status().as_u16());
            format!("the answer, with HTTP status {status}, is not what AWS sends. Look for a proxy in between")
        }
        (SdkError::DispatchFailure(e), _) => {
            let why = e.as_connector_error().map_or_else(String::new, |e| causes(e));
            if unsigned(error) {
                format!(
                    "there are no AWS credentials to use ({why}). Sign in to AWS, or set AWS_PROFILE to a profile that works"
                )
            } else {
                format!("AWS cannot be reached: {why}")
            }
        }
        _ => causes(error),
    };
    Error::Cloud { operation: call.into(), message, retryable: may_pass(error) }
}

/// [`failed`] for a call about one machine: AWS's ways to say "no such instance" become `NotFound`.
pub(crate) fn failed_on<E>(call: &str, id: &NodeId, error: &SdkError<E, HttpResponse>) -> Error
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    match error.code() {
        Some("InvalidInstanceID.NotFound" | "InvalidInstanceID.Malformed") => no_machine(id),
        _ => failed(format!("{call} {id}"), error),
    }
}

pub(crate) fn no_machine(id: &NodeId) -> Error {
    Error::NotFound(format!("machine {id}"))
}
