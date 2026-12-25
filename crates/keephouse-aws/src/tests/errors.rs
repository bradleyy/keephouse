//! How failures of AWS read.

use aws_config::credential_process::CredentialProcessProvider;
use aws_sdk_ec2::config::SharedCredentialsProvider;
use aws_sdk_ec2::config::http::HttpResponse;
use aws_sdk_ec2::error::SdkError;
use aws_sdk_ec2::operation::describe_instances::DescribeInstancesError;
use keephouse_core::cloud::Cloud as _;
use keephouse_core::exec::{NodeExec as _, Script};
use keephouse_core::{ClusterName, Error};

use super::error;
use crate::Aws;
use crate::client::{failed, may_pass};
use crate::fake::{CLUSTER, Fake};

/// The first thing that a new user meets.
#[tokio::test]
async fn missing_credentials_are_said_in_plain_words() {
    let fake = Fake::with_cluster();
    let node = fake.node("ch-1a").await;
    let nobody = SharedCredentialsProvider::new(CredentialProcessProvider::new("exit 1".into()));
    let aws = Aws::new(&fake.config().into_builder().credentials_provider(nobody).build(), None);
    let text = error(aws.topology(&ClusterName::new(CLUSTER)).await);
    assert!(text.starts_with("cloud: DescribeInstances: there are no AWS credentials to use"), "{text}");
    assert!(
        text.contains("AWS_PROFILE")
            && !text.contains("DispatchFailure")
            && !text.contains("other")
            && text.len() < 400,
        "{text}"
    );
    // Nothing was sent, so a script did certainly not run.
    let result = aws.run(&node, &Script::new("x", "true")).await;
    assert!(matches!(&result, Err(Error::NotSent { message, .. }) if message.contains("credentials")), "{result:?}");
}

#[tokio::test(start_paused = true)]
async fn an_error_page_is_not_repeated() {
    let fake = Fake::with_cluster();
    fake.answer("DescribeInstances", 100, 502, "<html><body>proxy.corp.example says no</body></html>");
    let result = fake.aws().topology(&ClusterName::new(CLUSTER)).await;
    assert!(matches!(result, Err(Error::Cloud { retryable: true, .. })), "{result:?}");
    let text = error(result);
    assert!(text.contains("HTTP status 502") && text.contains("proxy") && !text.contains("corp.example"), "{text}");
}

#[test]
fn an_unreachable_aws_is_told_apart_from_a_bad_request() {
    use aws_sdk_ec2::error::ConnectorError;
    type Answer = SdkError<DescribeInstancesError, HttpResponse>;
    let offline: Answer = SdkError::dispatch_failure(ConnectorError::io("dns error: no such host".into()));
    let text = failed("DescribeInstances", &offline).to_string();
    assert_eq!(text, "cloud: DescribeInstances: AWS cannot be reached: io error: dns error: no such host");
    assert!(may_pass(&offline));
    // The same request would be as wrong the next time.
    let wrong: Answer = SdkError::construction_failure("the field X is missing");
    assert!(!may_pass(&wrong));
    let text = failed("DescribeInstances", &wrong).to_string();
    assert!(text.contains("the field X is missing"), "{text}");
}
