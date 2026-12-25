//! Reading passwords from Parameter Store and Secrets Manager.

use aws_sdk_ec2::error::ProvideErrorMetadata as _;
use aws_sdk_ssm::types::ParameterType;
use keephouse_core::{Error, Result};
use secrecy::SecretString;

use crate::Aws;
use crate::client::failed;

impl Aws {
    /// Read a `SecureString` parameter. Other types are refused, because everybody who may list
    /// parameters can read those.
    ///
    /// # Errors
    /// When it does not exist, is not a `SecureString`, or may not be read.
    pub async fn parameter(&self, name: &str) -> Result<SecretString> {
        let what = || format!("parameter {name} in Parameter Store");
        let found = self.ssm.get_parameter().name(name).with_decryption(true).send().await;
        let found = found.map_err(|e| match e.code() {
            Some("ParameterNotFound") => Error::NotFound(what()),
            _ => failed(format!("GetParameter {name}"), &e),
        })?;
        let parameter = found.parameter.ok_or_else(|| Error::NotFound(what()))?;
        if parameter.r#type() != Some(&ParameterType::SecureString) {
            return Err(Error::Config(format!("{} is not a SecureString. Store the password again as one", what())));
        }
        parameter.value.map(SecretString::from).ok_or_else(|| Error::NotFound(what()))
    }

    /// Read a secret. The AWS console stores a secret as a JSON object of fields; then the field
    /// `password` is the answer.
    ///
    /// # Errors
    /// When it does not exist, may not be read, or does not hold a password as text.
    pub async fn secret(&self, id: &str) -> Result<SecretString> {
        let what = || format!("secret {id} in Secrets Manager");
        let found = self.secrets.get_secret_value().secret_id(id).send().await;
        let found = found.map_err(|e| match e.code() {
            Some("ResourceNotFoundException") => Error::NotFound(what()),
            _ => failed(format!("GetSecretValue {id}"), &e),
        })?;
        let Some(text) = found.secret_string else {
            return Err(Error::Config(format!("{} is binary, not text", what())));
        };
        let Ok(serde_json::Value::Object(mut fields)) = serde_json::from_str(&text) else {
            return Ok(text.into());
        };
        match fields.remove("password") {
            Some(serde_json::Value::String(password)) => Ok(password.into()),
            _ => Err(Error::Config(format!("{} has no field `password` with a text in it", what()))),
        }
    }
}
