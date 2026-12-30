//! AWS credential providers: static, environment, shared config, web identity (OIDC/IRSA),
//! and EC2 Instance Metadata Service v2 (IMDSv2).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use crate::xml::extract_tag;

/// Resolved AWS credentials for SigV4 signing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct S3Credentials {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

/// Source of S3 credentials.
pub trait CredentialsProvider: Send + Sync {
    fn credentials(&self) -> Result<S3Credentials, String>;
}

/// Static access key / secret key credentials (e.g. from a secret reference).
#[derive(Clone, Debug)]
pub struct StaticCredentials(pub S3Credentials);

impl StaticCredentials {
    pub fn new(
        access_key_id: impl Into<String>,
        secret_access_key: impl Into<String>,
        session_token: Option<String>,
    ) -> Self {
        Self(S3Credentials {
            access_key_id: access_key_id.into(),
            secret_access_key: secret_access_key.into(),
            session_token,
        })
    }
}

impl CredentialsProvider for StaticCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        Ok(self.0.clone())
    }
}

/// Credentials read from `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, and `AWS_SESSION_TOKEN`.
#[derive(Clone, Debug, Default)]
pub struct EnvCredentials;

impl CredentialsProvider for EnvCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        let access_key_id = std::env::var("AWS_ACCESS_KEY_ID")
            .map_err(|_| "AWS_ACCESS_KEY_ID not set".to_owned())?;
        let secret_access_key = std::env::var("AWS_SECRET_ACCESS_KEY")
            .map_err(|_| "AWS_SECRET_ACCESS_KEY not set".to_owned())?;
        if access_key_id.is_empty() || secret_access_key.is_empty() {
            return Err("empty AWS credentials in environment".to_owned());
        }
        let session_token = std::env::var("AWS_SESSION_TOKEN")
            .ok()
            .filter(|s| !s.is_empty());
        Ok(S3Credentials {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }
}

/// Credentials read from `~/.aws/credentials` (or `AWS_SHARED_CREDENTIALS_FILE`) and
/// `~/.aws/config` (or `AWS_CONFIG_FILE`) for `AWS_PROFILE` (default `"default"`).
#[derive(Clone, Debug, Default)]
pub struct SharedConfigCredentials {
    pub profile: Option<String>,
}

impl CredentialsProvider for SharedConfigCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        let profile = self
            .profile
            .clone()
            .or_else(|| std::env::var("AWS_PROFILE").ok())
            .filter(|s| !s.is_empty())
            .unwrap_or_else(|| "default".to_owned());

        for path in shared_files(|name| std::env::var(name).ok()) {
            if let Ok(contents) = std::fs::read_to_string(&path)
                && let Some(creds) = parse_ini_profile(&contents, &profile)
            {
                return Ok(creds);
            }
        }
        Err(format!(
            "no shared-config credentials for profile {profile}"
        ))
    }
}

/// The shared files to read, by the environment `var` answers: the ones it names, else the ones
/// under `HOME`. Without a `HOME` there are none under it: the path would be relative, and a file in
/// the working folder would give the keys.
fn shared_files(var: impl Fn(&str) -> Option<String>) -> Vec<PathBuf> {
    let folder = var("HOME")
        .filter(|home| !home.is_empty())
        .map(|home| PathBuf::from(home).join(".aws"));
    [
        ("AWS_SHARED_CREDENTIALS_FILE", "credentials"),
        ("AWS_CONFIG_FILE", "config"),
    ]
    .into_iter()
    .filter_map(|(named, file)| {
        var(named)
            .map(PathBuf::from)
            .or_else(|| folder.as_ref().map(|folder| folder.join(file)))
    })
    .collect()
}

fn parse_ini_profile(contents: &str, profile: &str) -> Option<S3Credentials> {
    let mut active = false;
    let mut values = BTreeMap::new();
    for raw_line in contents.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') || line.starts_with(';') {
            continue;
        }
        if line.starts_with('[') && line.ends_with(']') {
            let section = line[1..line.len() - 1].trim();
            let normalized = section.strip_prefix("profile ").unwrap_or(section).trim();
            active = normalized == profile;
            continue;
        }
        if active && let Some((k, v)) = line.split_once('=') {
            values.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
        }
    }
    let access_key_id = values.remove("aws_access_key_id")?;
    let secret_access_key = values.remove("aws_secret_access_key")?;
    let session_token = values.remove("aws_session_token");
    Some(S3Credentials {
        access_key_id,
        secret_access_key,
        session_token,
    })
}

/// How long one request of a sign-in may take. It is a limit of the whole request: the blocking
/// client reads a body on the calling thread, where a limit between two reads has no timer and
/// panics.
const STS_TIMEOUT: Duration = Duration::from_secs(10);
const METADATA_TIMEOUT: Duration = Duration::from_secs(2);

/// Web Identity credentials for Kubernetes service accounts (`AWS_WEB_IDENTITY_TOKEN_FILE`,
/// `AWS_ROLE_ARN`, `AWS_ROLE_SESSION_NAME`) using STS `AssumeRoleWithWebIdentity`.
#[derive(Clone, Debug, Default)]
pub struct WebIdentityCredentials;

impl CredentialsProvider for WebIdentityCredentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        let token_file = std::env::var("AWS_WEB_IDENTITY_TOKEN_FILE")
            .map_err(|_| "AWS_WEB_IDENTITY_TOKEN_FILE not set".to_owned())?;
        let role_arn =
            std::env::var("AWS_ROLE_ARN").map_err(|_| "AWS_ROLE_ARN not set".to_owned())?;
        let session_name =
            std::env::var("AWS_ROLE_SESSION_NAME").unwrap_or_else(|_| "clyote-s3".to_owned());
        let token = std::fs::read_to_string(&token_file)
            .map_err(|e| format!("failed to read web identity token file: {e}"))?;

        let region = std::env::var("AWS_REGION")
            .or_else(|_| std::env::var("AWS_DEFAULT_REGION"))
            .unwrap_or_else(|_| "us-east-1".to_owned());
        let sts_url = format!("https://sts.{region}.amazonaws.com/");
        let client = clyote_http::hardened_blocking_client(&clyote_http::HardenedOptions {
            connect_timeout: Some(Duration::from_secs(5)),
            ..clyote_http::HardenedOptions::https()
        })
        .map_err(|_| "failed to build STS HTTP client".to_owned())?;

        let form_body = url::form_urlencoded::Serializer::new(String::new())
            .append_pair("Action", "AssumeRoleWithWebIdentity")
            .append_pair("Version", "2011-06-15")
            .append_pair("RoleArn", role_arn.as_str())
            .append_pair("RoleSessionName", session_name.as_str())
            .append_pair("WebIdentityToken", token.trim())
            .finish();
        let resp = client
            .post(sts_url)
            .timeout(STS_TIMEOUT)
            .header("content-type", "application/x-www-form-urlencoded")
            .body(form_body)
            .send()
            .map_err(|e| format!("STS AssumeRoleWithWebIdentity failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!("STS returned status {}", resp.status()));
        }
        let body = resp
            .text()
            .map_err(|e| format!("failed to read STS response: {e}"))?;
        let access_key_id = extract_tag(&body, "AccessKeyId")
            .ok_or_else(|| "STS response missing AccessKeyId".to_owned())?;
        let secret_access_key = extract_tag(&body, "SecretAccessKey")
            .ok_or_else(|| "STS response missing SecretAccessKey".to_owned())?;
        let session_token = extract_tag(&body, "SessionToken");
        Ok(S3Credentials {
            access_key_id,
            secret_access_key,
            session_token,
        })
    }
}

/// EC2 Instance Metadata Service v2 (IMDSv2) credential provider.
#[derive(Clone, Debug, Default)]
pub struct ImdsV2Credentials;

impl CredentialsProvider for ImdsV2Credentials {
    fn credentials(&self) -> Result<S3Credentials, String> {
        instance_credentials("http://169.254.169.254")
    }
}

/// The credentials of the role that the metadata service at `service` answers with.
fn instance_credentials(service: &str) -> Result<S3Credentials, String> {
    let client = clyote_http::hardened_blocking_client(&clyote_http::HardenedOptions {
        https_only: false,
        connect_timeout: Some(METADATA_TIMEOUT),
        ..clyote_http::HardenedOptions::https()
    })
    .map_err(|_| "failed to build IMDSv2 client".to_owned())?;

    let token = client
        .put(format!("{service}/latest/api/token"))
        .timeout(METADATA_TIMEOUT)
        .header("X-aws-ec2-metadata-token-ttl-seconds", "21600")
        .send()
        .map_err(|e| format!("IMDSv2 token request failed: {e}"))?
        .text()
        .map_err(|e| format!("IMDSv2 token read failed: {e}"))?;

    let role = client
        .get(format!(
            "{service}/latest/meta-data/iam/security-credentials/"
        ))
        .timeout(METADATA_TIMEOUT)
        .header("X-aws-ec2-metadata-token", &token)
        .send()
        .map_err(|e| format!("IMDSv2 role list failed: {e}"))?
        .text()
        .map_err(|e| format!("IMDSv2 role read failed: {e}"))?;
    let role_name = role.lines().next().unwrap_or("").trim();
    if role_name.is_empty() {
        return Err("IMDSv2 returned no IAM role".to_owned());
    }

    let creds_text = client
        .get(format!(
            "{service}/latest/meta-data/iam/security-credentials/{role_name}"
        ))
        .timeout(METADATA_TIMEOUT)
        .header("X-aws-ec2-metadata-token", &token)
        .send()
        .map_err(|e| format!("IMDSv2 credentials request failed: {e}"))?
        .text()
        .map_err(|e| format!("IMDSv2 credentials read failed: {e}"))?;
    let creds_json: serde_json::Value = serde_json::from_str(&creds_text)
        .map_err(|e| format!("IMDSv2 credentials JSON parse failed: {e}"))?;

    let access_key_id = creds_json["AccessKeyId"]
        .as_str()
        .ok_or_else(|| "IMDSv2 missing AccessKeyId".to_owned())?
        .to_owned();
    let secret_access_key = creds_json["SecretAccessKey"]
        .as_str()
        .ok_or_else(|| "IMDSv2 missing SecretAccessKey".to_owned())?
        .to_owned();
    let session_token = creds_json["Token"].as_str().map(str::to_owned);
    Ok(S3Credentials {
        access_key_id,
        secret_access_key,
        session_token,
    })
}

/// Standard AWS credential chain: Environment -> Shared Config -> Web Identity -> IMDSv2.
#[derive(Clone, Debug, Default)]
pub struct DefaultCredentialsChain;

impl CredentialsProvider for DefaultCredentialsChain {
    fn credentials(&self) -> Result<S3Credentials, String> {
        if let Ok(c) = EnvCredentials.credentials() {
            return Ok(c);
        }
        if let Ok(c) = SharedConfigCredentials::default().credentials() {
            return Ok(c);
        }
        if let Ok(c) = WebIdentityCredentials.credentials() {
            return Ok(c);
        }
        ImdsV2Credentials.credentials()
    }
}

#[cfg(test)]
mod tests {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpListener;
    use std::path::PathBuf;

    use super::{instance_credentials, shared_files};

    /// Each answer has a body, which the calling thread reads.
    #[test]
    fn the_answers_of_the_metadata_service_are_read() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let service = format!("http://{}", listener.local_addr().unwrap());
        let server = std::thread::spawn(move || {
            let keys = r#"{"AccessKeyId":"id","SecretAccessKey":"key","Token":"session"}"#;
            for body in ["token", "reader", keys] {
                let (mut socket, _) = listener.accept().unwrap();
                let mut request = BufReader::new(socket.try_clone().unwrap());
                let mut line = String::new();
                while request.read_line(&mut line).unwrap() > 0 && !line.ends_with("\r\n\r\n") {}
                write!(
                    socket,
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        let credentials = instance_credentials(&service).expect("the role's credentials");
        server.join().unwrap();
        assert_eq!(credentials.access_key_id, "id");
        assert_eq!(credentials.secret_access_key, "key");
        assert_eq!(credentials.session_token.as_deref(), Some("session"));
    }

    #[test]
    fn without_a_home_no_file_of_the_working_folder_is_read() {
        assert!(shared_files(|_| None).is_empty());
        assert!(shared_files(|name| (name == "HOME").then(String::new)).is_empty());
        // A file the environment names is still read.
        let named =
            shared_files(|name| (name == "AWS_CONFIG_FILE").then(|| "/etc/clyote/aws".to_owned()));
        assert_eq!(named, [PathBuf::from("/etc/clyote/aws")]);
        let home = shared_files(|name| (name == "HOME").then(|| "/srv/account".to_owned()));
        assert_eq!(
            home,
            [
                PathBuf::from("/srv/account/.aws/credentials"),
                PathBuf::from("/srv/account/.aws/config")
            ]
        );
    }
}
