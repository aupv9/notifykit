//! rustls client configuration: the public web roots (webpki-roots, so the
//! image needs no CA bundle), plus an optional private CA from a PEM file.

use std::sync::Arc;

use rustls::{
    ClientConfig, RootCertStore,
    pki_types::{CertificateDer, pem::PemObject},
};

use crate::KafkaTls;

#[derive(Debug, thiserror::Error)]
pub(crate) enum TlsError {
    #[error("reading the Kafka CA file: {0}")]
    Pem(#[from] rustls::pki_types::pem::Error),
    #[error(transparent)]
    Rustls(#[from] rustls::Error),
}

pub(crate) fn client_config(tls: &KafkaTls) -> Result<Arc<ClientConfig>, TlsError> {
    let mut roots = RootCertStore::empty();
    roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    if let Some(path) = &tls.ca_file {
        for certificate in CertificateDer::pem_file_iter(path)? {
            roots.add(certificate?)?;
        }
    }
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(Arc::new(config))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn builds_with_the_web_roots_and_rejects_a_missing_ca_file() {
        assert!(client_config(&KafkaTls::default()).is_ok());
        let missing = KafkaTls {
            ca_file: Some("/nonexistent/ca.pem".into()),
        };
        assert!(client_config(&missing).is_err());
    }
}
