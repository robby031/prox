use anyhow::{Context, Result, ensure};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use std::sync::Arc;
use tokio_rustls::{TlsAcceptor, rustls};

pub fn load_tls_acceptor(cert: &str, key: &str) -> Result<TlsAcceptor> {
    let certs = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("failed to read cert: {cert}"))?
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(
        !certs.is_empty(),
        "cert file contains no certificates: {cert}"
    );
    let key =
        PrivateKeyDer::from_pem_file(key).with_context(|| format!("failed to read key: {key}"))?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()?
        .with_no_client_auth()
        .with_single_cert(certs, key)?;
    Ok(TlsAcceptor::from(Arc::new(config)))
}

pub fn load_backend_ca(cert: &str) -> Result<Vec<CertificateDer<'static>>> {
    let certs = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("failed to read backend CA: {cert}"))?
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(
        !certs.is_empty(),
        "backend CA contains no certificates: {cert}"
    );
    Ok(certs)
}
