use crate::config::l7::tls::TlsConfig;
use anyhow::{Context, Result, ensure};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject};
use rustls::server::{ClientHello, ResolvesServerCert, ResolvesServerCertUsingSni};
use rustls::sign::CertifiedKey;
use std::sync::Arc;
use tokio_rustls::{TlsAcceptor, rustls};

#[derive(Debug)]
struct SniResolver {
    default: Arc<CertifiedKey>,
    named: ResolvesServerCertUsingSni,
}

impl ResolvesServerCert for SniResolver {
    fn resolve(&self, client_hello: ClientHello<'_>) -> Option<Arc<CertifiedKey>> {
        self.named
            .resolve(client_hello)
            .or_else(|| Some(Arc::clone(&self.default)))
    }
}

fn load_cert_key(
    cert: &str,
    key: &str,
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
    let certs = CertificateDer::pem_file_iter(cert)
        .with_context(|| format!("failed to read cert: {cert}"))?
        .collect::<Result<Vec<_>, _>>()?;
    ensure!(
        !certs.is_empty(),
        "cert file contains no certificates: {cert}"
    );
    let key =
        PrivateKeyDer::from_pem_file(key).with_context(|| format!("failed to read key: {key}"))?;
    Ok((certs, key))
}

pub fn load_tls_acceptor(tls: &TlsConfig) -> Result<TlsAcceptor> {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let builder = rustls::ServerConfig::builder_with_provider(Arc::clone(&provider))
        .with_safe_default_protocol_versions()?
        .with_no_client_auth();
    let (certs, key) = load_cert_key(&tls.cert, &tls.key)?;
    let mut config = if tls.sni.is_empty() {
        builder.with_single_cert(certs, key)?
    } else {
        let default = Arc::new(CertifiedKey::from_der(certs, key, &provider)?);
        let mut named = ResolvesServerCertUsingSni::new();
        for (host, cert) in &tls.sni {
            let (certs, key) = load_cert_key(&cert.cert, &cert.key)?;
            let certified = CertifiedKey::from_der(certs, key, &provider)
                .with_context(|| format!("invalid TLS certificate for {host}"))?;
            named
                .add(host, certified)
                .with_context(|| format!("invalid SNI certificate for {host}"))?;
        }
        builder.with_cert_resolver(Arc::new(SniResolver { default, named }))
    };
    config.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::l7::tls::TlsCertificateConfig;
    use std::collections::HashMap;
    use tokio::net::{TcpListener, TcpStream};
    use tokio_rustls::TlsConnector;

    #[tokio::test]
    async fn selects_certificate_by_sni_and_uses_default_without_sni() {
        let dir = tempfile::tempdir().unwrap();
        let default = rcgen::generate_simple_self_signed(vec![
            "default.example.com".into(),
            "unknown.example.com".into(),
        ])
        .unwrap();
        let api = rcgen::generate_simple_self_signed(vec!["api.example.com".into()]).unwrap();
        let app = rcgen::generate_simple_self_signed(vec!["app.example.com".into()]).unwrap();

        let save = |name: &str, identity: &rcgen::CertifiedKey<rcgen::KeyPair>| {
            let cert = dir.path().join(format!("{name}.pem"));
            let key = dir.path().join(format!("{name}-key.pem"));
            std::fs::write(&cert, identity.cert.pem()).unwrap();
            std::fs::write(&key, identity.signing_key.serialize_pem()).unwrap();
            TlsCertificateConfig {
                cert: cert.to_str().unwrap().to_string(),
                key: key.to_str().unwrap().to_string(),
            }
        };
        let default_files = save("default", &default);
        let mut sni = HashMap::new();
        sni.insert("api.example.com".into(), save("api", &api));
        sni.insert("app.example.com".into(), save("app", &app));
        let tls = TlsConfig {
            cert: default_files.cert,
            key: default_files.key,
            sni,
            tls_handshake_timeout: 5,
        };
        let acceptor = load_tls_acceptor(&tls).unwrap();

        for (name, no_sni) in [
            ("api.example.com", false),
            ("app.example.com", false),
            ("unknown.example.com", false),
            ("default.example.com", true),
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let server = tokio::spawn({
                let acceptor = acceptor.clone();
                async move {
                    let (stream, _) = listener.accept().await.unwrap();
                    acceptor.accept(stream).await.unwrap();
                }
            });

            let mut roots = rustls::RootCertStore::empty();
            for identity in [&default, &api, &app] {
                roots
                    .add(CertificateDer::from(identity.cert.der().to_vec()))
                    .unwrap();
            }
            let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
            let mut config = rustls::ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_root_certificates(roots)
                .with_no_client_auth();
            config.enable_sni = !no_sni;
            let connector = TlsConnector::from(Arc::new(config));
            let stream = TcpStream::connect(addr).await.unwrap();
            let server_name = name.to_string().try_into().unwrap();
            connector.connect(server_name, stream).await.unwrap();
            server.await.unwrap();
        }

        let mut invalid = tls.clone();
        invalid.sni.insert(
            "wrong.example.com".into(),
            invalid.sni["api.example.com"].clone(),
        );
        assert!(load_tls_acceptor(&invalid).is_err());
    }
}
