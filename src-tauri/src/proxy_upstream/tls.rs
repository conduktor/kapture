//! TLS wrapper for the upstream Kafka connection.
//!
//! The Kapture proxy listener is plain TCP — only the proxy ↔ broker
//! hop gets wrapped in TLS, performed before any SASL handshake so the
//! credentials never travel in the clear. This module owns the rustls
//! plumbing (`ClientConfig` building, root-store setup, the optional
//! hostname-verification bypass) and exposes a single `wrap_tls`
//! helper that turns a raw `TcpStream` into a `TlsStream<TcpStream>`.

use std::sync::Arc;

use rustls::client::WebPkiServerVerifier;
use rustls::pki_types::pem::{self, PemObject};
use rustls::pki_types::{CertificateDer, ServerName};
use rustls::{CertificateError, ClientConfig, RootCertStore};
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

use super::UpstreamConnectError;

/// Why [`UpstreamTlsConfig::validate`] refuses the name waiver without
/// a CA file.
const NAME_WAIVER_NEEDS_A_CA: &str = "\"Skip hostname verification\" needs a CA certificate \
     path: without one, a certificate issued by any public CA, for any name, would be accepted";

/// TLS configuration for the proxy ↔ broker hop. The proxy listener
/// itself stays plaintext — only the upstream leg gets wrapped.
#[derive(Clone, Debug)]
pub struct UpstreamTlsConfig {
    /// Hostname for SNI + cert validation. Usually equals the upstream
    /// host but can differ when the broker advertises a hostname that
    /// doesn't match the connect host (corp DNS, k8s services, etc.).
    pub server_name: String,
    /// Optional path to a PEM file of certificates to trust. Each one
    /// is a CA for the certificates it signed, and is also trusted as
    /// the broker's own certificate when the broker presents exactly
    /// that one (a self-signed broker). When `None`, the Mozilla roots
    /// compiled into the binary (`webpki-roots`) are used; the roots of
    /// the operating system are never consulted.
    pub ca_path: Option<std::path::PathBuf>,
    /// Accept a certificate issued for another name than `server_name`
    /// (broker reached through an IP, a port-forward, a k8s service).
    /// Same meaning as an empty `ssl.endpoint.identification.algorithm`
    /// in a Kafka client: the certificate must still come from
    /// `ca_path`.
    ///
    /// It only means something with a `ca_path`. Against the public
    /// roots, waiving the name would accept any certificate any public
    /// CA issued to anyone, so without a `ca_path` the name is verified
    /// regardless and [`Self::validate`] refuses the combination.
    pub skip_hostname_verification: bool,
}

impl UpstreamTlsConfig {
    /// Refuse the one combination that reads as protected and is not.
    /// For the places where a configuration is submitted (GUI command,
    /// MCP tools), so that it is turned down in words rather than by a
    /// handshake that verifies more than was asked.
    ///
    /// # Errors
    /// The reason, as shown to the user.
    pub fn validate(&self) -> Result<(), String> {
        if self.skip_hostname_verification && self.ca_path.is_none() {
            return Err(NAME_WAIVER_NEEDS_A_CA.to_owned());
        }
        Ok(())
    }
}

pub(super) async fn wrap_tls(
    tcp: TcpStream,
    host: &str,
    port: u16,
    cfg: &UpstreamTlsConfig,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>, UpstreamConnectError> {
    let client_config = build_client_config(cfg)?;
    let connector = TlsConnector::from(Arc::new(client_config));
    // `ServerName::try_from` borrows when given a `&'static str`; the
    // owned-String form satisfies the lifetime requirement and matches
    // `pki_types::ServerName<'static>` (rustls 0.23).
    let server_name = ServerName::try_from(cfg.server_name.clone())
        .map_err(|e| UpstreamConnectError::TlsConfig(format!("invalid server_name: {e}")))?;
    connector
        .connect(server_name, tcp)
        .await
        .map_err(|err| UpstreamConnectError::TlsHandshake {
            host: host.to_owned(),
            port,
            err: describe_handshake_error(&err, cfg),
        })
}

/// These messages reach the UI. Three refusals are ones the user fixes
/// in the connection dialog or on the broker, so they say how.
fn describe_handshake_error(err: &std::io::Error, cfg: &UpstreamTlsConfig) -> String {
    let certificate_error = err
        .get_ref()
        .and_then(|inner| inner.downcast_ref::<rustls::Error>())
        .and_then(|tls| match tls {
            rustls::Error::InvalidCertificate(reason) => Some(reason),
            _ => None,
        });
    let advice = match certificate_error {
        Some(CertificateError::UnknownIssuer) => Some(cfg.ca_path.as_ref().map_or_else(
            || {
                "the broker's certificate is not signed by a public CA; for a self-signed or \
                 private-CA broker, set \"CA certificate path\" to its certificate or its CA"
                    .to_owned()
            },
            |path| {
                format!(
                    "the broker's certificate is not signed by a CA in {}",
                    path.display()
                )
            },
        )),
        // The chain builder's own refusals have no variant of their own
        // in rustls; their name is all there is to go by. Advice only:
        // should the name change, the plain error is shown.
        Some(CertificateError::Other(other)) => match other.0.to_string().as_str() {
            "CaUsedAsEndEntity" => Some(cfg.ca_path.as_ref().map_or_else(
                || {
                    "the broker presents a certificate marked as a CA (CA:TRUE, what \
                     `openssl req -x509` writes); set \"CA certificate path\" to that exact \
                     certificate to trust it"
                        .to_owned()
                },
                |path| {
                    format!(
                        "the broker presents a certificate marked as a CA (CA:TRUE, what \
                         `openssl req -x509` writes); it is trusted only when that exact \
                         certificate is in {}",
                        path.display()
                    )
                },
            )),
            "UnsupportedCertVersion" => Some(
                "the broker's certificate is X.509 version 1, which the TLS library cannot \
                 use, not even named in the CA file; reissue it as version 3 (any \
                 certificate with extensions, such as a subjectAltName)"
                    .to_owned(),
            ),
            _ => None,
        },
        _ => None,
    };
    let waiver = match (cfg.skip_hostname_verification, &cfg.ca_path) {
        (false, _) => None,
        (true, None) => {
            Some("\"Skip hostname verification\" was not applied: it needs a CA certificate path")
        }
        (true, Some(_)) => advice
            .is_some()
            .then_some("\"Skip hostname verification\" only waives the name check"),
    };
    let mut message = err.to_string();
    if let Some(advice) = advice {
        message.push_str(" — ");
        message.push_str(&advice);
    }
    if let Some(waiver) = waiver {
        message.push_str(" (");
        message.push_str(waiver);
        message.push(')');
    }
    message
}

fn build_client_config(cfg: &UpstreamTlsConfig) -> Result<ClientConfig, UpstreamConnectError> {
    let mut public_roots = RootCertStore::empty();
    public_roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    client_config_trusting(cfg, public_roots)
}

/// `public_roots` is what stands behind a configuration without a CA
/// file: the compiled-in Mozilla roots, a parameter so that a test can
/// put a CA of its own in that seat.
fn client_config_trusting(
    cfg: &UpstreamTlsConfig,
    public_roots: RootCertStore,
) -> Result<ClientConfig, UpstreamConnectError> {
    // rustls 0.23 requires a crypto provider to be installed before
    // building a `ClientConfig`. `default-features = false` + `ring`
    // does not auto-install the global default provider; we install it
    // exactly once per process via `Once`, idempotent on repeated calls
    // (e.g. across many tests in the same binary).
    install_default_crypto_provider();

    let Some(path) = &cfg.ca_path else {
        // rustls's own verifier, names included, whatever
        // `skip_hostname_verification` says: see that field.
        return Ok(ClientConfig::builder()
            .with_root_certificates(public_roots)
            .with_no_client_auth());
    };
    let CaFile {
        roots,
        certificates,
    } = load_ca_file(path)?;
    let roots = Arc::new(roots);
    let mut config = ClientConfig::builder()
        .with_root_certificates(Arc::clone(&roots))
        .with_no_client_auth();
    // Same roots and same provider as the verifier rustls just installed
    // above, wrapped for the two verdicts a CA file changes.
    let chain =
        WebPkiServerVerifier::builder_with_provider(roots, Arc::clone(config.crypto_provider()))
            .build()
            .map_err(|e| UpstreamConnectError::TlsConfig(format!("certificate verifier: {e}")))?;
    config
        .dangerous()
        .set_certificate_verifier(Arc::new(danger::CaFileVerifier {
            chain,
            pinned: certificates,
            any_name: cfg.skip_hostname_verification,
        }));
    Ok(config)
}

/// The CA file read both ways it is used: as trust anchors for chains,
/// and as the exact certificates a broker may present.
struct CaFile {
    roots: RootCertStore,
    certificates: Vec<CertificateDer<'static>>,
}

fn load_ca_file(path: &std::path::Path) -> Result<CaFile, UpstreamConnectError> {
    let pem = std::fs::read(path).map_err(|e| {
        UpstreamConnectError::TlsConfig(format!("read ca file {}: {e}", path.display()))
    })?;
    let mut roots = RootCertStore::empty();
    let mut certificates = Vec::new();
    for cert in CertificateDer::pem_reader_iter(pem.as_slice()) {
        let cert = cert.map_err(|e| {
            UpstreamConnectError::TlsConfig(format!("parse ca pem: {}", describe_pem_error(&e)))
        })?;
        roots
            .add(cert.clone())
            .map_err(|e| UpstreamConnectError::TlsConfig(format!("add ca cert: {e}")))?;
        certificates.push(cert);
    }
    if roots.is_empty() {
        return Err(UpstreamConnectError::TlsConfig(format!(
            "no certificates found in {}",
            path.display()
        )));
    }
    Ok(CaFile {
        roots,
        certificates,
    })
}

/// The trust anchors alone, as the CA-file tests have always read them.
#[cfg(test)]
fn load_ca_roots(path: &std::path::Path) -> Result<RootCertStore, UpstreamConnectError> {
    load_ca_file(path).map(|file| file.roots)
}

/// These messages reach the UI when a connection test fails.
/// `pem::Error`'s own `Display` prints the offending marker line as a
/// byte array; spell it out as text instead.
fn describe_pem_error(err: &pem::Error) -> String {
    match err {
        pem::Error::MissingSectionEnd { end_marker } => {
            format!(
                "section end {:?} missing",
                String::from_utf8_lossy(end_marker)
            )
        }
        pem::Error::IllegalSectionStart { line } => {
            format!("illegal section start: {:?}", String::from_utf8_lossy(line))
        }
        pem::Error::Base64Decode(detail) => detail.clone(),
        other => other.to_string(),
    }
}

pub fn install_default_crypto_provider() {
    static ONCE: std::sync::Once = std::sync::Once::new();
    ONCE.call_once(|| {
        // Ignore the result: another thread / test may have raced us
        // and installed it already, which is fine.
        let _ = rustls::crypto::ring::default_provider().install_default();
    });
}

mod danger {
    //! The one place that overrides a rustls verdict, isolated and easy
    //! to grep for.
    use std::sync::Arc;

    use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
    use rustls::client::{verify_server_name, WebPkiServerVerifier};
    use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
    use rustls::server::ParsedCertificate;
    use rustls::{
        CertificateError, DigitallySignedStruct, DistinguishedName, Error, SignatureScheme,
    };

    /// rustls's own verifier over the user's CA file, with two verdicts
    /// overridden.
    ///
    /// **The name**, when `any_name`. `WebPkiServerVerifier` validates
    /// the chain and the validity period first and the name last
    /// (rustls 0.23, `webpki/server_verifier.rs`), and webpki raises
    /// the name error from the name check only: a name error means
    /// every other check passed.
    ///
    /// **The issuer**, for a certificate that is byte for byte one of
    /// `pinned`. The user named that certificate, so nobody has to
    /// vouch for it: this is what lets in a self-signed broker whose
    /// certificate says `CA:TRUE`, which the chain builder refuses as
    /// an end entity. The pin answers that question and no other:
    ///
    ///  * the validity period still binds. webpki checks it before any
    ///    question of issuer (`verify_cert.rs`,
    ///    `check_issuer_independent_properties` runs first), so a
    ///    refusal that is not about validity means validity passed;
    ///  * the name still binds unless `any_name`, checked here since
    ///    the chain builder stopped before reaching it.
    ///
    /// Either way the handshake signature is rustls's to verify: the
    /// peer must hold the certificate's key, pinned or not.
    #[derive(Debug)]
    pub(super) struct CaFileVerifier {
        pub(super) chain: Arc<WebPkiServerVerifier>,
        pub(super) pinned: Vec<CertificateDer<'static>>,
        pub(super) any_name: bool,
    }

    const fn is_about_the_name(reason: &CertificateError) -> bool {
        matches!(
            reason,
            CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. }
        )
    }

    const fn is_about_validity(reason: &CertificateError) -> bool {
        matches!(
            reason,
            CertificateError::Expired
                | CertificateError::ExpiredContext { .. }
                | CertificateError::NotValidYet
                | CertificateError::NotValidYetContext { .. }
        )
    }

    impl ServerCertVerifier for CaFileVerifier {
        fn verify_server_cert(
            &self,
            end_entity: &CertificateDer<'_>,
            intermediates: &[CertificateDer<'_>],
            server_name: &ServerName<'_>,
            ocsp_response: &[u8],
            now: UnixTime,
        ) -> Result<ServerCertVerified, Error> {
            let refusal = match self.chain.verify_server_cert(
                end_entity,
                intermediates,
                server_name,
                ocsp_response,
                now,
            ) {
                Ok(verified) => return Ok(verified),
                Err(refusal) => refusal,
            };
            let Error::InvalidCertificate(reason) = &refusal else {
                return Err(refusal);
            };
            if is_about_the_name(reason) {
                return if self.any_name {
                    Ok(ServerCertVerified::assertion())
                } else {
                    Err(refusal)
                };
            }
            let pinned = self
                .pinned
                .iter()
                .any(|named| named.as_ref() == end_entity.as_ref());
            if !pinned || is_about_validity(reason) {
                return Err(refusal);
            }
            let certificate = ParsedCertificate::try_from(end_entity)?;
            if !self.any_name {
                verify_server_name(&certificate, server_name)?;
            }
            Ok(ServerCertVerified::assertion())
        }

        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            self.chain.verify_tls12_signature(message, cert, dss)
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> Result<HandshakeSignatureValid, Error> {
            self.chain.verify_tls13_signature(message, cert, dss)
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            self.chain.supported_verify_schemes()
        }

        fn requires_raw_public_keys(&self) -> bool {
            self.chain.requires_raw_public_keys()
        }

        fn root_hint_subjects(&self) -> Option<&[DistinguishedName]> {
            self.chain.root_hint_subjects()
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
#[allow(clippy::expect_used)]
#[allow(clippy::panic)]
mod tests {
    use std::io::Write;

    use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
    use tokio::io::AsyncReadExt;
    use tokio::net::TcpListener;
    use tokio_rustls::TlsAcceptor;

    use super::install_default_crypto_provider;
    use super::UpstreamTlsConfig;
    use crate::proxy_upstream::test_support;
    use crate::proxy_upstream::{
        open_upstream, UpstreamConnectError, UpstreamSaslConfig, UpstreamSaslMechanism,
    };

    /// Generate a self-signed cert + key with `localhost` in the SAN.
    /// Returns DER cert, PEM cert (for the user-CA test), and the
    /// `rustls`-ready private key.
    fn gen_self_signed() -> (CertificateDer<'static>, String, PrivateKeyDer<'static>) {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed(["localhost".to_owned()]).unwrap();
        let cert_pem = cert.pem();
        let cert_der = cert.der().clone();
        let key_der: PrivateKeyDer<'static> =
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(signing_key.serialize_der()));
        (cert_der, cert_pem, key_der)
    }

    /// Build a `TlsAcceptor` that serves the given self-signed cert.
    fn fake_tls_acceptor(
        cert_der: CertificateDer<'static>,
        key_der: PrivateKeyDer<'static>,
    ) -> TlsAcceptor {
        // Server-side also needs a crypto provider installed once.
        install_default_crypto_provider();
        let server_config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)
            .unwrap();
        TlsAcceptor::from(std::sync::Arc::new(server_config))
    }

    /// A self-signed broker is reached by handing its certificate over
    /// as the CA. "Skip hostname verification" on top of that only
    /// waives the name check; it no longer stands in for the CA.
    #[tokio::test]
    async fn open_upstream_with_tls_to_self_signed_fake_broker_succeeds() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (cert_der, cert_pem, key_der) = gen_self_signed();
        let acceptor = fake_tls_acceptor(cert_der, key_der);

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(tcp).await.unwrap();
            test_support::fake_broker_plain_sasl(&mut tls).await;
            let mut keep = [0u8; 1];
            let _ = tls.read(&mut keep).await;
        });

        let pem_file = ca_file(cert_pem.as_bytes());
        let tls_cfg = UpstreamTlsConfig {
            server_name: "localhost".to_owned(),
            ca_path: Some(pem_file.path().to_path_buf()),
            skip_hostname_verification: true,
        };
        let sasl = UpstreamSaslConfig {
            mechanism: UpstreamSaslMechanism::Plain,
            username: "alice".to_owned(),
            password: "s3cret".to_owned(),
        };

        let mut stream = open_upstream("127.0.0.1", port, Some(&tls_cfg), Some(&sasl))
            .await
            .unwrap();
        let mut buf = [0u8; 1];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"X", "post-handshake TLS stream must be clean");
        drop(stream);
        server.await.unwrap();
    }

    /// Same fake broker, but this time we hand `open_upstream` a
    /// user-supplied CA pem (the broker's self-signed cert acts as its
    /// own root) and require hostname verification to succeed against
    /// `localhost` (the SAN we baked into the cert).
    #[tokio::test]
    async fn open_upstream_with_tls_and_user_ca_validates_chain() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (cert_der, cert_pem, key_der) = gen_self_signed();
        let acceptor = fake_tls_acceptor(cert_der, key_der);

        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut tls = acceptor.accept(tcp).await.unwrap();
            test_support::fake_broker_plain_sasl(&mut tls).await;
            let mut keep = [0u8; 1];
            let _ = tls.read(&mut keep).await;
        });

        // Persist the CA pem to a temp file the way a Kapture user
        // would.
        let mut pem_file = tempfile::NamedTempFile::new().unwrap();
        pem_file.write_all(cert_pem.as_bytes()).unwrap();
        pem_file.flush().unwrap();

        let tls_cfg = UpstreamTlsConfig {
            server_name: "localhost".to_owned(),
            ca_path: Some(pem_file.path().to_path_buf()),
            skip_hostname_verification: false,
        };
        let sasl = UpstreamSaslConfig {
            mechanism: UpstreamSaslMechanism::Plain,
            username: "alice".to_owned(),
            password: "s3cret".to_owned(),
        };

        let mut stream = open_upstream("127.0.0.1", port, Some(&tls_cfg), Some(&sasl))
            .await
            .unwrap();
        let mut buf = [0u8; 1];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"X", "validated TLS stream must be clean");
        drop(stream);
        server.await.unwrap();
    }

    // ── "Skip hostname verification" ─────────────────────────────────
    // The option waives the name check and nothing else: the chain is
    // validated against the supplied CA, or the default roots, either way.

    /// A private CA (PEM) and a leaf it signed for `leaf_name`, valid
    /// over `validity` when given.
    fn ca_signed_leaf(
        leaf_name: &str,
        validity: Option<(i32, i32)>,
    ) -> (String, CertificateDer<'static>, PrivateKeyDer<'static>) {
        let ca_key = rcgen::KeyPair::generate().unwrap();
        let mut ca_params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        ca_params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "Kapture test CA");
        let ca_pem = ca_params.self_signed(&ca_key).unwrap().pem();
        let issuer = rcgen::Issuer::new(ca_params, ca_key);

        let leaf_key = rcgen::KeyPair::generate().unwrap();
        let mut leaf_params = rcgen::CertificateParams::new(vec![leaf_name.to_owned()]).unwrap();
        if let Some((from_year, to_year)) = validity {
            leaf_params.not_before = rcgen::date_time_ymd(from_year, 1, 1);
            leaf_params.not_after = rcgen::date_time_ymd(to_year, 1, 1);
        }
        let leaf = leaf_params.signed_by(&leaf_key, &issuer).unwrap();
        (
            ca_pem,
            leaf.der().clone(),
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(leaf_key.serialize_der())),
        )
    }

    /// Fake broker presenting `cert`. Resolves to `true` when a client
    /// finished the TLS handshake and handed over its SASL/PLAIN
    /// credentials, `false` when the client walked away from the handshake.
    async fn spawn_tls_broker(
        cert: CertificateDer<'static>,
        key: PrivateKeyDer<'static>,
    ) -> (u16, tokio::task::JoinHandle<bool>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let acceptor = fake_tls_acceptor(cert, key);
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let Ok(mut tls) = acceptor.accept(tcp).await else {
                return false;
            };
            test_support::fake_broker_plain_sasl(&mut tls).await;
            let mut keep = [0u8; 1];
            let _ = tls.read(&mut keep).await;
            true
        });
        (port, server)
    }

    /// Dial the fake broker with SASL/PLAIN credentials at stake.
    async fn dial(
        port: u16,
        server_name: &str,
        ca: Option<&tempfile::NamedTempFile>,
        skip_hostname_verification: bool,
    ) -> Result<crate::proxy_upstream::UpstreamStream, UpstreamConnectError> {
        let tls_cfg = UpstreamTlsConfig {
            server_name: server_name.to_owned(),
            ca_path: ca.map(|file| file.path().to_path_buf()),
            skip_hostname_verification,
        };
        let sasl = UpstreamSaslConfig {
            mechanism: UpstreamSaslMechanism::Plain,
            username: "svc-orders".to_owned(),
            password: "fixture-Passw0rd-do-not-leak".to_owned(),
        };
        open_upstream("127.0.0.1", port, Some(&tls_cfg), Some(&sasl)).await
    }

    /// The handshake error text of a refused connection. Takes the
    /// outcome with its stream already dropped, so a broker that was
    /// wrongly let in is not left waiting on it.
    fn handshake_refusal(outcome: Result<(), UpstreamConnectError>) -> String {
        match outcome {
            Ok(()) => panic!("expected the TLS handshake to be refused, it succeeded"),
            Err(UpstreamConnectError::TlsHandshake { err, .. }) => err,
            Err(other) => panic!("expected TlsHandshake, got {other:?}"),
        }
    }

    /// The user pins their company CA and ticks the box because the
    /// broker is reached through an IP or a port-forward. A server
    /// whose certificate that CA never signed is a man in the middle.
    #[tokio::test]
    async fn skip_hostname_verification_rejects_a_certificate_the_supplied_ca_did_not_sign() {
        let (pinned_ca_pem, _, _) = ca_signed_leaf("broker-1.corp.internal", None);
        let pinned_ca = ca_file(pinned_ca_pem.as_bytes());
        let (rogue_cert, _, rogue_key) = gen_self_signed();
        let (port, rogue) = spawn_tls_broker(rogue_cert, rogue_key).await;

        let outcome = dial(port, "broker-1.corp.internal", Some(&pinned_ca), true)
            .await
            .map(drop);
        let credentials_reached_the_rogue_server = rogue.await.unwrap();

        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("UnknownIssuer"), "{refusal}");
        assert!(
            refusal.contains(&format!(
                "not signed by a CA in {}",
                pinned_ca.path().display()
            )),
            "{refusal}"
        );
        assert!(!credentials_reached_the_rogue_server);
    }

    /// Same man in the middle, one step smarter: its certificate copies
    /// the pinned CA's subject name, so the issuer is found and only the
    /// signature gives it away.
    #[tokio::test]
    async fn skip_hostname_verification_rejects_a_certificate_forging_the_supplied_ca_name() {
        // Two unrelated self-signed certificates from the same helper
        // carry the same subject and different keys.
        let (_, pinned_ca_pem, _) = gen_self_signed();
        let pinned_ca = ca_file(pinned_ca_pem.as_bytes());
        let (rogue_cert, _, rogue_key) = gen_self_signed();
        let (port, rogue) = spawn_tls_broker(rogue_cert, rogue_key).await;

        let outcome = dial(port, "broker-1.corp.internal", Some(&pinned_ca), true)
            .await
            .map(drop);
        let credentials_reached_the_rogue_server = rogue.await.unwrap();

        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("BadSignature"), "{refusal}");
        assert!(!credentials_reached_the_rogue_server);
    }

    #[tokio::test]
    async fn skip_hostname_verification_accepts_a_ca_signed_certificate_for_another_name() {
        let (ca_pem, leaf, key) = ca_signed_leaf("kafka-0.kafka.svc", None);
        let ca = ca_file(ca_pem.as_bytes());
        let (port, broker) = spawn_tls_broker(leaf, key).await;

        let mut stream = dial(port, "localhost", Some(&ca), true).await.unwrap();
        let mut buf = [0u8; 1];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"X", "post-handshake TLS stream must be clean");
        drop(stream);
        assert!(broker.await.unwrap());
    }

    #[tokio::test]
    async fn ca_signed_certificate_for_another_name_is_rejected_when_hostnames_are_verified() {
        let (ca_pem, leaf, key) = ca_signed_leaf("kafka-0.kafka.svc", None);
        let ca = ca_file(ca_pem.as_bytes());
        let (port, broker) = spawn_tls_broker(leaf, key).await;

        let outcome = dial(port, "localhost", Some(&ca), false).await.map(drop);
        let credentials_reached_the_broker = broker.await.unwrap();

        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("not valid for name"), "{refusal}");
        assert!(!credentials_reached_the_broker);
    }

    /// Ticking the box used to be the way in for a self-signed broker.
    /// It is refused now, and the message says what replaces it.
    #[tokio::test]
    async fn skip_hostname_verification_rejects_a_self_signed_certificate_without_a_ca() {
        let (cert, _, key) = gen_self_signed();
        let (port, broker) = spawn_tls_broker(cert, key).await;

        let outcome = dial(port, "localhost", None, true).await.map(drop);
        let credentials_reached_the_broker = broker.await.unwrap();

        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("UnknownIssuer"), "{refusal}");
        assert!(refusal.contains("CA certificate path"), "{refusal}");
        assert!(!credentials_reached_the_broker);
    }

    /// Expired and issued for another name: the name is waived, the
    /// validity period is not.
    #[tokio::test]
    async fn skip_hostname_verification_rejects_an_expired_certificate() {
        let (ca_pem, leaf, key) = ca_signed_leaf("kafka-0.kafka.svc", Some((2019, 2020)));
        let ca = ca_file(ca_pem.as_bytes());
        let (port, broker) = spawn_tls_broker(leaf, key).await;

        let outcome = dial(port, "localhost", Some(&ca), true).await.map(drop);
        let credentials_reached_the_broker = broker.await.unwrap();

        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("certificate expired"), "{refusal}");
        assert!(!credentials_reached_the_broker);
    }

    // ── Pinned certificates, and who holds the key ───────────────────
    // A certificate that is, byte for byte, one of those in the CA file
    // is trusted as designated: no issuer is asked for. Its validity
    // period and its name are still checked, and whoever presents it
    // must still sign the handshake with its key.

    const VALID: Option<(i32, i32)> = None;

    /// A self-signed certificate that says `CA:TRUE`, the way
    /// `openssl req -x509` makes them: PEM, DER and key.
    fn self_signed_ca(
        name: &str,
        validity: Option<(i32, i32)>,
    ) -> (String, CertificateDer<'static>, PrivateKeyDer<'static>) {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(vec![name.to_owned()]).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, "dev broker");
        if let Some((from_year, to_year)) = validity {
            params.not_before = rcgen::date_time_ymd(from_year, 1, 1);
            params.not_after = rcgen::date_time_ymd(to_year, 1, 1);
        }
        let cert = params.self_signed(&key).unwrap();
        (
            cert.pem(),
            cert.der().clone(),
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        )
    }

    fn pem_of(cert: &CertificateDer<'_>) -> String {
        use base64::Engine as _;
        let body = base64::engine::general_purpose::STANDARD.encode(cert);
        format!("-----BEGIN CERTIFICATE-----\n{body}\n-----END CERTIFICATE-----\n")
    }

    /// Presents one certificate and signs with one key, whether or not
    /// the key is that certificate's.
    #[derive(Debug)]
    struct Presents(std::sync::Arc<rustls::sign::CertifiedKey>);

    impl rustls::server::ResolvesServerCert for Presents {
        fn resolve(
            &self,
            _client_hello: rustls::server::ClientHello<'_>,
        ) -> Option<std::sync::Arc<rustls::sign::CertifiedKey>> {
            Some(std::sync::Arc::clone(&self.0))
        }
    }

    /// Fake broker that presents `cert`, signs the handshake with `key`
    /// and speaks only `version`. Resolves like [`spawn_tls_broker`].
    async fn spawn_tls_broker_signing_with(
        cert: CertificateDer<'static>,
        key: &PrivateKeyDer<'static>,
        version: &'static rustls::SupportedProtocolVersion,
    ) -> (u16, tokio::task::JoinHandle<bool>) {
        install_default_crypto_provider();
        let signing_key = rustls::crypto::ring::sign::any_supported_type(key).unwrap();
        let certified = rustls::sign::CertifiedKey::new(vec![cert], signing_key);
        let config = rustls::ServerConfig::builder_with_protocol_versions(&[version])
            .with_no_client_auth()
            .with_cert_resolver(std::sync::Arc::new(Presents(std::sync::Arc::new(
                certified,
            ))));
        let acceptor = TlsAcceptor::from(std::sync::Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.unwrap();
            let Ok(mut tls) = acceptor.accept(tcp).await else {
                return false;
            };
            test_support::fake_broker_plain_sasl(&mut tls).await;
            let mut keep = [0u8; 1];
            let _ = tls.read(&mut keep).await;
            true
        });
        (port, server)
    }

    /// `openssl req -x509` writes `CA:TRUE` by default, and such a
    /// certificate is refused as an end entity by the chain builder.
    /// Named in the CA file, it is the broker the user designated.
    #[tokio::test]
    async fn certificate_marked_as_a_ca_is_accepted_when_it_is_the_one_in_the_ca_file() {
        for skip_hostname_verification in [false, true] {
            let (pem, cert, key) = self_signed_ca("localhost", VALID);
            let trusted = ca_file(pem.as_bytes());
            let (port, broker) = spawn_tls_broker(cert, key).await;

            let outcome = dial(
                port,
                "localhost",
                Some(&trusted),
                skip_hostname_verification,
            )
            .await
            .map(drop);

            assert!(
                outcome.is_ok(),
                "skip_hostname_verification={skip_hostname_verification}: {outcome:?}"
            );
            assert!(broker.await.unwrap());
        }
    }

    /// The pin is the certificate, not its subject: the same name on
    /// another key pair is another certificate.
    #[tokio::test]
    async fn another_certificate_with_the_subject_of_the_pinned_one_is_refused() {
        let (pinned_pem, _, _) = self_signed_ca("localhost", VALID);
        let trusted = ca_file(pinned_pem.as_bytes());
        let (_, lookalike, lookalike_key) = self_signed_ca("localhost", VALID);
        let (port, rogue) = spawn_tls_broker(lookalike, lookalike_key).await;

        let outcome = dial(port, "localhost", Some(&trusted), true)
            .await
            .map(drop);
        let credentials_reached_the_rogue_server = rogue.await.unwrap();

        assert!(outcome.is_err(), "the look-alike was accepted");
        assert!(!credentials_reached_the_rogue_server);
    }

    /// A leaf whose issuer is not in the file, named there itself.
    #[tokio::test]
    async fn leaf_certificate_named_in_the_ca_file_is_accepted_without_its_issuer() {
        let (_ca_pem, leaf, key) = ca_signed_leaf("localhost", VALID);
        let trusted = ca_file(pem_of(&leaf).as_bytes());
        let (port, broker) = spawn_tls_broker(leaf, key).await;

        let outcome = dial(port, "localhost", Some(&trusted), false)
            .await
            .map(drop);

        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(broker.await.unwrap());
    }

    /// The pin says which certificate, not for how long.
    #[tokio::test]
    async fn pinned_certificate_past_its_validity_is_refused() {
        let (pem, cert, key) = self_signed_ca("localhost", Some((2019, 2020)));
        let trusted = ca_file(pem.as_bytes());
        let (port, broker) = spawn_tls_broker(cert, key).await;

        let outcome = dial(port, "localhost", Some(&trusted), true)
            .await
            .map(drop);
        let credentials_reached_the_broker = broker.await.unwrap();

        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("certificate expired"), "{refusal}");
        assert!(!credentials_reached_the_broker);
    }

    /// The box keeps its one meaning for a pinned certificate too.
    #[tokio::test]
    async fn pinned_certificate_for_another_name_is_refused_unless_the_name_is_waived() {
        let (pem, cert, key) = self_signed_ca("kafka-0.kafka.svc", VALID);
        let trusted = ca_file(pem.as_bytes());

        let (port, broker) = spawn_tls_broker(cert.clone(), key.clone_key()).await;
        let outcome = dial(port, "localhost", Some(&trusted), false)
            .await
            .map(drop);
        let credentials_reached_the_broker = broker.await.unwrap();
        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("not valid for name"), "{refusal}");
        assert!(!credentials_reached_the_broker);

        let (port, broker) = spawn_tls_broker(cert, key).await;
        let outcome = dial(port, "localhost", Some(&trusted), true)
            .await
            .map(drop);
        assert!(outcome.is_ok(), "{outcome:?}");
        assert!(broker.await.unwrap());
    }

    /// A certificate is public: whoever watched one handshake can
    /// present it. Only the holder of its key can sign the next one.
    /// Both ways a certificate gets trusted, and both TLS versions.
    #[tokio::test]
    async fn certificate_presented_without_its_key_is_refused() {
        let (ca_pem, leaf, _leaf_key) = ca_signed_leaf("localhost", VALID);
        let (pinned_pem, pinned, _pinned_key) = self_signed_ca("localhost", VALID);
        let (_, _, someone_elses_key) = gen_self_signed();

        for (how_trusted, trusted_pem, presented) in [
            ("issued by the CA in the file", ca_pem, leaf),
            ("pinned in the file", pinned_pem, pinned),
        ] {
            let trusted = ca_file(trusted_pem.as_bytes());
            for version in [&rustls::version::TLS13, &rustls::version::TLS12] {
                let (port, thief) =
                    spawn_tls_broker_signing_with(presented.clone(), &someone_elses_key, version)
                        .await;

                let outcome = dial(port, "localhost", Some(&trusted), true)
                    .await
                    .map(drop);
                let credentials_reached_the_thief = thief.await.unwrap();

                assert!(
                    outcome.is_err() && !credentials_reached_the_thief,
                    "{how_trusted}, {version:?}: a handshake signed with another key was accepted"
                );
            }
        }
    }

    /// The same servers with the right key, so that the refusals above
    /// cannot be those of a server nobody could connect to.
    #[tokio::test]
    async fn certificate_presented_with_its_key_is_accepted_on_both_tls_versions() {
        for version in [&rustls::version::TLS13, &rustls::version::TLS12] {
            let (ca_pem, leaf, leaf_key) = ca_signed_leaf("localhost", VALID);
            let (pinned_pem, pinned, pinned_key) = self_signed_ca("localhost", VALID);
            for (trusted_pem, presented, key) in
                [(ca_pem, leaf, leaf_key), (pinned_pem, pinned, pinned_key)]
            {
                let trusted = ca_file(trusted_pem.as_bytes());
                let (port, broker) = spawn_tls_broker_signing_with(presented, &key, version).await;

                let outcome = dial(port, "localhost", Some(&trusted), true)
                    .await
                    .map(drop);

                assert!(outcome.is_ok(), "{version:?}: {outcome:?}");
                assert!(broker.await.unwrap());
            }
        }
    }

    /// A certificate marked as a CA that is not in the file is refused,
    /// and the message says what would get it accepted.
    #[tokio::test]
    async fn certificate_marked_as_a_ca_and_absent_from_the_ca_file_says_how_to_trust_it() {
        let (other_pem, _, _) = self_signed_ca("localhost", VALID);
        let other = ca_file(other_pem.as_bytes());
        for trusted in [None, Some(&other)] {
            let (_, cert, key) = self_signed_ca("localhost", VALID);
            let (port, broker) = spawn_tls_broker(cert, key).await;

            let outcome = dial(port, "localhost", trusted, false).await.map(drop);
            let credentials_reached_the_broker = broker.await.unwrap();

            let refusal = handshake_refusal(outcome);
            assert!(refusal.contains("marked as a CA"), "{refusal}");
            assert!(refusal.contains("that exact certificate"), "{refusal}");
            assert!(!credentials_reached_the_broker);
        }
    }

    /// X.509 version 1, valid until 2126; the key was thrown away. The
    /// TLS library reads v1 certificates as trust anchors only.
    const X509_V1_CERTIFICATE: &str = "-----BEGIN CERTIFICATE-----
MIIBPjCB5QIUTpGb+bH3l1rv7nXLSRzwjWmY0QgwCgYIKoZIzj0EAwIwITEfMB0G
A1UEAwwWa2FwdHVyZSB0ZXN0IHYxIGJyb2tlcjAgFw0yNjEyMDExNzE5NTFaGA8y
MTI2MTEwNzE3MTk1MVowITEfMB0GA1UEAwwWa2FwdHVyZSB0ZXN0IHYxIGJyb2tl
cjBZMBMGByqGSM49AgEGCCqGSM49AwEHA0IABJyazsN8M08L3cLDYKCKUsmyEyx7
uMbnZNColuXqdcvzKRlFR1bBqzm/W294RanK4rSNF6arkpoyojpqtff9XjcwCgYI
KoZIzj0EAwIDSAAwRQIgQ7/kLX1mz8FCuEU0cjFhSuE/e+d5INlrFV8e8Xso0g4C
IQCoCgYz4PkJJSIa/E6VB2acBBgwpp6Mi3lX8LnwvFy0+A==
-----END CERTIFICATE-----
";

    /// A version 1 certificate cannot be used even when it is the one
    /// in the CA file; the message says so instead of naming a parser
    /// error.
    #[tokio::test]
    async fn x509_version_1_certificate_is_refused_with_what_to_do() {
        use rustls::pki_types::pem::PemObject;

        let v1 = CertificateDer::from_pem_slice(X509_V1_CERTIFICATE.as_bytes()).unwrap();
        let trusted = ca_file(X509_V1_CERTIFICATE.as_bytes());
        let (_, _, any_key) = gen_self_signed();
        let (port, broker) =
            spawn_tls_broker_signing_with(v1, &any_key, &rustls::version::TLS13).await;

        let outcome = dial(port, "localhost", Some(&trusted), true)
            .await
            .map(drop);
        let credentials_reached_the_broker = broker.await.unwrap();

        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("X.509 version 1"), "{refusal}");
        assert!(refusal.contains("version 3"), "{refusal}");
        assert!(!credentials_reached_the_broker);
    }

    // ── The name waiver needs a CA file ──────────────────────────────

    /// Without a CA file the trust anchors are every public CA. A
    /// certificate one of them issued to someone else, for another
    /// name, is exactly what a man in the middle can obtain; the test
    /// CA sits in for the public roots.
    #[tokio::test]
    async fn name_is_not_waived_against_the_public_roots() {
        use rustls::pki_types::pem::PemObject;

        let (public_ca_pem, someone_elses_cert, key) = ca_signed_leaf("attacker.example", VALID);
        let mut public_roots = rustls::RootCertStore::empty();
        public_roots
            .add(CertificateDer::from_pem_slice(public_ca_pem.as_bytes()).unwrap())
            .unwrap();
        let (port, man_in_the_middle) = spawn_tls_broker(someone_elses_cert, key).await;
        let cfg = UpstreamTlsConfig {
            server_name: "broker-1.corp.internal".to_owned(),
            ca_path: None,
            skip_hostname_verification: true,
        };

        let config = super::client_config_trusting(&cfg, public_roots).unwrap();
        let tcp = tokio::net::TcpStream::connect(("127.0.0.1", port))
            .await
            .unwrap();
        let name = rustls::pki_types::ServerName::try_from(cfg.server_name.clone()).unwrap();
        let outcome = tokio_rustls::TlsConnector::from(std::sync::Arc::new(config))
            .connect(name, tcp)
            .await
            .map(drop);

        assert!(
            outcome
                .as_ref()
                .is_err_and(|err| err.to_string().contains("not valid for name")),
            "{outcome:?}"
        );
        assert!(!man_in_the_middle.await.unwrap());
    }

    #[test]
    fn name_waiver_without_a_ca_file_is_refused_as_a_configuration() {
        let config = |ca_path: Option<&str>, skip_hostname_verification| UpstreamTlsConfig {
            server_name: "localhost".to_owned(),
            ca_path: ca_path.map(std::path::PathBuf::from),
            skip_hostname_verification,
        };

        let refusal = config(None, true).validate().unwrap_err();

        assert!(refusal.contains("CA certificate path"), "{refusal}");
        assert!(refusal.contains("any public CA"), "{refusal}");
        assert_eq!(config(None, false).validate(), Ok(()));
        assert_eq!(config(Some("/ca.pem"), true).validate(), Ok(()));
        assert_eq!(config(Some("/ca.pem"), false).validate(), Ok(()));
    }

    /// The handshake-time message for the same combination, for callers
    /// that did not go through `validate`: it says the box did nothing.
    #[tokio::test]
    async fn name_waiver_that_was_not_applied_is_said_so_in_the_refusal() {
        let (cert, _, key) = gen_self_signed();
        let (port, broker) = spawn_tls_broker(cert, key).await;

        let outcome = dial(port, "localhost", None, true).await.map(drop);
        let credentials_reached_the_broker = broker.await.unwrap();

        let refusal = handshake_refusal(outcome);
        assert!(refusal.contains("was not applied"), "{refusal}");
        assert!(!credentials_reached_the_broker);
    }

    // ── CA file loading ──────────────────────────────────────────────
    // These pin what a user-supplied CA file is turned into, message
    // text included: the messages reach the UI when a connection test
    // fails, and the PEM parser underneath has changed hands once.

    /// A fresh self-signed certificate and its private key, both PEM.
    fn pem_pair(host: &str) -> (String, String) {
        let rcgen::CertifiedKey { cert, signing_key } =
            rcgen::generate_simple_self_signed([host.to_owned()]).unwrap();
        (cert.pem(), signing_key.serialize_pem())
    }

    fn ca_file(contents: &[u8]) -> tempfile::NamedTempFile {
        let mut file = tempfile::NamedTempFile::new().unwrap();
        file.write_all(contents).unwrap();
        file.flush().unwrap();
        file
    }

    fn root_count(contents: &[u8]) -> usize {
        let file = ca_file(contents);
        match super::load_ca_roots(file.path()) {
            Ok(store) => store.len(),
            Err(err) => panic!("expected roots, got {err}"),
        }
    }

    /// The `TlsConfig` message for a CA file that must be refused, with
    /// the temp path replaced by `<ca>` so it can be compared verbatim.
    fn rejection(contents: &[u8]) -> String {
        let file = ca_file(contents);
        match super::load_ca_roots(file.path()) {
            Ok(store) => panic!("expected a refusal, got {} root(s)", store.len()),
            Err(UpstreamConnectError::TlsConfig(message)) => {
                message.replace(&file.path().display().to_string(), "<ca>")
            }
            Err(other) => panic!("expected TlsConfig, got {other:?}"),
        }
    }

    const NO_CERTIFICATES: &str = "no certificates found in <ca>";

    #[test]
    fn ca_file_with_one_certificate_yields_one_root() {
        let (cert, _key) = pem_pair("localhost");
        assert_eq!(root_count(cert.as_bytes()), 1);
    }

    #[test]
    fn ca_file_with_several_certificates_yields_one_root_each() {
        let (first, _) = pem_pair("one.test");
        let (second, _) = pem_pair("two.test");
        let (third, _) = pem_pair("three.test");
        assert_eq!(root_count(format!("{first}{second}{third}").as_bytes()), 3);
        // No de-duplication: the same certificate twice is two roots.
        assert_eq!(root_count(format!("{first}{first}").as_bytes()), 2);
    }

    #[test]
    fn empty_ca_file_is_refused_for_having_no_certificates() {
        assert_eq!(rejection(b""), NO_CERTIFICATES);
        assert_eq!(rejection(b"\n\n  \n"), NO_CERTIFICATES);
    }

    #[test]
    fn text_without_pem_markers_is_refused_for_having_no_certificates() {
        assert_eq!(rejection(b"this is not a pem file\n"), NO_CERTIFICATES);
    }

    #[test]
    fn ca_file_holding_only_a_private_key_is_refused_for_having_no_certificates() {
        let (_cert, key) = pem_pair("localhost");
        assert!(key.starts_with("-----BEGIN PRIVATE KEY-----"));
        assert_eq!(rejection(key.as_bytes()), NO_CERTIFICATES);
    }

    #[test]
    fn private_key_next_to_a_certificate_is_skipped() {
        let (cert, key) = pem_pair("localhost");
        assert_eq!(root_count(format!("{key}{cert}").as_bytes()), 1);
    }

    #[test]
    fn prose_and_comments_around_certificates_are_skipped() {
        let (first, _) = pem_pair("one.test");
        let (second, _) = pem_pair("two.test");
        let bundle = format!("# Issuer: CN=one\n{first}\nprose between blocks\n{second}# end\n");
        assert_eq!(root_count(bundle.as_bytes()), 2);
    }

    #[test]
    fn crlf_line_endings_and_a_missing_final_newline_are_accepted() {
        let (cert, _) = pem_pair("localhost");
        assert_eq!(root_count(cert.replace('\n', "\r\n").as_bytes()), 1);
        assert_eq!(root_count(cert.trim_end().as_bytes()), 1);
    }

    #[test]
    fn certificate_with_corrupt_base64_is_a_parse_error() {
        let pem = b"-----BEGIN CERTIFICATE-----\n!!!not base64!!!\n-----END CERTIFICATE-----\n";
        assert_eq!(rejection(pem), "parse ca pem: InvalidCharacter(33)");
    }

    #[test]
    fn certificate_without_its_end_marker_is_a_parse_error() {
        let (cert, _) = pem_pair("localhost");
        let truncated = cert.replace("-----END CERTIFICATE-----", "");
        assert_eq!(
            rejection(truncated.as_bytes()),
            "parse ca pem: section end \"CERTIFICATE\" missing"
        );
    }

    #[test]
    fn malformed_begin_line_is_a_parse_error() {
        let (cert, _) = pem_pair("localhost");
        let broken = cert.replace("-----BEGIN CERTIFICATE-----", "-----BEGIN CERTIFICATE---");
        assert_eq!(
            rejection(broken.as_bytes()),
            "parse ca pem: illegal section start: \"-----BEGIN CERTIFICATE---\\n\""
        );
    }

    /// Fails closed: one good certificate does not make the file usable
    /// when a later block is corrupt.
    #[test]
    fn a_valid_certificate_does_not_excuse_a_corrupt_one_after_it() {
        let (cert, _) = pem_pair("localhost");
        let pem = format!("{cert}-----BEGIN CERTIFICATE-----\n!!!\n-----END CERTIFICATE-----\n");
        assert_eq!(
            rejection(pem.as_bytes()),
            "parse ca pem: InvalidCharacter(33)"
        );
    }

    #[test]
    fn certificate_block_that_is_not_a_certificate_is_refused_by_the_root_store() {
        // Well-formed PEM around base64 for "hello world".
        let pem = b"-----BEGIN CERTIFICATE-----\naGVsbG8gd29ybGQ=\n-----END CERTIFICATE-----\n";
        let message = rejection(pem);
        assert!(message.starts_with("add ca cert: "), "{message}");
    }

    #[test]
    fn missing_ca_file_is_reported_with_its_path() {
        let path = std::path::Path::new("/nonexistent-kapture-ca/ca.pem");
        match super::load_ca_roots(path) {
            Err(UpstreamConnectError::TlsConfig(message)) => assert!(
                message.starts_with("read ca file /nonexistent-kapture-ca/ca.pem: "),
                "{message}"
            ),
            other => panic!(
                "expected TlsConfig, got {:?}",
                other.map(|store| store.len())
            ),
        }
    }

    /// Shapes users do produce and the parser does not read as a
    /// certificate. Pinned so a parser change cannot alter them silently.
    #[test]
    fn pem_shapes_the_parser_does_not_recognise_yield_no_certificates() {
        let (cert, _) = pem_pair("localhost");
        let with_bom = format!("\u{feff}{cert}");
        let indented = format!("  {}", cert.replace('\n', "\n  "));
        let openssl_trusted = cert.replace("CERTIFICATE", "TRUSTED CERTIFICATE");
        for unrecognised in [with_bom, indented, openssl_trusted] {
            assert_eq!(rejection(unrecognised.as_bytes()), NO_CERTIFICATES);
        }
    }

    /// Self-signed cert, no user CA, verification on. The handshake
    /// MUST fail with `TlsHandshake` — proves we don't silently accept
    /// untrusted certs by default.
    #[tokio::test]
    async fn open_upstream_with_tls_rejects_untrusted_cert() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (cert_der, _pem, key_der) = gen_self_signed();
        let acceptor = fake_tls_acceptor(cert_der, key_der);

        // Server side may observe an aborted handshake — that's fine.
        tokio::spawn(async move {
            if let Ok((tcp, _)) = listener.accept().await {
                let _ = acceptor.accept(tcp).await;
            }
        });

        let tls_cfg = UpstreamTlsConfig {
            server_name: "localhost".to_owned(),
            ca_path: None,
            skip_hostname_verification: false,
        };
        match open_upstream("127.0.0.1", port, Some(&tls_cfg), None).await {
            Ok(_) => panic!("expected TlsHandshake error, got Ok"),
            Err(UpstreamConnectError::TlsHandshake { host, port: p, err }) => {
                assert_eq!(host, "127.0.0.1");
                assert_eq!(p, port);
                assert!(!err.is_empty(), "tls error message should not be empty");
            }
            Err(other) => panic!("expected TlsHandshake, got {other:?}"),
        }
    }
}
