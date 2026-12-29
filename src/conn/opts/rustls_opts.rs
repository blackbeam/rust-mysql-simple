#![cfg(feature = "rustls")]

use rustls::pki_types::{
    pem::{self, PemObject},
    CertificateDer, PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer, PrivateSec1KeyDer,
};

use std::{borrow::Cow, io, path::Path};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ClientIdentity {
    cert_chain_path: Cow<'static, Path>,
    priv_key_path: Cow<'static, Path>,
}

impl ClientIdentity {
    /// Creates new identity.
    ///
    /// `cert_chain_path` - path to a certificate chain (in PEM or DER)
    /// `priv_key_path` - path to a private key (in DER or PEM) (it'll take the first one)
    pub fn new<T, U>(cert_chain_path: T, priv_key_path: U) -> Self
    where
        T: Into<Cow<'static, Path>>,
        U: Into<Cow<'static, Path>>,
    {
        Self {
            cert_chain_path: cert_chain_path.into(),
            priv_key_path: priv_key_path.into(),
        }
    }

    /// Sets the certificate chain path (in DER or PEM).
    pub fn with_cert_chain_path<T>(mut self, cert_chain_path: T) -> Self
    where
        T: Into<Cow<'static, Path>>,
    {
        self.cert_chain_path = cert_chain_path.into();
        self
    }

    /// Sets the private key path (in DER or PEM) (it'll take the first one).
    pub fn with_priv_key_path<T>(mut self, priv_key_path: T) -> Self
    where
        T: Into<Cow<'static, Path>>,
    {
        self.priv_key_path = priv_key_path.into();
        self
    }

    /// Returns the certificate chain path.
    pub fn cert_chain_path(&self) -> &Path {
        self.cert_chain_path.as_ref()
    }

    /// Returns the private key path.
    pub fn priv_key_path(&self) -> &Path {
        self.priv_key_path.as_ref()
    }

    pub(crate) fn load(
        &self,
    ) -> crate::Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
        let cert_data = std::fs::read(self.cert_chain_path.as_ref())?;
        let key_data = std::fs::read(self.priv_key_path.as_ref())?;

        Ok((parse_certs(cert_data)?, parse_private_key(key_data)?))
    }
}

/// Parses certificates out of `data`.
///
/// Returns every PEM-encoded certificate, or treats the whole `data` as a single DER-encoded
/// certificate if there are none.
pub(crate) fn parse_certs(data: Vec<u8>) -> io::Result<Vec<CertificateDer<'static>>> {
    let mut certs = CertificateDer::pem_slice_iter(&data)
        .collect::<Result<Vec<_>, _>>()
        .map_err(pem_error)?;

    if certs.is_empty() && !data.is_empty() {
        certs.push(CertificateDer::from(data));
    }

    Ok(certs)
}

/// Parses a private key out of `data`.
///
/// Looks for the first PEM-encoded PKCS#1 key, then PKCS#8, then SEC1. Treats the whole `data` as
/// a DER-encoded key if there are none.
fn parse_private_key(data: Vec<u8>) -> io::Result<PrivateKeyDer<'static>> {
    // `PrivateKeyDer::from_pem_slice` isn't used here because it takes the first key of any kind.
    if let Some(key) = first_pem_key::<PrivatePkcs1KeyDer<'static>>(&data)? {
        return Ok(key);
    }
    if let Some(key) = first_pem_key::<PrivatePkcs8KeyDer<'static>>(&data)? {
        return Ok(key);
    }
    if let Some(key) = first_pem_key::<PrivateSec1KeyDer<'static>>(&data)? {
        return Ok(key);
    }

    match PrivateKeyDer::try_from(data.as_slice()) {
        Ok(key) => Ok(key.clone_key()),
        Err(_) => Ok(PrivateKeyDer::Pkcs1(PrivatePkcs1KeyDer::from(data))),
    }
}

fn first_pem_key<T>(data: &[u8]) -> io::Result<Option<PrivateKeyDer<'static>>>
where
    T: PemObject + Into<PrivateKeyDer<'static>>,
{
    T::pem_slice_iter(data)
        .next()
        .transpose()
        .map(|key| key.map(Into::into))
        .map_err(pem_error)
}

/// Malformed PEM is reported as an [`io::Error`].
fn pem_error(e: pem::Error) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, e)
}

#[cfg(test)]
mod tests {
    use std::{io, path::Path};

    use rustls::pki_types::PrivateKeyDer;

    use super::{parse_certs, parse_private_key};
    use crate::ClientIdentity;

    // Bodies aren't valid DER, but PEM decoding doesn't look into them.
    const CERT_1: &str = "-----BEGIN CERTIFICATE-----\nAQEB\n-----END CERTIFICATE-----\n";
    const CERT_2: &str = "-----BEGIN CERTIFICATE-----\nAgIC\n-----END CERTIFICATE-----\n";
    const PKCS1: &str = "-----BEGIN RSA PRIVATE KEY-----\nAwMD\n-----END RSA PRIVATE KEY-----\n";
    const PKCS8: &str = "-----BEGIN PRIVATE KEY-----\nBAQE\n-----END PRIVATE KEY-----\n";
    const SEC1: &str = "-----BEGIN EC PRIVATE KEY-----\nBQUF\n-----END EC PRIVATE KEY-----\n";

    #[test]
    fn load_pkcs1() {
        let (_certs, key_pem) = ClientIdentity::new(
            Path::new("tests/client.crt"),
            Path::new("tests/client-key.pem"),
        )
        .load()
        .unwrap();
        assert!(matches!(key_pem, PrivateKeyDer::Pkcs1(_)));

        let (_certs, key_der) = ClientIdentity::new(
            Path::new("tests/client.crt"),
            Path::new("tests/client-key.pem"),
        )
        .load()
        .unwrap();
        assert!(matches!(key_der, PrivateKeyDer::Pkcs1(_)));

        assert_eq!(key_der, key_pem);
    }

    #[test]
    fn load_pkcs8() {
        let (_certs, key_der) = ClientIdentity::new(
            Path::new("tests/client.crt"),
            Path::new("tests/client-key.pkcs8.der"),
        )
        .load()
        .unwrap();
        assert!(matches!(key_der, PrivateKeyDer::Pkcs8(_)));

        let (_certs, key_pem) = ClientIdentity::new(
            Path::new("tests/client.crt"),
            Path::new("tests/client-key.pkcs8.pem"),
        )
        .load()
        .unwrap();
        assert!(matches!(key_pem, PrivateKeyDer::Pkcs8(_)));

        assert_eq!(key_der, key_pem);
    }

    #[test]
    fn parse_certs_reads_whole_chain() {
        // sections of other kinds and text between sections are skipped
        let pem = format!("subject=foo\n{CERT_1}{PKCS8}\nissuer=bar\n{CERT_2}");
        for pem in [pem.replace('\n', "\r\n"), pem.trim_end().into(), pem] {
            let certs = parse_certs(pem.into_bytes()).unwrap();
            assert_eq!(certs.len(), 2);
            assert_eq!(certs[0].as_ref(), [1, 1, 1]);
            assert_eq!(certs[1].as_ref(), [2, 2, 2]);
        }
    }

    #[test]
    fn parse_certs_falls_back_to_der() {
        let pem = std::fs::read("tests/client.crt").unwrap();
        let from_pem = parse_certs(pem).unwrap();
        assert_eq!(from_pem.len(), 1);

        let from_der = parse_certs(from_pem[0].to_vec()).unwrap();
        assert_eq!(from_der, from_pem);

        assert!(parse_certs(Vec::new()).unwrap().is_empty());
    }

    #[test]
    fn parse_private_key_prefers_pkcs1_then_pkcs8_then_sec1() {
        let parse = |pem: String| parse_private_key(pem.into_bytes()).unwrap();

        let key = parse(format!("{SEC1}{PKCS8}{PKCS1}"));
        assert!(matches!(key, PrivateKeyDer::Pkcs1(_)));
        assert_eq!(key.secret_der(), [3, 3, 3]);

        let key = parse(format!("{SEC1}{PKCS8}"));
        assert!(matches!(key, PrivateKeyDer::Pkcs8(_)));
        assert_eq!(key.secret_der(), [4, 4, 4]);

        let key = parse(format!("{CERT_1}{SEC1}"));
        assert!(matches!(key, PrivateKeyDer::Sec1(_)));
        assert_eq!(key.secret_der(), [5, 5, 5]);
    }

    #[test]
    fn malformed_pem_is_an_io_error() {
        for (pem, name) in [
            (CERT_1.replace("AQEB", "A*EB"), "bad base64"),
            (CERT_1.replace("-----END", "END"), "missing end marker"),
            (CERT_1.replacen("-----\n", "\n", 1), "bad begin marker"),
        ] {
            let err = parse_certs(pem.clone().into_bytes()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{name}");
            let err = parse_private_key(pem.into_bytes()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData, "{name}");
        }
    }
}
