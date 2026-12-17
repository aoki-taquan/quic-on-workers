//! Minimal HTTP/3 client for exercising the Worker.
//!
//!   h3-client [--insecure] [--connect IP:PORT] [--rebind] [--pause SECS] [-d BODY | --upload BYTES] URL
//!
//! With --rebind the request is sent twice on one connection, switching to a
//! new local UDP port in between to simulate the client changing address.
//! --upload streams that many bytes of filler as the request body.
//! --pause waits that long after switching before the second request.
//!
//! Prints status and headers to stderr and the response body to stdout.

use std::net::{SocketAddr, ToSocketAddrs};
use std::sync::Arc;

use bytes::{Buf, Bytes};
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use tokio::io::AsyncWriteExt;

type Error = Box<dyn std::error::Error + Send + Sync>;

#[derive(Debug)]
struct NoVerify(Arc<rustls::crypto::CryptoProvider>);

impl ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[tokio::main]
async fn main() -> Result<(), Error> {
    let mut insecure = false;
    let mut rebind = false;
    let mut pause = 0u64;
    let mut upload = 0usize;
    let mut connect: Option<String> = None;
    let mut body: Option<String> = None;
    let mut url: Option<String> = None;
    let mut args = std::env::args().skip(1);
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--insecure" | "-k" => insecure = true,
            "--rebind" => rebind = true,
            "--upload" => upload = args.next().and_then(|s| s.parse().ok()).unwrap_or(0),
            "--pause" => pause = args.next().and_then(|s| s.parse().ok()).unwrap_or(0),
            "--connect" => connect = args.next(),
            "-d" => body = args.next(),
            _ => url = Some(arg),
        }
    }
    let uri: http::Uri = url
        .ok_or("usage: h3-client [--insecure] [--connect IP:PORT] [-d BODY] URL")?
        .parse()?;
    let host = uri.host().ok_or("URL has no host")?.to_owned();
    let port = uri.port_u16().unwrap_or(443);
    let addr: SocketAddr = match connect {
        Some(addr) => addr
            .to_socket_addrs()?
            .next()
            .ok_or("bad --connect address")?,
        None => (host.as_str(), port)
            .to_socket_addrs()?
            .next()
            .ok_or("host did not resolve")?,
    };

    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let builder = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])?;
    let mut tls = if insecure {
        builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerify(provider)))
            .with_no_client_auth()
    } else {
        let mut roots = rustls::RootCertStore::empty();
        for cert in rustls_native_certs::load_native_certs().certs {
            let _ = roots.add(cert);
        }
        builder.with_root_certificates(roots).with_no_client_auth()
    };
    tls.alpn_protocols = vec![b"h3".to_vec()];

    let bind: SocketAddr = if addr.is_ipv6() {
        "[::]:0".parse()?
    } else {
        "0.0.0.0:0".parse()?
    };
    let mut endpoint = quinn::Endpoint::client(bind)?;
    endpoint.set_default_client_config(quinn::ClientConfig::new(Arc::new(
        quinn::crypto::rustls::QuicClientConfig::try_from(tls)?,
    )));

    let conn = endpoint.connect(addr, &host)?.await?;
    eprintln!("* QUIC connected to {addr} ({host})");
    let (mut driver, mut send_request) = h3::client::new(h3_quinn::Connection::new(conn)).await?;
    let drive = tokio::spawn(async move { std::future::poll_fn(|cx| driver.poll_close(cx)).await });

    let method = if body.is_some() || upload > 0 {
        "POST"
    } else {
        "GET"
    };
    let rounds = if rebind { 2 } else { 1 };
    for round in 0..rounds {
        if round > 0 {
            let socket = std::net::UdpSocket::bind(bind)?;
            eprintln!("* rebinding to {}", socket.local_addr()?);
            endpoint.rebind(socket)?;
            tokio::time::sleep(std::time::Duration::from_secs(pause)).await;
        }
        let request = http::Request::builder()
            .method(method)
            .uri(uri.clone())
            .body(())?;
        let (mut sender, mut stream) = send_request.send_request(request).await?.split();
        // Upload while reading: the server may answer (and stop reading)
        // before it has seen the whole request body.
        let body = body.clone();
        let uploading = tokio::spawn(async move {
            if let Some(body) = body {
                sender.send_data(Bytes::from(body)).await?;
            }
            let block = Bytes::from(vec![b'u'; 64 * 1024]);
            let mut remaining = upload;
            while remaining > 0 {
                let size = remaining.min(block.len());
                sender.send_data(block.slice(..size)).await?;
                remaining -= size;
            }
            sender.finish().await
        });

        let response = stream.recv_response().await?;
        eprintln!("< HTTP/3 {}", response.status());
        for (name, value) in response.headers() {
            eprintln!("< {name}: {}", value.to_str().unwrap_or("<binary>"));
        }
        let mut out = tokio::io::stdout();
        let mut total = 0usize;
        while let Some(mut chunk) = stream.recv_data().await? {
            total += chunk.remaining();
            out.write_all(&chunk.copy_to_bytes(chunk.remaining()))
                .await?;
        }
        out.flush().await?;
        eprintln!("* body: {total} bytes");
        if let Err(error) = uploading.await? {
            eprintln!("* upload ended early: {error}");
        }
    }

    drop(send_request);
    let _ = drive.await;
    endpoint.wait_idle().await;
    Ok(())
}
