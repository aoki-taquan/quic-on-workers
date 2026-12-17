//! JavaScript bindings: one `QuicServer` per UDP flow.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::sync::Arc;

use js_sys::{Array, JsString, Object, Reflect, Uint8Array};
use wasm_bindgen::prelude::*;

use crate::server::{server_config, BodyRead, Server, TlsIdentity, CID_PREFIX_LEN};

thread_local! {
    /// TLS setup (and dev certificate generation) is reused across flows in an isolate.
    static CONFIG: RefCell<Option<Arc<quinn_proto::ServerConfig>>> = const { RefCell::new(None) };
}

fn config(
    cert_pem: Option<String>,
    key_pem: Option<String>,
) -> Result<Arc<quinn_proto::ServerConfig>, JsError> {
    CONFIG.with(|cell| {
        if let Some(config) = cell.borrow().as_ref() {
            return Ok(config.clone());
        }
        let identity = match (cert_pem, key_pem) {
            (Some(cert), Some(key)) => TlsIdentity::from_pem(&cert, &key),
            _ => TlsIdentity::self_signed(vec!["localhost".into()]),
        }
        .map_err(|e| JsError::new(&e))?;
        let config = server_config(identity).map_err(|e| JsError::new(&e))?;
        *cell.borrow_mut() = Some(config.clone());
        Ok(config)
    })
}

/// Normalise a client address (`ip:port`) to the form used for datagram
/// destinations, so the two can be compared as strings.
#[wasm_bindgen(js_name = canonicalAddress)]
pub fn canonical_address(address: &str) -> Option<String> {
    address.parse::<SocketAddr>().ok().map(|a| a.to_string())
}

#[wasm_bindgen]
pub struct QuicServer {
    inner: Server,
    destination: String,
}

#[wasm_bindgen]
impl QuicServer {
    /// `cid_prefix` (8 bytes) starts every connection ID this server issues.
    /// Without a certificate and key (PEM), a self-signed certificate for
    /// `localhost` is generated.
    #[wasm_bindgen(constructor)]
    pub fn new(
        cid_prefix: &[u8],
        cert_pem: Option<String>,
        key_pem: Option<String>,
    ) -> Result<QuicServer, JsError> {
        console_error_panic_hook::set_once();
        let cid_prefix: [u8; CID_PREFIX_LEN] = cid_prefix
            .try_into()
            .map_err(|_| JsError::new("connection ID prefix must be 8 bytes"))?;
        Ok(Self {
            inner: Server::new(config(cert_pem, key_pem)?, cid_prefix),
            destination: String::new(),
        })
    }

    /// Feed a datagram received from the client address `remote` (`ip:port`).
    pub fn recv(&mut self, remote: &str, datagram: &[u8]) {
        if let Ok(remote) = remote.parse::<SocketAddr>() {
            self.inner.recv(remote, datagram)
        }
    }

    #[wasm_bindgen(js_name = handleTimeout)]
    pub fn handle_timeout(&mut self) {
        self.inner.handle_timeout()
    }

    /// Milliseconds until `handleTimeout` must be called, or undefined.
    #[wasm_bindgen(js_name = nextTimeout)]
    pub fn next_timeout(&mut self) -> Option<f64> {
        self.inner.next_timeout().map(|d| d.as_secs_f64() * 1000.0)
    }

    #[wasm_bindgen(js_name = pollTransmit)]
    pub fn poll_transmit(&mut self) -> Option<Uint8Array> {
        let (destination, datagram) = self.inner.poll_transmit()?;
        self.destination = destination.to_string();
        Some(Uint8Array::from(datagram.as_slice()))
    }

    /// Client address (`ip:port`) the last polled datagram must be sent to.
    #[wasm_bindgen(js_name = transmitDestination)]
    pub fn transmit_destination(&self) -> String {
        self.destination.clone()
    }

    /// Returns `{ id, method, url, headers: [name, value][], remote }` or undefined.
    #[wasm_bindgen(js_name = pollRequest)]
    pub fn poll_request(&mut self) -> JsValue {
        let Some(request) = self.inner.poll_request() else {
            return JsValue::UNDEFINED;
        };
        let headers = Array::new();
        for (name, value) in &request.headers {
            let value = String::from_utf8_lossy(value);
            headers.push(&Array::of2(
                &JsString::from(name.as_str()),
                &JsString::from(&*value),
            ));
        }
        let object = Object::new();
        let set = |key: &str, value: &JsValue| {
            let _ = Reflect::set(&object, &JsValue::from_str(key), value);
        };
        set("id", &JsValue::from(request.id));
        set("method", &JsValue::from_str(&request.method));
        set("url", &JsValue::from_str(&request.url));
        set("headers", &headers);
        set("remote", &JsValue::from_str(&request.remote.to_string()));
        object.into()
    }

    /// Next piece of the body of request `id`: a `Uint8Array`, `null` at the
    /// end, `undefined` if nothing has arrived yet, or `false` if the upload failed.
    #[wasm_bindgen(js_name = readBody)]
    pub fn read_body(&mut self, id: u32) -> JsValue {
        match self.inner.read_body(id) {
            BodyRead::Chunk(chunk) => Uint8Array::from(&chunk[..]).into(),
            BodyRead::Pending => JsValue::UNDEFINED,
            BodyRead::End => JsValue::NULL,
            BodyRead::Error => JsValue::FALSE,
        }
    }

    /// `headers` is an array of `[name, value]` pairs.
    pub fn respond(&mut self, id: u32, status: u16, headers: Array) -> bool {
        let headers: Vec<(String, Vec<u8>)> = headers
            .iter()
            .filter_map(|pair| {
                let pair: Array = pair.dyn_into().ok()?;
                Some((
                    pair.get(0).as_string()?,
                    pair.get(1).as_string()?.into_bytes(),
                ))
            })
            .collect();
        self.inner.respond(id, status, &headers)
    }

    #[wasm_bindgen(js_name = sendBody)]
    pub fn send_body(&mut self, id: u32, chunk: &[u8]) -> bool {
        self.inner.send_body(id, chunk)
    }

    pub fn backlog(&self, id: u32) -> usize {
        self.inner.backlog(id)
    }

    pub fn finish(&mut self, id: u32) -> bool {
        self.inner.finish(id)
    }

    pub fn abort(&mut self, id: u32) -> bool {
        self.inner.abort(id)
    }

    #[wasm_bindgen(js_name = isFinished)]
    pub fn is_finished(&self) -> bool {
        self.inner.is_finished()
    }
}
