//! A blocking connection to one Kafka broker speaking the wire protocol through
//! `kafka-protocol`, plus a small per-broker connection pool.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::sync::Arc;
use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{ApiKey, ApiVersionsRequest, ApiVersionsResponse, RequestHeader, ResponseHeader};
use kafka_protocol::protocol::{Decodable, Encodable, HeaderVersion, Request, StrBytes};
use parking_lot::Mutex;

use crate::error::{Error, Result, kafka_error_message};

pub const CLIENT_ID: &str = "kafkaui";
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const DEFAULT_IO_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_RESPONSE_SIZE: usize = 512 * 1024 * 1024;
const MAX_IDLE_CONNECTIONS: usize = 4;

/// Supported version ranges advertised by a broker (api key -> (min, max)).
pub type ApiVersions = HashMap<i16, (i16, i16)>;

pub struct Connection {
    stream: TcpStream,
    correlation_id: i32,
    versions: Arc<ApiVersions>,
    pub addr: String,
    pub broken: bool,
}

impl Connection {
    /// Opens a TCP connection and negotiates the API versions (v3, then v0 for
    /// very old brokers on a fresh connection).
    pub fn open(addr: &str) -> Result<Self> {
        let mut conn = Self::connect(addr)?;
        match conn.negotiate_versions(3) {
            Ok(()) => Ok(conn),
            Err(first_error) => {
                let mut conn = Self::connect(addr)?;
                conn.negotiate_versions(0).map_err(|_| first_error)?;
                Ok(conn)
            }
        }
    }

    fn connect(addr: &str) -> Result<Self> {
        let socket_addrs: Vec<_> =
            addr.to_socket_addrs().map_err(|e| Error::new(format!("cannot resolve '{addr}': {e}")))?.collect();
        let mut last_error = None;
        let mut stream = None;
        for socket in socket_addrs {
            match TcpStream::connect_timeout(&socket, CONNECT_TIMEOUT) {
                Ok(s) => {
                    stream = Some(s);
                    break;
                }
                Err(e) => last_error = Some(e),
            }
        }
        let stream = stream.ok_or_else(|| {
            Error::new(format!(
                "cannot connect to broker '{addr}': {}",
                last_error.map(|e| e.to_string()).unwrap_or_else(|| "no address".into())
            ))
        })?;
        stream.set_nodelay(true).ok();
        Ok(Self {
            stream,
            correlation_id: 0,
            versions: Arc::new(HashMap::new()),
            addr: addr.to_string(),
            broken: false,
        })
    }

    fn negotiate_versions(&mut self, version: i16) -> Result<()> {
        let request = if version >= 3 {
            ApiVersionsRequest::default()
                .with_client_software_name(StrBytes::from_static_str("kafkaui"))
                .with_client_software_version(StrBytes::from_static_str(crate::APP_VERSION))
        } else {
            ApiVersionsRequest::default()
        };
        let response: ApiVersionsResponse = self.send_versioned(&request, version, DEFAULT_IO_TIMEOUT)?;
        if response.error_code != 0 {
            return Err(Error::new(format!(
                "API versions negotiation failed: {}",
                kafka_error_message(response.error_code)
            )));
        }
        let versions: ApiVersions =
            response.api_keys.iter().map(|v| (v.api_key, (v.min_version, v.max_version))).collect();
        self.versions = Arc::new(versions);
        Ok(())
    }

    /// Chooses the highest version supported by both sides, capped by `cap`.
    pub fn version<R: Request>(&self, cap: i16) -> Result<i16> {
        let client = R::VERSIONS;
        let (broker_min, broker_max) = self
            .versions
            .get(&R::KEY)
            .copied()
            .ok_or_else(|| Error::new(format!("broker does not support API {}", api_name(R::KEY))))?;
        let max = broker_max.min(client.max).min(cap);
        let min = broker_min.max(client.min);
        if max < min {
            return Err(Error::new(format!(
                "no common version for API {} (broker {broker_min}-{broker_max}, client {}-{})",
                api_name(R::KEY),
                client.min,
                client.max
            )));
        }
        Ok(max)
    }

    /// Sends a request with the best common version (capped) and decodes the response.
    pub fn send<R: Request>(&mut self, request: &R, cap: i16, timeout: Duration) -> Result<(i16, R::Response)> {
        let version = self.version::<R>(cap)?;
        let response = self.send_versioned(request, version, timeout)?;
        Ok((version, response))
    }

    pub fn send_versioned<R: Request>(&mut self, request: &R, version: i16, timeout: Duration) -> Result<R::Response> {
        let result = self.exchange(request, version, timeout);
        if result.is_err() {
            self.broken = true;
        }
        result
    }

    fn exchange<R: Request>(&mut self, request: &R, version: i16, timeout: Duration) -> Result<R::Response> {
        self.correlation_id = self.correlation_id.wrapping_add(1);
        let correlation_id = self.correlation_id;
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(correlation_id)
            .with_client_id(Some(StrBytes::from_static_str(CLIENT_ID)));

        let mut buf = BytesMut::with_capacity(256);
        buf.put_i32(0);
        header
            .encode(&mut buf, R::header_version(version))
            .map_err(|e| Error::new(format!("cannot encode request header: {e}")))?;
        request
            .encode(&mut buf, version)
            .map_err(|e| Error::new(format!("cannot encode {} request: {e}", api_name(R::KEY))))?;
        let size = (buf.len() - 4) as i32;
        buf[0..4].copy_from_slice(&size.to_be_bytes());

        self.stream.set_write_timeout(Some(timeout)).ok();
        self.stream.set_read_timeout(Some(timeout)).ok();
        self.stream.write_all(&buf).map_err(|e| io_error(&self.addr, e))?;

        let mut size_buf = [0u8; 4];
        self.stream.read_exact(&mut size_buf).map_err(|e| io_error(&self.addr, e))?;
        let size = i32::from_be_bytes(size_buf);
        if size < 0 || size as usize > MAX_RESPONSE_SIZE {
            return Err(Error::new(format!("invalid response size {size} from '{}'", self.addr)));
        }
        let mut payload = vec![0u8; size as usize];
        self.stream.read_exact(&mut payload).map_err(|e| io_error(&self.addr, e))?;
        let mut bytes = Bytes::from(payload);
        let response_header = ResponseHeader::decode(&mut bytes, R::Response::header_version(version))
            .map_err(|e| Error::new(format!("cannot decode response header: {e}")))?;
        if response_header.correlation_id != correlation_id {
            return Err(Error::new(format!(
                "unexpected correlation id {} (expected {correlation_id})",
                response_header.correlation_id
            )));
        }
        R::Response::decode(&mut bytes, version)
            .map_err(|e| Error::new(format!("cannot decode {} response: {e}", api_name(R::KEY))))
    }
}

fn io_error(addr: &str, error: std::io::Error) -> Error {
    match error.kind() {
        std::io::ErrorKind::TimedOut | std::io::ErrorKind::WouldBlock => {
            Error::new(format!("broker '{addr}' did not answer in time"))
        }
        std::io::ErrorKind::UnexpectedEof | std::io::ErrorKind::ConnectionReset => {
            Error::new(format!("connection to broker '{addr}' was closed"))
        }
        _ => Error::new(format!("network error with broker '{addr}': {error}")),
    }
}

pub fn api_name(key: i16) -> String {
    ApiKey::try_from(key).map(|k| format!("{k:?}")).unwrap_or_else(|_| key.to_string())
}

/// Idle connections to one broker address.
pub struct ConnPool {
    addr: String,
    idle: Mutex<Vec<Connection>>,
}

impl ConnPool {
    pub fn new(addr: impl Into<String>) -> Self {
        Self { addr: addr.into(), idle: Mutex::new(Vec::new()) }
    }

    pub fn addr(&self) -> &str {
        &self.addr
    }

    /// Takes an idle connection (or opens one).
    pub fn take(&self) -> Result<Connection> {
        if let Some(conn) = self.idle.lock().pop() {
            return Ok(conn);
        }
        Connection::open(&self.addr)
    }

    /// Returns a connection to the pool unless it is broken.
    pub fn give_back(&self, conn: Connection) {
        if conn.broken {
            return;
        }
        let mut idle = self.idle.lock();
        if idle.len() < MAX_IDLE_CONNECTIONS {
            idle.push(conn);
        }
    }

    /// Runs `f` with a pooled connection. A connection that failed at the
    /// network level is dropped; a stale idle connection is retried once.
    pub fn with<T>(&self, mut f: impl FnMut(&mut Connection) -> Result<T>) -> Result<T> {
        let mut conn = self.take()?;
        match f(&mut conn) {
            Ok(value) => {
                self.give_back(conn);
                Ok(value)
            }
            Err(error) if conn.broken => {
                // The idle connection may have been closed by the broker: retry
                // once with a fresh connection.
                let mut fresh = Connection::open(&self.addr)?;
                let result = f(&mut fresh);
                if result.is_ok() {
                    self.give_back(fresh);
                }
                result.map_err(|e| if e.message() == error.message() { error } else { e })
            }
            Err(error) => {
                self.give_back(conn);
                Err(error)
            }
        }
    }
}
