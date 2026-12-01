// Copyright (c) 2020 rust-mysql-simple contributors
//
// Licensed under the Apache License, Version 2.0
// <LICENSE-APACHE or http://www.apache.org/licenses/LICENSE-2.0> or the MIT
// license <LICENSE-MIT or http://opensource.org/licenses/MIT>, at your
// option. All files in the project carrying such notice may not be copied,
// modified, or distributed except according to those terms.

use socket2::{Domain, SockAddr, Socket, Type};

use std::{
    io,
    net::{SocketAddr, TcpStream, ToSocketAddrs},
    time::Duration,
};

pub struct MyTcpBuilder<T> {
    address: T,
    bind_address: Option<SocketAddr>,
    connect_timeout: Option<Duration>,
    read_timeout: Option<Duration>,
    write_timeout: Option<Duration>,
    keepalive_time_ms: Option<u32>,
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    keepalive_probe_interval_secs: Option<u32>,
    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    keepalive_probe_count: Option<u32>,
    #[cfg(target_os = "linux")]
    user_timeout: Option<u32>,
    nodelay: bool,
}

impl<T: ToSocketAddrs> MyTcpBuilder<T> {
    pub fn keepalive_time_ms(&mut self, keepalive_time_ms: Option<u32>) -> &mut Self {
        self.keepalive_time_ms = keepalive_time_ms;
        self
    }

    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    pub fn keepalive_probe_interval_secs(
        &mut self,
        keepalive_probe_interval_secs: Option<u32>,
    ) -> &mut Self {
        self.keepalive_probe_interval_secs = keepalive_probe_interval_secs;
        self
    }

    #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
    pub fn keepalive_probe_count(&mut self, keepalive_probe_count: Option<u32>) -> &mut Self {
        self.keepalive_probe_count = keepalive_probe_count;
        self
    }

    #[cfg(target_os = "linux")]
    pub fn user_timeout(&mut self, user_timeout: Option<u32>) -> &mut Self {
        self.user_timeout = user_timeout;
        self
    }

    pub fn nodelay(&mut self, nodelay: bool) -> &mut Self {
        self.nodelay = nodelay;
        self
    }

    pub fn write_timeout(&mut self, write_timeout: Option<Duration>) -> &mut Self {
        self.write_timeout = write_timeout;
        self
    }

    pub fn read_timeout(&mut self, read_timeout: Option<Duration>) -> &mut Self {
        self.read_timeout = read_timeout;
        self
    }

    pub fn bind_address<U>(&mut self, bind_address: Option<U>) -> &mut Self
    where
        U: Into<SocketAddr>,
    {
        self.bind_address = bind_address.map(Into::into);
        self
    }

    pub fn connect_timeout(&mut self, timeout: Option<Duration>) -> &mut Self {
        self.connect_timeout = timeout;
        self
    }

    pub fn new(address: T) -> MyTcpBuilder<T> {
        MyTcpBuilder {
            address,
            bind_address: None,
            connect_timeout: None,
            read_timeout: None,
            write_timeout: None,
            keepalive_time_ms: None,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            keepalive_probe_interval_secs: None,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            keepalive_probe_count: None,
            #[cfg(target_os = "linux")]
            user_timeout: None,
            nodelay: true,
        }
    }

    pub fn connect(self) -> io::Result<TcpStream> {
        let MyTcpBuilder {
            address,
            bind_address,
            connect_timeout,
            read_timeout,
            write_timeout,
            keepalive_time_ms,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            keepalive_probe_interval_secs,
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            keepalive_probe_count,
            #[cfg(target_os = "linux")]
            user_timeout,
            nodelay,
        } = self;
        let err_msg = if bind_address.is_none() {
            "could not connect to any address"
        } else {
            "could not connect to any address with specified bind address"
        };
        let err = io::Error::other(err_msg);

        let addrs = address.to_socket_addrs()?.collect::<Vec<_>>();

        let socket = if let Some(bind_address) = bind_address {
            let fold_fun = |prev, sock_addr: &SocketAddr| match prev {
                Ok(socket) => Ok(socket),
                Err(_) => {
                    let domain = Domain::for_address(*sock_addr);
                    let socket = Socket::new(domain, Type::STREAM, None)?;
                    socket.bind(&bind_address.into())?;
                    if let Some(connect_timeout) = connect_timeout {
                        socket.connect_timeout(&SockAddr::from(*sock_addr), connect_timeout)?;
                    } else {
                        socket.connect(&SockAddr::from(*sock_addr))?;
                    }
                    Ok(socket)
                }
            };

            if bind_address.is_ipv4() {
                // client wants to bind to ipv4, so let's look for ipv4 addresses first
                addrs
                    .iter()
                    .filter(|x| x.is_ipv4())
                    .fold(Err(err), fold_fun)
                    .or_else(|e| addrs.iter().filter(|x| x.is_ipv6()).fold(Err(e), fold_fun))
            } else {
                // client wants to bind to ipv6, so let's look for ipv6 addresses first
                addrs
                    .iter()
                    .filter(|x| x.is_ipv6())
                    .fold(Err(err), fold_fun)
                    .or_else(|e| addrs.iter().filter(|x| x.is_ipv4()).fold(Err(e), fold_fun))
            }
        } else {
            // no bind address
            let mut last_result = None;
            for sock_addr in addrs {
                let domain = Domain::for_address(sock_addr);
                let socket = Socket::new(domain, Type::STREAM, None)?;

                let result = if let Some(connect_timeout) = connect_timeout {
                    socket.connect_timeout(&sock_addr.into(), connect_timeout)
                } else {
                    socket.connect(&sock_addr.into())
                };

                last_result = Some(result.map(|_| socket));

                match last_result.as_ref() {
                    Some(Ok(_)) => break,
                    Some(Err(e)) if e.kind() == io::ErrorKind::ConnectionRefused => {
                        continue;
                    }
                    _ => break,
                }
            }
            last_result.unwrap_or(Err(err))
        }?;

        socket.set_read_timeout(read_timeout)?;
        socket.set_write_timeout(write_timeout)?;
        if let Some(duration) = keepalive_time_ms {
            let mut conf =
                socket2::TcpKeepalive::new().with_time(Duration::from_millis(duration as u64));
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            if let Some(secs) = keepalive_probe_interval_secs {
                conf = conf.with_interval(Duration::from_secs(secs as u64));
            }
            #[cfg(target_os = "windows")]
            let without_count = conf.clone();
            #[cfg(any(target_os = "linux", target_os = "macos", target_os = "windows"))]
            if let Some(count) = keepalive_probe_count {
                conf = conf.with_retries(count);
            }
            // TCP_KEEPCNT needs Windows 10 1703 or later: if setting the count fails,
            // fall back to the time and interval rather than failing the connection.
            #[cfg(target_os = "windows")]
            if socket.set_tcp_keepalive(&conf).is_err() {
                socket.set_tcp_keepalive(&without_count)?;
            }
            #[cfg(not(target_os = "windows"))]
            socket.set_tcp_keepalive(&conf)?;
        }
        #[cfg(target_os = "linux")]
        if let Some(timeout) = user_timeout {
            use std::os::unix::io::AsRawFd;
            let fd = socket.as_raw_fd();
            unsafe {
                if libc::setsockopt(
                    fd,
                    libc::SOL_TCP,
                    libc::TCP_USER_TIMEOUT,
                    &timeout as *const _ as *const libc::c_void,
                    std::mem::size_of_val(&timeout) as libc::socklen_t,
                ) != 0
                {
                    return Err(io::Error::last_os_error());
                }
            }
        }
        socket.set_tcp_nodelay(nodelay)?;
        Ok(TcpStream::from(socket))
    }
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;
    use std::net::TcpListener;

    #[test]
    fn tcp_keepalive_options_are_applied_to_socket() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let mut builder = MyTcpBuilder::new(addr);
        builder
            .keepalive_time_ms(Some(10_000))
            .keepalive_probe_interval_secs(Some(5))
            .keepalive_probe_count(Some(3));
        let stream = builder.connect().unwrap();
        let sock = socket2::SockRef::from(&stream);
        assert!(sock.keepalive().unwrap(), "SO_KEEPALIVE is on");
        assert_eq!(
            sock.tcp_keepalive_time().unwrap(),
            Duration::from_millis(10_000)
        );
        assert_eq!(
            sock.tcp_keepalive_interval().unwrap(),
            Duration::from_secs(5)
        );
        assert_eq!(sock.tcp_keepalive_retries().unwrap(), 3);
    }
}
