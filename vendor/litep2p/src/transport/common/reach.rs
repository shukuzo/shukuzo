// Copyright 2024 litep2p developers
//
// Permission is hereby granted, free of charge, to any person obtaining a
// copy of this software and associated documentation files (the "Software"),
// to deal in the Software without restriction, including without limitation
// the rights to use, copy, modify, merge, publish, distribute, sublicense,
// and/or sell copies of the Software, and to permit persons to whom the
// Software is furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in
// all copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS
// OR IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
// FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER
// DEALINGS IN THE SOFTWARE.

//! Which of the addresses that other nodes report may be dialed.
//!
//! A private address means a different host in every network. One that another node reports is
//! dialed only when it lies in a network this host is attached to: anywhere else the dial goes to
//! the network of the hosting provider, who takes it for a scan.

use crate::transport::manager::address::AddressSource;

use multiaddr::{Multiaddr, Protocol};
use network_interface::{Addr, NetworkInterface, NetworkInterfaceConfig};

use std::net::{IpAddr, Ipv4Addr};

/// The IP address `address` starts with, if it does not start with a name.
pub fn ip(address: &Multiaddr) -> Option<IpAddr> {
    match address.iter().next()? {
        Protocol::Ip4(ip) => Some(ip.into()),
        Protocol::Ip6(ip) => Some(ip.into()),
        _ => None,
    }
}

/// Whether `ip`, known from `source`, may be dialed. A link-local address names a host only on the
/// link of the node that reports it, which mDNS alone does not leave, and an IPv6 one only together
/// with an interface, which every report lacks.
pub fn may_dial(ip: IpAddr, source: AddressSource) -> bool {
    let is_ambiguous = match ip {
        IpAddr::V4(ip) => ip.is_link_local() && source != AddressSource::Mdns,
        IpAddr::V6(ip) => ip.is_unicast_link_local(),
    };
    source == AddressSource::Operator
        || is_public(ip)
        || !is_ambiguous && is_attached(ip)
}

/// Whether `ip` lies in a network this host is attached to.
pub fn is_attached(ip: IpAddr) -> bool {
    NetworkInterface::show().is_ok_and(|interfaces| {
        interfaces
            .iter()
            .flat_map(|interface| &interface.addr)
            .any(|attached| shares_network(attached, ip))
    })
}

/// Whether `ip` means the same host everywhere.
pub fn is_public(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) =>
            !(ip.is_private()
                || ip.is_loopback()
                || ip.is_link_local()
                || ip.is_documentation()
                || matches!(
                    ip.octets(),
                    [0 | 224.., ..] | [100, 64..=127, ..] | [192, 0, 0, _] | [198, 18 | 19, ..]
                )),
        IpAddr::V6(ip) => matches!(ip.segments(), [0x2000..=0x3fff, ..]),
    }
}

/// Whether `ip` lies in the network of an interface with the address `attached`. A netmask of zero,
/// as tunnels have, spans every address and names no network.
fn shares_network(attached: &Addr, ip: IpAddr) -> bool {
    match (attached, ip) {
        (Addr::V4(attached), IpAddr::V4(ip)) => {
            let netmask = u32::from(attached.netmask.unwrap_or(Ipv4Addr::BROADCAST));
            netmask != 0 && u32::from(attached.ip) & netmask == u32::from(ip) & netmask
        }
        (Addr::V6(attached), IpAddr::V6(ip)) => {
            let netmask = attached.netmask.map_or(u128::MAX, u128::from);
            netmask != 0 && u128::from(attached.ip) & netmask == u128::from(ip) & netmask
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use network_interface::{V4IfAddr, V6IfAddr};

    fn v4(ip: &str, netmask: Option<&str>) -> Addr {
        Addr::V4(V4IfAddr {
            ip: ip.parse().unwrap(),
            broadcast: None,
            netmask: netmask.map(|netmask| netmask.parse().unwrap()),
        })
    }

    fn v6(ip: &str, netmask: &str) -> Addr {
        Addr::V6(V6IfAddr {
            ip: ip.parse().unwrap(),
            broadcast: None,
            netmask: Some(netmask.parse().unwrap()),
        })
    }

    #[test]
    fn public_addresses() {
        for ip in ["1.1.1.1", "100.128.0.1", "172.32.0.1", "198.20.0.1", "2a01:4f8::1"] {
            assert!(is_public(ip.parse().unwrap()), "{ip}");
        }
        for ip in [
            "0.0.0.0",
            "10.0.0.1",
            "100.64.0.1",
            "127.0.0.1",
            "169.254.169.254",
            "172.17.0.2",
            "192.0.0.8",
            "192.0.2.1",
            "192.168.1.1",
            "198.18.0.1",
            "224.0.0.251",
            "255.255.255.255",
            "::",
            "::1",
            "::ffff:10.0.0.1",
            "fc00::1",
            "fe80::1",
            "ff02::1",
        ] {
            assert!(!is_public(ip.parse().unwrap()), "{ip}");
        }
    }

    #[test]
    fn attached_networks() {
        assert!(is_attached("127.0.0.1".parse().unwrap()));
        assert!(!is_attached("192.0.2.1".parse().unwrap()));
    }

    #[test]
    fn private_addresses_of_attached_networks() {
        let shares = |attached: &Addr, ip: &str| shares_network(attached, ip.parse().unwrap());

        let loopback = v4("127.0.0.1", Some("255.0.0.0"));
        assert!(shares(&loopback, "127.0.1.1"));

        let docker = v4("172.17.0.1", Some("255.255.0.0"));
        assert!(shares(&docker, "172.17.3.4"));
        assert!(!shares(&docker, "172.18.0.2"));

        let home = v4("192.168.1.20", Some("255.255.255.0"));
        assert!(shares(&home, "192.168.1.1"));
        assert!(!shares(&home, "192.168.0.1"));

        let rented = v4("10.0.0.2", None);
        assert!(shares(&rented, "10.0.0.2"));
        assert!(!shares(&rented, "10.0.0.3"));

        assert!(!shares(&v4("10.8.0.1", Some("0.0.0.0")), "192.168.1.1"));
        assert!(!shares(&v6("fd00:1::1", "::"), "fd00:2::2"));

        let local = v6("fd00:1::1", "ffff:ffff:ffff:ffff::");
        assert!(shares(&local, "fd00:1::2"));
        assert!(!shares(&local, "fd00:2::2"));
        assert!(!shares(&local, "10.0.0.2"));
        for ip in ["169.254.0.1", "fe80::1"] {
            assert!(!may_dial(ip.parse().unwrap(), AddressSource::Peer));
        }
        assert!(!may_dial("fe80::1".parse().unwrap(), AddressSource::Mdns));
    }
}
