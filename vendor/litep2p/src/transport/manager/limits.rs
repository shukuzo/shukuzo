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

//! Limits for the transport manager.

use crate::types::ConnectionId;

use std::collections::HashSet;

/// Hard ceiling on incoming P2P connections (both negotiating and established).
pub const MAX_INCOMING_CONNECTIONS_CAP: usize = 256;

/// Configuration for the connection limits.
#[derive(Debug, Clone, Default)]
pub struct ConnectionLimitsConfig {
    /// Maximum number of incoming connections that can be established.
    max_incoming_connections: Option<usize>,
    /// Maximum number of outgoing connections that can be established.
    max_outgoing_connections: Option<usize>,
}

impl ConnectionLimitsConfig {
    /// Configures the maximum number of incoming connections that can be established.
    pub fn max_incoming_connections(mut self, limit: Option<usize>) -> Self {
        self.max_incoming_connections = limit;
        self
    }

    /// Configures the maximum number of outgoing connections that can be established.
    pub fn max_outgoing_connections(mut self, limit: Option<usize>) -> Self {
        self.max_outgoing_connections = limit;
        self
    }
}

/// Error type for connection limits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionLimitsError {
    /// Maximum number of incoming connections exceeded.
    MaxIncomingConnectionsExceeded,
    /// Maximum number of outgoing connections exceeded.
    MaxOutgoingConnectionsExceeded,
}

/// Connection limits.
#[derive(Debug, Clone)]
pub struct ConnectionLimits {
    /// Configuration for the connection limits.
    config: ConnectionLimitsConfig,

    /// Incoming connections currently counted (negotiating and established).
    incoming_connections: HashSet<ConnectionId>,
    /// Established outgoing connections.
    outgoing_connections: HashSet<ConnectionId>,
}

impl ConnectionLimits {
    /// Creates a new connection limits instance, clamping incoming connections at
    /// [`MAX_INCOMING_CONNECTIONS_CAP`].
    pub fn new(mut config: ConnectionLimitsConfig) -> Self {
        let requested = config.max_incoming_connections;
        let max_incoming_connections =
            requested.map_or(MAX_INCOMING_CONNECTIONS_CAP, |n| n.min(MAX_INCOMING_CONNECTIONS_CAP));
        if let Some(requested) = requested.filter(|&n| n > MAX_INCOMING_CONNECTIONS_CAP) {
            static WARNED: std::sync::Once = std::sync::Once::new();
            WARNED.call_once(|| {
                tracing::warn!(
                    requested,
                    cap = MAX_INCOMING_CONNECTIONS_CAP,
                    "clamping incoming P2P connection limit to cap",
                );
            });
        }
        config.max_incoming_connections = Some(max_incoming_connections);
        let max_outgoing_connections = config.max_outgoing_connections.unwrap_or(0);

        Self {
            config,
            incoming_connections: HashSet::with_capacity(max_incoming_connections),
            outgoing_connections: HashSet::with_capacity(max_outgoing_connections),
        }
    }

    /// Total incoming connections currently counted (negotiating plus established).
    #[cfg(test)]
    pub fn incoming_count(&self) -> usize {
        self.incoming_connections.len()
    }

    /// Effective incoming connection limit.
    #[cfg(test)]
    pub fn max_incoming(&self) -> usize {
        self.config.max_incoming_connections.unwrap_or(MAX_INCOMING_CONNECTIONS_CAP)
    }

    /// Called when dialing an address.
    ///
    /// Returns the number of outgoing connections permitted to be established.
    /// It is guaranteed that at least one connection can be established if the method returns `Ok`.
    /// The number of available outgoing connections can influence the maximum parallel dials to a
    /// single address.
    ///
    /// If the maximum number of outgoing connections is not set, `Ok(usize::MAX)` is returned.
    pub fn on_dial_address(&mut self) -> Result<usize, ConnectionLimitsError> {
        if let Some(max_outgoing_connections) = self.config.max_outgoing_connections {
            if self.outgoing_connections.len() >= max_outgoing_connections {
                return Err(ConnectionLimitsError::MaxOutgoingConnectionsExceeded);
            }

            return Ok(max_outgoing_connections - self.outgoing_connections.len());
        }

        Ok(usize::MAX)
    }

    /// Called before accepting a new incoming connection for negotiation.
    ///
    /// Counts negotiating connections against the incoming connection limit immediately so raw
    /// unauthenticated sockets cannot bypass the cap.
    pub fn on_incoming(&mut self, connection_id: ConnectionId) -> Result<(), ConnectionLimitsError> {
        if let Some(max_incoming_connections) = self.config.max_incoming_connections {
            if !self.incoming_connections.contains(&connection_id)
                && self.incoming_connections.len() >= max_incoming_connections
            {
                return Err(ConnectionLimitsError::MaxIncomingConnectionsExceeded);
            }
            self.incoming_connections.insert(connection_id);
        }

        Ok(())
    }

    /// Called when a new connection is established.
    ///
    /// Returns an error if the connection cannot be accepted due to connection limits.
    pub fn can_accept_connection(
        &mut self,
        connection_id: ConnectionId,
        is_listener: bool,
    ) -> Result<(), ConnectionLimitsError> {
        // Check connection limits.
        if is_listener {
            if let Some(max_incoming_connections) = self.config.max_incoming_connections {
                if !self.incoming_connections.contains(&connection_id)
                    && self.incoming_connections.len() >= max_incoming_connections
                {
                    return Err(ConnectionLimitsError::MaxIncomingConnectionsExceeded);
                }
            }
        } else if let Some(max_outgoing_connections) = self.config.max_outgoing_connections {
            if self.outgoing_connections.len() >= max_outgoing_connections {
                return Err(ConnectionLimitsError::MaxOutgoingConnectionsExceeded);
            }
        }

        Ok(())
    }

    /// Accept an established connection.
    ///
    /// # Note
    ///
    /// This method should be called after the `Self::can_accept_connection` method
    /// to ensure that the connection can be accepted.
    pub fn accept_established_connection(
        &mut self,
        connection_id: ConnectionId,
        is_listener: bool,
    ) {
        if is_listener {
            if self.config.max_incoming_connections.is_some() {
                self.incoming_connections.insert(connection_id);
            }
        } else if self.config.max_outgoing_connections.is_some() {
            self.outgoing_connections.insert(connection_id);
        }
    }

    /// Called when a negotiating or established connection is closed or rejected.
    pub fn on_connection_closed(&mut self, connection_id: ConnectionId) {
        self.incoming_connections.remove(&connection_id);
        self.outgoing_connections.remove(&connection_id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::ConnectionId;

    #[test]
    fn connection_limits() {
        let config = ConnectionLimitsConfig::default()
            .max_incoming_connections(Some(3))
            .max_outgoing_connections(Some(2));
        let mut limits = ConnectionLimits::new(config);

        let connection_id_in_1 = ConnectionId::random();
        let connection_id_in_2 = ConnectionId::random();
        let connection_id_out_1 = ConnectionId::random();
        let connection_id_out_2 = ConnectionId::random();
        let connection_id_in_3 = ConnectionId::random();
        let connection_id_in_4 = ConnectionId::random();

        // Establish incoming connection.
        assert!(limits.can_accept_connection(connection_id_in_1, true).is_ok());
        limits.accept_established_connection(connection_id_in_1, true);
        assert_eq!(limits.incoming_connections.len(), 1);

        assert!(limits.can_accept_connection(connection_id_in_2, true).is_ok());
        limits.accept_established_connection(connection_id_in_2, true);
        assert_eq!(limits.incoming_connections.len(), 2);

        assert!(limits.can_accept_connection(connection_id_in_3, true).is_ok());
        limits.accept_established_connection(connection_id_in_3, true);
        assert_eq!(limits.incoming_connections.len(), 3);

        assert_eq!(
            limits.can_accept_connection(connection_id_in_4, true).unwrap_err(),
            ConnectionLimitsError::MaxIncomingConnectionsExceeded
        );
        assert_eq!(limits.incoming_connections.len(), 3);

        // Establish outgoing connection.
        assert!(limits.can_accept_connection(connection_id_out_1, false).is_ok());
        limits.accept_established_connection(connection_id_out_1, false);
        assert_eq!(limits.incoming_connections.len(), 3);
        assert_eq!(limits.outgoing_connections.len(), 1);

        assert!(limits.can_accept_connection(connection_id_out_2, false).is_ok());
        limits.accept_established_connection(connection_id_out_2, false);
        assert_eq!(limits.incoming_connections.len(), 3);
        assert_eq!(limits.outgoing_connections.len(), 2);

        assert_eq!(
            limits.can_accept_connection(ConnectionId::random(), false).unwrap_err(),
            ConnectionLimitsError::MaxOutgoingConnectionsExceeded
        );

        // Close connections with peer a.
        limits.on_connection_closed(connection_id_in_1);
        assert_eq!(limits.incoming_connections.len(), 2);
        assert_eq!(limits.outgoing_connections.len(), 2);

        limits.on_connection_closed(connection_id_out_1);
        assert_eq!(limits.incoming_connections.len(), 2);
        assert_eq!(limits.outgoing_connections.len(), 1);
    }

    #[test]
    fn incoming_limit_is_capped_and_counts_negotiating_connections() {
        let capped = ConnectionLimits::new(
            ConnectionLimitsConfig::default().max_incoming_connections(Some(10_000)),
        );
        assert_eq!(capped.max_incoming(), MAX_INCOMING_CONNECTIONS_CAP);
        assert_eq!(capped.max_incoming(), 256);

        let mut limits =
            ConnectionLimits::new(ConnectionLimitsConfig::default().max_incoming_connections(Some(2)));
        let pending_1 = ConnectionId::random();
        let pending_2 = ConnectionId::random();
        let pending_3 = ConnectionId::random();

        assert!(limits.on_incoming(pending_1).is_ok());
        assert!(limits.on_incoming(pending_2).is_ok());
        assert_eq!(
            limits.on_incoming(pending_3),
            Err(ConnectionLimitsError::MaxIncomingConnectionsExceeded),
        );
        assert_eq!(limits.incoming_count(), 2);

        // Promotion from pending to established keeps count at 2.
        assert!(limits.can_accept_connection(pending_1, true).is_ok());
        limits.accept_established_connection(pending_1, true);
        assert_eq!(limits.incoming_count(), 2);

        // Failed negotiation releases its slot immediately.
        limits.on_connection_closed(pending_2);
        assert_eq!(limits.incoming_count(), 1);
        assert!(limits.on_incoming(pending_3).is_ok());
    }
}
