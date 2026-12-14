use std::sync::Arc;
use std::time::SystemTime;

use sc_service::config::Role;
use substrate_prometheus_endpoint::prometheus::core::{Collector, Desc, Describer as _};
use substrate_prometheus_endpoint::prometheus::proto::{self, Metric, MetricFamily, MetricType};
use substrate_prometheus_endpoint::{Gauge, Opts, PrometheusError, Registry, U64};
use tokio::sync::watch;

use crate::informant::{Moment, Status};

const HEIGHT: &str = "The store's blocks by status: drained, changes written to history segments; applied, flat rows applied through this block; first_kept, first served state";

struct Metrics {
    status: watch::Receiver<Option<Arc<Status>>>,
    build: Desc,
    roles: Desc,
    role: u32,
    start: Desc,
    blocks: Desc,
    history: Desc,
    leaves: Desc,
    ready: Desc,
    peers: Desc,
    major: Desc,
    age: Desc,
    executing: Desc,
}

impl Metrics {
    fn try_new(
        status: watch::Receiver<Option<Arc<Status>>>,
        role: Role,
        name: &str,
        version: &str,
    ) -> Result<Self, PrometheusError> {
        Ok(Self {
            status,
            build: Opts::new(
                "substrate_build_info",
                "A metric with a constant '1' value labeled by name, version",
            )
            .const_label("name", name)
            .const_label("version", version)
            .describe()?,
            roles: Opts::new("substrate_node_roles", "The roles the node is running as")
                .describe()?,
            role: match role {
                Role::Full => 1,
                Role::Authority => 4,
            },
            start: Opts::new(
                "substrate_process_start_time_seconds",
                "Number of seconds between the UNIX epoch and the moment the process started",
            )
            .describe()?,
            blocks: Opts::new("substrate_block_height", "Block height info of the chain")
                .variable_label("status")
                .describe()?,
            history: Opts::new("shukuzo_block_height", HEIGHT)
                .variable_label("status")
                .describe()?,
            leaves: Opts::new(
                "substrate_number_leaves",
                "Number of known chain leaves (aka forks)",
            )
            .describe()?,
            ready: Opts::new(
                "substrate_ready_transactions_number",
                "Number of transactions in the ready queue",
            )
            .describe()?,
            peers: Opts::new("substrate_sync_peers", "Number of peers we sync with").describe()?,
            major: Opts::new(
                "substrate_sub_libp2p_is_major_syncing",
                "Whether the node is performing a major sync or not.",
            )
            .describe()?,
            age: Opts::new(
                "shukuzo_status_age_seconds",
                "Age [s] of the published operator status",
            )
            .describe()?,
            executing: Opts::new(
                "shukuzo_executing_block_seconds",
                "Elapsed time [s] of the head block currently executing",
            )
            .describe()?,
        })
    }

    fn capture(&self) -> Option<Arc<Status>> {
        self.status.borrow().clone()
    }

    fn families(&self, status: Option<Arc<Status>>) -> Vec<MetricFamily> {
        let mut families = vec![
            family(&self.build, vec![gauge(&self.build, 1.0)]),
            family(&self.roles, vec![gauge(&self.roles, f64::from(self.role))]),
        ];
        let Some(status) = status else { return families };
        let info = &status.store.info;
        let target = status.announced.unwrap_or(info.best_number);
        let at = Moment::now().instant;
        let age = at.saturating_duration_since(status.at.instant).as_secs_f64();
        families.extend([
            heights(
                &self.blocks,
                [
                    ("best", info.best_number),
                    ("finalized", info.finalized_number),
                    ("sync_target", target),
                ],
            ),
            heights(
                &self.history,
                [
                    ("drained", Some(status.store.drained)),
                    ("applied", Some(status.store.applied)),
                    ("first_kept", status.store.first_state),
                ]
                .into_iter()
                .filter_map(|(label, value)| value.map(|value| (label, value))),
            ),
            family(&self.leaves, vec![gauge(&self.leaves, float_len(info.number_leaves))]),
            family(&self.ready, vec![gauge(&self.ready, float_len(status.ready_transactions))]),
            family(&self.peers, vec![gauge(&self.peers, f64::from(status.sync.num_peers))]),
            family(
                &self.major,
                vec![gauge(&self.major, f64::from(u8::from(status.sync.state.is_major_syncing())))],
            ),
            family(&self.age, vec![gauge(&self.age, age)]),
        ]);
        if let Some((_, since)) = status.executing {
            let elapsed = at.saturating_duration_since(since).as_secs_f64();
            families.push(family(&self.executing, vec![gauge(&self.executing, elapsed)]));
        }
        // The SDK's unsigned start time cannot represent a clock before the Unix epoch.
        if let Ok(start) = status.started.wall.duration_since(SystemTime::UNIX_EPOCH) {
            families.push(family(&self.start, vec![gauge(&self.start, float(start.as_secs()))]));
        }
        families
    }
}

impl Collector for Metrics {
    fn desc(&self) -> Vec<&Desc> {
        [
            &self.build,
            &self.roles,
            &self.start,
            &self.blocks,
            &self.history,
            &self.leaves,
            &self.ready,
            &self.peers,
            &self.major,
            &self.age,
            &self.executing,
        ]
        .into_iter()
        .collect()
    }

    fn collect(&self) -> Vec<MetricFamily> {
        let status = self.capture();
        self.families(status)
    }
}

pub(crate) fn register(
    registry: &Registry,
    status: watch::Receiver<Option<Arc<Status>>>,
    role: Role,
    name: &str,
    version: &str,
) -> Result<(), PrometheusError> {
    let metrics = Metrics::try_new(status, role, name, version)?;
    // Prometheus identifies the SDK's collectors by descriptor, including its sourced gauge.
    for desc in [&metrics.peers, &metrics.major] {
        registry.unregister(Box::new(Gauge::<U64>::new(&desc.fq_name, &desc.help)?))?;
    }
    registry.register(Box::new(metrics))?;
    sc_utils::metrics::register_globals(registry)
}

#[expect(
    clippy::as_conversions,
    clippy::cast_precision_loss,
    reason = "a gauge is a double and a count below 2^53 is exact in it"
)]
fn float(count: u64) -> f64 {
    count as f64
}

fn float_len(count: usize) -> f64 {
    float(u64::try_from(count).expect("a usize count fits in 64 bits"))
}

fn gauge(desc: &Desc, value: f64) -> Metric {
    let mut gauge = proto::Gauge::default();
    gauge.set_value(value);
    let mut metric = Metric::default();
    metric.set_label(desc.const_label_pairs.clone());
    metric.set_gauge(gauge);
    metric
}

fn family(desc: &Desc, metrics: Vec<Metric>) -> MetricFamily {
    let mut family = MetricFamily::default();
    family.set_name(desc.fq_name.clone());
    family.set_help(desc.help.clone());
    family.set_field_type(MetricType::GAUGE);
    family.set_metric(metrics);
    family
}

fn heights<Values: IntoIterator<Item = (&'static str, u32)>>(
    desc: &Desc,
    values: Values,
) -> MetricFamily {
    let mut metrics = Vec::new();
    for (label, value) in values {
        let mut metric = gauge(desc, f64::from(value));
        let mut status = proto::LabelPair::default();
        status.set_name(String::from("status"));
        status.set_value(String::from(label));
        let mut labels = metric.take_label();
        labels.push(status);
        metric.set_label(labels);
        metrics.push(metric);
    }
    family(desc, metrics)
}

#[cfg(test)]
mod tests {
    use core::time::Duration;
    use std::sync::Arc;
    use std::time::SystemTime;

    use sc_network::service::traits::NetworkStatus;
    use sc_network_sync::{SyncState, SyncStatus};
    use sc_service::config::Role;
    use shukuzo_store::Store;
    use substrate_prometheus_endpoint::prometheus::core::Collector as _;
    use substrate_prometheus_endpoint::prometheus::proto::MetricFamily;
    use substrate_prometheus_endpoint::{Gauge, Registry, U64};
    use tokio::sync::watch;

    use crate::informant::metrics::Metrics;
    use crate::informant::{Moment, Status};

    fn status(
        store: &Store,
        ready: usize,
        announced: Option<u32>,
        started: &Moment,
    ) -> Arc<Status> {
        Arc::new(Status {
            at: Moment::now(),
            started: *started,
            store: shukuzo_store::metrics::Status::capture(store),
            ready_transactions: ready,
            sync: SyncStatus {
                state: SyncState::Idle,
                best_seen_block: None,
                num_peers: 1,
                queued_blocks: 0,
                state_sync: None,
                warp_sync: None,
            },
            network: NetworkStatus {
                num_connected_peers: 1,
                total_bytes_inbound: 0,
                total_bytes_outbound: 0,
            },
            warp: None,
            waiting: None,
            counts: crate::backfill::Counts::default(),
            executing: None,
            announced,
            disconnects: (0, None),
            rate: None,
        })
    }

    fn values(families: &[MetricFamily], name: &str, status: Option<&str>) -> Vec<f64> {
        families
            .iter()
            .filter(|family| family.get_name() == name)
            .flat_map(MetricFamily::get_metric)
            .filter(|metric| match status {
                Some(status) => metric
                    .get_label()
                    .iter()
                    .any(|label| label.get_name() == "status" && label.get_value() == status),
                None => true,
            })
            .map(|metric| metric.get_gauge().get_value())
            .collect()
    }

    #[test]
    fn sync_gauges_keep_the_captured_publication() {
        let registry = Registry::new();
        let peers =
            Gauge::<U64>::new("substrate_sync_peers", "Number of peers we sync with").unwrap();
        let major = Gauge::<U64>::new(
            "substrate_sub_libp2p_is_major_syncing",
            "Whether the node is performing a major sync or not.",
        )
        .unwrap();
        registry.register(Box::new(peers.clone())).unwrap();
        registry.register(Box::new(major.clone())).unwrap();
        let (_directory, store, _) = crate::tests::closing_store();
        let started = Moment::now();
        let mut first = status(&store, 0, Some(200), &started);
        Arc::get_mut(&mut first).unwrap().sync.state = SyncState::Downloading { target: 200 };
        let mut second = status(&store, 0, Some(200), &started);
        Arc::get_mut(&mut second).unwrap().sync.num_peers = 0;
        let (published, source) = watch::channel(Some(first));
        crate::informant::metrics::register(&registry, source, Role::Full, "status", "1").unwrap();

        peers.set(0);
        major.set(0);
        let first = registry.gather();
        assert_eq!(values(&first, "substrate_sync_peers", None), [1.0]);
        assert_eq!(values(&first, "substrate_sub_libp2p_is_major_syncing", None), [1.0]);

        peers.set(3);
        major.set(1);
        let _ = published.send_replace(Some(second));
        let second = registry.gather();
        assert_eq!(values(&second, "substrate_sync_peers", None), [0.0]);
        assert_eq!(values(&second, "substrate_sub_libp2p_is_major_syncing", None), [0.0]);
    }

    #[test]
    fn gathering_status_captures_one_publication() {
        let (_directory, store, next) = crate::tests::closing_store();
        let started = Moment {
            instant: Moment::now().instant,
            wall: SystemTime::UNIX_EPOCH + Duration::from_secs(100),
        };
        let first = status(&store, 3, Some(200), &started);
        shukuzo_store::testing::commit_empty(&store, &next).unwrap();
        let second = status(&store, 7, Some(300), &started);
        drop(next);
        let released = Arc::downgrade(&store);
        drop(store);
        assert!(released.upgrade().is_none());
        let (published, source) = watch::channel(Some(first));
        let metrics = Metrics::try_new(source, Role::Full, "status", "1").unwrap();
        let captured = metrics.capture();
        let _ = published.send_replace(Some(second));
        let first = metrics.families(captured);
        assert_eq!(values(&first, "shukuzo_block_height", Some("validated")), Vec::<f64>::new());
        assert_eq!(values(&first, "substrate_block_height", Some("best")), [0.0]);
        assert_eq!(values(&first, "substrate_block_height", Some("finalized")), [0.0]);
        assert_eq!(values(&first, "substrate_block_height", Some("sync_target")), [200.0]);
        assert_eq!(values(&first, "substrate_ready_transactions_number", None), [3.0]);
        assert_eq!(values(&first, "substrate_number_leaves", None), [1.0]);
        assert_eq!(values(&first, "substrate_process_start_time_seconds", None), [100.0]);

        let second = metrics.collect();
        assert_eq!(values(&second, "substrate_block_height", Some("best")), [1.0]);
        assert_eq!(values(&second, "substrate_block_height", Some("finalized")), [1.0]);
        assert_eq!(values(&second, "substrate_block_height", Some("sync_target")), [300.0]);
        assert_eq!(values(&second, "substrate_ready_transactions_number", None), [7.0]);
        assert_eq!(values(&first, "substrate_block_height", Some("best")), [0.0]);
    }

    #[test]
    fn missing_status_has_no_chain_or_pool_samples() {
        let (_published, source) = watch::channel(None);
        let metrics = Metrics::try_new(source, Role::Full, "status", "1").unwrap();
        let families = metrics.collect();
        assert_eq!(values(&families, "substrate_build_info", None), [1.0]);
        assert_eq!(values(&families, "substrate_node_roles", None), [1.0]);
        for name in [
            "substrate_block_height",
            "shukuzo_block_height",
            "substrate_number_leaves",
            "substrate_ready_transactions_number",
            "substrate_sync_peers",
            "substrate_sub_libp2p_is_major_syncing",
            "substrate_process_start_time_seconds",
            "shukuzo_status_age_seconds",
            "shukuzo_executing_block_seconds",
        ] {
            assert!(families.iter().all(|family| family.get_name() != name), "{name}");
        }
    }

    #[test]
    fn sync_target_uses_announced_or_captured_best() {
        let (_directory, store, next) = crate::tests::closing_store();
        shukuzo_store::testing::commit_empty(&store, &next).unwrap();
        for (announced, expected) in [(None, 1.0), (Some(0), 0.0), (Some(100), 100.0)] {
            let mut snapshot = status(&store, 0, announced, &Moment::now());
            Arc::get_mut(&mut snapshot).unwrap().sync.best_seen_block = Some(7);
            let (_published, source) = watch::channel(Some(snapshot));
            let families = Metrics::try_new(source, Role::Full, "status", "1").unwrap().collect();
            assert_eq!(
                values(&families, "substrate_block_height", Some("sync_target")),
                [expected]
            );
        }
    }

    #[test]
    fn executing_gauge_reports_elapsed_seconds_only_while_executing() {
        let (_directory, store, _) = crate::tests::closing_store();
        let now = Moment::now();
        let idle = status(&store, 0, None, &now);
        let (published, source) = watch::channel(Some(idle));
        let metrics = Metrics::try_new(source, Role::Full, "status", "1").unwrap();
        let idle_families = metrics.collect();
        assert!(
            idle_families
                .iter()
                .all(|family| family.get_name() != "shukuzo_executing_block_seconds")
        );

        let mut running = status(&store, 0, None, &now);
        let started = now.instant.checked_sub(Duration::from_secs(2)).unwrap();
        Arc::get_mut(&mut running).unwrap().executing = Some((5, started));
        let _ = published.send_replace(Some(running));
        let active_families = metrics.collect();
        let samples = values(&active_families, "shukuzo_executing_block_seconds", None);
        assert_eq!(samples.len(), 1);
        assert!(samples[0] >= 2.0, "{samples:?}");
    }

    #[test]
    fn pre_epoch_clock_has_no_unsigned_process_start_sample() {
        let (_directory, store, _) = crate::tests::closing_store();
        let snapshot = status(
            &store,
            0,
            None,
            &Moment {
                instant: Moment::now().instant,
                wall: SystemTime::UNIX_EPOCH - Duration::from_secs(1),
            },
        );
        let (_published, source) = watch::channel(Some(snapshot));
        let families = Metrics::try_new(source, Role::Full, "status", "1").unwrap().collect();
        assert_eq!(
            values(&families, "substrate_process_start_time_seconds", None),
            Vec::<f64>::new()
        );
        assert_eq!(values(&families, "substrate_block_height", Some("best")), [0.0]);
    }
}
