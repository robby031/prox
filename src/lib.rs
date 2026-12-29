mod cli;
mod config;
mod http_redirect;
mod lb;
mod metrics_endpoint;
mod proxy;
pub mod telemetry;

pub use cli::Cli;
pub use config::{Config, ConfigSections};

use crate::{
    lb::health,
    proxy::proxy_l7::{RunContext, router::RouterContext},
};
use anyhow::Result;
use arc_swap::ArcSwap;
use lb::round_robin::RoundRobin;
use proxy::proxy_l7::L7Router;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::signal::unix::{SignalKind, signal};
use tokio_util::sync::CancellationToken;

pub fn check(cfg: &ConfigSections) -> Result<()> {
    if let Some(l4) = &cfg.l4 {
        l4.validate()?;
    }
    if let Some(l7) = &cfg.l7 {
        l7.validate()?;
        proxy::proxy_l7::validate_config_assets(l7)?;
    }
    Ok(())
}

pub async fn run(cfg: ConfigSections, config_path: PathBuf) -> Result<()> {
    let metrics_handle = metrics_endpoint::init()?;
    let secret = std::env::var("PROX_SECRET").ok().filter(|s| !s.is_empty());

    let l4_pool = cfg.l4.as_ref().map(|l4| {
        Arc::new(ArcSwap::from_pointee(RoundRobin::new_with_options(
            "l4",
            l4.backends.clone(),
            l4.backup_backends.clone(),
            &l4.backend_weights,
            l4.timeout_ms,
            l4.balance,
            None,
        )))
    });

    let mut l4_health = match (&l4_pool, &cfg.l4) {
        (Some(pool), Some(l4)) => Some(health::spawn(pool.load_full(), l4.interval_health)),
        _ => None,
    };

    let l7_router = cfg
        .l7
        .as_ref()
        .map(|l7| build_router(l7, secret.clone()).map(|router| Arc::new(ArcSwap::from(router))))
        .transpose()?;
    let tls = cfg
        .l7
        .as_ref()
        .and_then(|l7| l7.tls.as_ref())
        .map(|tls| {
            proxy::proxy_l7::tls::load_tls_acceptor(tls)
                .map(|acceptor| (acceptor, tls.tls_handshake_timeout))
        })
        .transpose()?;

    let shutdown = CancellationToken::new();
    let mut sigterm = signal(SignalKind::terminate())?;
    let trigger = shutdown.clone();
    tokio::spawn(async move {
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
        tracing::warn!("shutting down...");
        trigger.cancel();
    });

    let mut sighup = signal(SignalKind::hangup())?;
    let reload_shutdown = shutdown.clone();
    let reload_l4 = l4_pool.clone();
    let reload_l7 = l7_router.clone();
    let initial_cfg = cfg.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = reload_shutdown.cancelled() => break,
                received = sighup.recv() => {
                    if received.is_none() { break; }
                }
            }

            let updated = match Config::load(&config_path) {
                Ok(config) => config.config,
                Err(err) => {
                    tracing::warn!("config reload failed: {err:#}");
                    continue;
                }
            };

            if let (Some(current), Some(next)) = (&initial_cfg.l4, &updated.l4) {
                if current.listen_addr != next.listen_addr {
                    tracing::warn!("config.l4.listen_addr changed; restart required");
                }
                if current.graceful_shutdown_timeout_sec != next.graceful_shutdown_timeout_sec {
                    tracing::warn!(
                        "config.l4.graceful_shutdown_timeout_sec changed; restart required"
                    );
                }
            }
            if let (Some(current), Some(next)) = (&initial_cfg.l7, &updated.l7) {
                if current.listen_addr != next.listen_addr {
                    tracing::warn!("config.l7.listen_addr changed; restart required");
                }
                if current.tls != next.tls {
                    tracing::warn!("config.l7.tls changed; restart required");
                }
                if current.max_connections != next.max_connections {
                    tracing::warn!("config.l7.max_connections changed; restart required");
                }
                if current.max_body_bytes != next.max_body_bytes {
                    tracing::warn!("config.l7.max_body_bytes changed; restart required");
                }
                if current.graceful_shutdown_timeout_sec != next.graceful_shutdown_timeout_sec {
                    tracing::warn!(
                        "config.l7.graceful_shutdown_timeout_sec changed; restart required"
                    );
                }
                if current.headers.header_read_timeout_sec != next.headers.header_read_timeout_sec {
                    tracing::warn!(
                        "config.l7.headers.header_read_timeout_sec changed; restart required"
                    );
                }
            }
            if initial_cfg.metrics.listen_addr != updated.metrics.listen_addr {
                tracing::warn!("config.metrics.listen_addr changed; restart required");
            }
            if initial_cfg
                .l7
                .as_ref()
                .and_then(|l7| l7.http_redirect.as_ref())
                != updated.l7.as_ref().and_then(|l7| l7.http_redirect.as_ref())
            {
                tracing::warn!("config.l7.http_redirect changed; restart required");
            }

            let next_router = match (&reload_l7, &updated.l7) {
                (Some(_), Some(l7)) => match build_router(l7, secret.clone()) {
                    Ok(router) => Some(router),
                    Err(err) => {
                        tracing::warn!("config reload failed: {err:#}");
                        continue;
                    }
                },
                _ => None,
            };

            if let (Some(pool), Some(l4)) = (&reload_l4, &updated.l4) {
                let next = Arc::new(RoundRobin::new_with_options(
                    "l4",
                    l4.backends.clone(),
                    l4.backup_backends.clone(),
                    &l4.backend_weights,
                    l4.timeout_ms,
                    l4.balance,
                    None,
                ));
                let next_health = health::spawn(Arc::clone(&next), l4.interval_health);
                pool.store(next);
                if let Some(old_health) = l4_health.replace(next_health) {
                    old_health.abort();
                }
            }
            if let (Some(router), Some(next)) = (&reload_l7, next_router) {
                router.swap(next).stop_tasks();
            }
            if reload_l4.is_some() != updated.l4.is_some()
                || reload_l7.is_some() != updated.l7.is_some()
            {
                tracing::warn!("adding or removing a proxy section requires restart");
            }
            tracing::info!("config reloaded");
        }
        if let Some(task) = l4_health {
            task.abort();
        }
        if let Some(router) = reload_l7 {
            router.load().stop_tasks();
        }
    });

    let l4 = async {
        if let (Some(l4), Some(pool)) = (&cfg.l4, l4_pool) {
            proxy::proxy_l4::run(
                &l4.listen_addr,
                pool,
                shutdown.clone(),
                l4.graceful_shutdown_timeout_sec,
            )
            .await?;
        }
        anyhow::Ok(())
    };

    let l7 = async {
        if let (Some(l7), Some(router)) = (&cfg.l7, l7_router) {
            let ctx = RunContext {
                listen_addr: &l7.listen_addr,
                router,
                tls,
                shutdown: shutdown.clone(),
                max_connections: l7.max_connections,
                header_read_timeout_sec: l7.headers.header_read_timeout_sec,
                max_body_bytes: l7.max_body_bytes,
                graceful_shutdown_timeout_sec: l7.graceful_shutdown_timeout_sec,
            };
            proxy::proxy_l7::run(ctx).await?;
        }
        anyhow::Ok(())
    };

    let metrics = metrics_endpoint::run(&cfg.metrics.listen_addr, metrics_handle, shutdown.clone());

    let redirect = async {
        if let Some(redirect) = cfg.l7.as_ref().and_then(|l7| l7.http_redirect.as_ref()) {
            http_redirect::run(&redirect.listen_addr, redirect.https_port, shutdown.clone())
                .await?;
        }
        anyhow::Ok(())
    };

    tokio::try_join!(l4, l7, metrics, redirect)?;
    Ok(())
}

fn build_router(l7: &config::l7::L7Config, secret: Option<String>) -> Result<Arc<L7Router>> {
    let fallback = Arc::new(RoundRobin::new_with_options(
        "l7",
        l7.backends.clone(),
        l7.backup_backends.clone(),
        &l7.backend_weights,
        l7.timeout_ms,
        l7.balance,
        l7.circuit_breaker.as_ref().map(|config| config.settings()),
    ));

    let ctx = RouterContext {
        routes_cfg: l7.routes.clone(),
        fallback,
        fallback_timeout_ms: l7.timeout_ms,
        fallback_max_attempt: l7.max_attempt,
        fallback_headers: l7.headers.values.clone(),
        rate_limit_cfg: l7.rate_limit.clone(),
        secret,
        interval_health: l7.interval_health,
        backend_ca_cert: l7.backend_ca_cert.as_deref(),
        health_path: &l7.health_path,
        circuit_breaker_cfg: l7.circuit_breaker.clone(),
        error_page_paths: &l7.error_pages,
    };

    Ok(Arc::new(L7Router::new(ctx)?))
}

#[cfg(test)]
mod tests {
    use super::*;
    use hyper::HeaderMap;

    #[tokio::test]
    async fn circuit_breaker_config_applies_to_fallback_and_route() {
        let config: config::l7::L7Config = toml::from_str(
            "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:1']\n[circuit_breaker]\nfailure_threshold = 2\ncooldown_sec = 30\n[[routes]]\nprefix = '/api'\nbackends = ['127.0.0.1:2']\ncircuit_breaker = { failure_threshold = 1, cooldown_sec = 30 }",
        )
        .unwrap();
        config.validate().unwrap();
        let router = build_router(&config, None).unwrap();
        router.stop_tasks();

        let fallback = router.select_pool("/other", &HeaderMap::new()).0;
        let (_, guard) = fallback.reserve_available().unwrap();
        guard.record_failure();
        assert!(fallback.reserve_available().is_some());

        let route = router.select_pool("/api", &HeaderMap::new()).0;
        let (_, guard) = route.reserve_available().unwrap();
        guard.record_failure();
        assert!(route.reserve_available().is_none());
    }

    #[tokio::test]
    async fn backup_config_applies_to_fallback_and_route() {
        let config: config::l7::L7Config = toml::from_str(
            "listen_addr = '127.0.0.1:8080'\nbackends = ['127.0.0.1:1']\nbackup_backends = ['127.0.0.1:2']\nbackend_weights = { '127.0.0.1:1' = 3 }\n[[routes]]\nprefix = '/api'\nbackends = ['127.0.0.1:3']\nbackup_backends = ['127.0.0.1:4']\nbackend_weights = { '127.0.0.1:3' = 2 }",
        ).unwrap();
        config.validate().unwrap();
        let router = build_router(&config, None).unwrap();
        router.stop_tasks();

        let fallback = router.select_pool("/other", &HeaderMap::new()).0;
        assert_eq!(fallback.reserve_available().unwrap().0, "127.0.0.1:1");
        fallback.mark_down("127.0.0.1:1");
        assert_eq!(fallback.reserve_available().unwrap().0, "127.0.0.1:2");

        let route = router.select_pool("/api", &HeaderMap::new()).0;
        assert_eq!(route.reserve_available().unwrap().0, "127.0.0.1:3");
        route.mark_down("127.0.0.1:3");
        assert_eq!(route.reserve_available().unwrap().0, "127.0.0.1:4");
    }
}
