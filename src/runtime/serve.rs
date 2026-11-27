use axum::{Json, Router, http::StatusCode, routing::get};
use std::{future::Future, net::SocketAddr};

pub async fn serve_management(
	config: &super::config::Config,
	state: std::sync::Arc<crate::management::Management>,
	pools: crate::state::database::Pools,
	lab_stdin_shutdown: bool,
) -> Result<(), std::io::Error> {
	let lifecycle = state.lifecycle.clone();
	lifecycle.starting();
	crate::state::instances::register(&state.pool, config.site_id, config.instance_id)
		.await
		.map_err(std::io::Error::other)?;
	let management = tokio::net::TcpListener::bind(config.listeners.management).await?;
	let s3_listener = tokio::net::TcpListener::bind(config.listeners.s3).await?;
	let operations = tokio::net::TcpListener::bind(config.listeners.operations).await?;
	let peer_listener = if config.replication.enabled {
		Some(tokio::net::TcpListener::bind(config.listeners.peer).await?)
	} else {
		None
	};
	let writer = state.is_writer();
	let readiness_pool = state.pool.clone();
	let ready_lifecycle = lifecycle.clone();
	let ready_recovery = state.recovery.clone();
	let initial_ready = state.recovery.permits_background();
	let initial_s3_ready = state.recovery.permits_s3();
	let (installation, site, schema) = (config.installation_id, config.site_id, crate::state::migrations::MIGRATIONS.len() as i64);
	let operations_router = Router::new().route("/livez", get(async || Json(serde_json::json!({"live":true})))).route(
		"/readyz",
		get(move || {
			let pool = readiness_pool.clone();
			let lifecycle = ready_lifecycle.clone();
			let guard = ready_recovery.clone();
			async move {
				let checked=tokio::time::timeout(std::time::Duration::from_millis(400),async {
					let client=pool.get().await.ok()?;
					let row=client.query_one("SELECT EXISTS(SELECT 1 FROM runtime_state WHERE installation_id=$1 AND site_id=$2 AND epoch=$4 AND NOT recovery_required AND writer_ready) AND (SELECT count(*) FROM schema_migration)=$3,(SELECT epoch FROM database_recovery),(SELECT recovery_required FROM database_recovery)",&[&installation,&site,&schema,&guard.epoch]).await.ok()?;
					Some((row.get::<_,bool>(0),row.get::<_,i64>(1),row.get::<_,bool>(2)))
				}).await;
				let (pg_ready,epoch,required)=match checked { Ok(Some((ready,epoch,required)))=>(ready,Some(epoch),Some(required)),_=>(false,None,None) };
				let _=guard.observe(pg_ready);
				let ready=lifecycle.is_serving() && pg_ready;
				(
					if ready { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE },
					Json(
						serde_json::json!({"managementReady":ready,"s3Ready":ready && guard.permits_s3(),"stage":"P10","lifecycle":lifecycle.phase(),"recoveryEpoch":epoch,"expectedRecoveryEpoch":guard.epoch,"recoveryRequired":required,"scope":"ingress; bucket inventory and replica convergence are separate"}),
					),
				)
			}
		}),
	);
	let (shutdown, rx) = tokio::sync::watch::channel(false);
	let guard = state.recovery.clone();
	let guard_pool = state.pool.clone();
	let mut guard_rx = rx.clone();
	let recovery_monitor = tokio::spawn(async move {
		loop {
			tokio::select! {_=guard_rx.changed()=>break,_=tokio::time::sleep(std::time::Duration::from_secs(1))=>{}}
			let checked = tokio::time::timeout(std::time::Duration::from_millis(400), async {
				let client = guard_pool.get().await.map_err(|_| crate::state::StateError::Unavailable)?;
				guard.check(&**client).await
			})
			.await;
			if !matches!(checked, Ok(Ok(()))) {
				let _ = guard.observe(false);
			}
		}
	});
	let mut heartbeat_rx = rx.clone();
	let heartbeat_pool = state.pool.clone();
	let instance = config.instance_id;
	let heartbeat = tokio::spawn(async move {
		loop {
			tokio::select! {_=heartbeat_rx.changed()=>break,_=tokio::time::sleep(std::time::Duration::from_secs(5))=>{
				if crate::state::instances::heartbeat(&heartbeat_pool,site,instance).await.is_err(){eprintln!("instance_heartbeat_pending");}
			}}
		}
	});
	let s3_state = crate::objects::ObjectService::new(state.clone(), pools, config);
	let metrics = s3_state.clone();
	let operations_router = operations_router.route(
		"/metrics",
		get(move || {
			let state = metrics.clone();
			async move {
				(
					[("content-type", "text/plain; version=0.0.4")],
					format!(
						"{}s3_hydra_open_connections {}\ns3_hydra_connection_limit {}\ns3_hydra_admitted_tasks {}\ns3_hydra_queued_requests {}\n",
						state.budget.prometheus(),
						state.connection_limits.max_connections - state.connections.available_permits(),
						state.connection_limits.max_connections,
						state.management.lifecycle.active(),
						state.queued_requests()
					),
				)
			}
		}),
	);
	let s3_rx = rx.clone();
	let background = s3_state.background();
	let dsn = secrecy::SecretString::from(std::env::var(&config.database.dsn_env).map_err(|_| std::io::Error::other("database_environment_missing"))?);
	let (observer_wake, observer_notifications) =
		crate::state::database::notifications(&config.database, &dsn, rx.clone(), state.feed.dirty.clone(), state.feed.published.clone())
			.map_err(std::io::Error::other)?;
	let events = tokio::spawn(crate::management::run_events(state.clone(), rx.clone()));
	let mut peer_workers = Vec::new();
	let mut recovery_peer = None;
	let mut recovery_memory = std::sync::Arc::new(tokio::sync::Semaphore::new(32 * 1024 * 1024));
	if let Some(listener) = peer_listener {
		let context = state.peer_context.ok_or_else(|| std::io::Error::other("peer_context_required"))?;
		let pool = crate::state::database::pool(&config.database, &dsn, config.replication.peer.pg_pool_size).map_err(std::io::Error::other)?;
		let service = crate::replication::service::Service {
			context,
			config: config.replication.peer.clone(),
			pool,
			absence: config.replication.rejoin.manual_review_after,
			recovery: state.recovery.clone(),
			keyring: state.keyring.clone(),
		};
		let gate = crate::replication::identity::Gate::new(context, &service.config);
		recovery_peer = Some(service.clone());
		recovery_memory = gate.memory.clone();
		peer_workers.push(tokio::spawn(crate::replication::service::serve(
			listener,
			service.clone(),
			gate.clone(),
			rx.clone(),
		)));
		peer_workers.push(tokio::spawn(crate::replication::connector::publish_apply(
			service.clone(),
			state.clone(),
			gate.clone(),
			observer_wake.peer.clone(),
			rx.clone(),
		)));
		for remote in &service.config.sites {
			if remote.id != context.site {
				let task = crate::replication::connector::run(
					service.clone(),
					remote.clone(),
					config.instance_id,
					gate.clone(),
					observer_wake.peer.clone(),
					rx.clone(),
				);
				peer_workers.push(tokio::spawn(async move {
					task.await;
					Ok(())
				}));
			}
		}
	}
	let recovery_coordinator = tokio::spawn(
		std::sync::Arc::new(crate::recovery::worker::Worker {
			management: state.clone(),
			objects: Some(background.clone()),
			peer: recovery_peer,
			memory: recovery_memory,
			instance: config.instance_id,
		})
		.serve(observer_wake.recovery.clone(), rx.clone()),
	);
	let foreground_publisher = tokio::spawn(crate::objects::foreground_pressure::publish(background.clone(), rx.clone()));
	let foreground_observer = tokio::spawn(crate::objects::foreground_pressure::observe(
		background.clone(),
		observer_wake.foreground_pressure,
		rx.clone(),
	));
	let pressure = state.backpressure.clone();
	let pressure_wake = observer_wake.backpressure;
	let mut pressure_shutdown = rx.clone();
	let source_backpressure = tokio::spawn(async move {
		loop {
			tokio::select! {_=pressure_shutdown.changed()=>break,result=pressure.refresh()=>{if result.is_err(){eprintln!("source_backpressure_refresh_pending");}}}
			tokio::select! {_=pressure_shutdown.changed()=>break,_=pressure_wake.notified()=>{},_=tokio::time::sleep(std::time::Duration::from_secs(30))=>{}}
		}
	});
	let observer = tokio::spawn(writer_task(
		writer,
		rx.clone(),
		crate::objects::observation::serve(background.clone(), observer_wake.observation, rx.clone()),
	));
	let native_policy = tokio::spawn(writer_task(
		writer,
		rx.clone(),
		crate::native_policy::serve(background.clone(), observer_wake.native_policy, rx.clone()),
	));
	let inventory_state = background.clone();
	let recovery_state = background.clone();
	let multipart_state = background.clone();
	let mut multipart_rx = rx.clone();
	let multipart = tokio::spawn(async move {
		if !writer {
			let _ = multipart_rx.changed().await;
			return;
		}
		loop {
			tokio::select! {_=multipart_rx.changed()=>break,_=tokio::time::sleep(std::time::Duration::from_millis(250))=>{}}
			tokio::select! {_=multipart_rx.changed()=>break,result=crate::objects::multipart::pending(&multipart_state)=>{if result.is_err(){eprintln!("multipart_cleanup_pending");}}}
		}
	});
	let mut repair_workers = tokio::task::JoinSet::new();
	for _ in 0..s3_state.repair_concurrency {
		let service = background.clone();
		let mut stopping = rx.clone();
		repair_workers.spawn(async move {
			if !writer {
				let _ = stopping.changed().await;
				return;
			}
			loop {
				tokio::select! {_=stopping.changed()=>break,_=tokio::time::sleep(std::time::Duration::from_millis(250))=>{}}
				tokio::select! {_=stopping.changed()=>break,result=crate::objects::repair::pending(&service)=>{if result.is_err(){eprintln!("replica_repair_pending");}}}
			}
		});
	}
	let mut recovery_rx = rx.clone();
	let recovery = tokio::spawn(async move {
		if !writer {
			let _ = recovery_rx.changed().await;
			return;
		}
		loop {
			tokio::select! {
				_=recovery_rx.changed()=>break,
				_=tokio::time::sleep(std::time::Duration::from_millis(250))=>{
					tokio::select! {
						_=recovery_rx.changed()=>break,
						result=crate::objects::resolver::pending(&recovery_state)=>{
							if result.is_err(){eprintln!("object_resolution_unavailable");}
						}
					}
				}
			}
		}
	});
	let mut inventory_rx = rx.clone();
	let inventory = tokio::spawn(async move {
		if !writer {
			let _ = inventory_rx.changed().await;
			return;
		}
		loop {
			tokio::select! {
				_=inventory_rx.changed()=>break,
				_=tokio::time::sleep(std::time::Duration::from_millis(250))=>{
					tokio::select!{_=inventory_rx.changed()=>break,result=crate::objects::inventory::pending(&inventory_state)=>{if result.is_err(){eprintln!("inventory_unavailable");}}}
				}
			}
		}
	});
	let native_shutdown = s3_state.clone();
	let s3_server = tokio::spawn(crate::s3::serve(s3_listener, s3_state, s3_rx));
	let mut rx2 = rx.clone();
	let mut rx4 = rx.clone();
	let mut rx5 = rx;
	let diagnostic_state = state.clone();
	let runtime_pool = state.pool.clone();
	let diagnostics = tokio::spawn(async move {
		if !writer {
			let _ = rx5.changed().await;
			return;
		}
		loop {
			tokio::select! {
				_=rx5.changed()=>break,
				_=tokio::time::sleep(std::time::Duration::from_secs(1))=>{
					tokio::select! {
						_=rx5.changed()=>break,
						result=crate::sources::recovery::pending(&diagnostic_state)=>{
							if result.is_err(){eprintln!("source_recovery_unavailable");}
						}
					}
				}
			}
		}
	});
	let rotation_state = state.clone();
	let rotation = tokio::spawn(async move {
		if !writer {
			let _ = rx4.changed().await;
			return;
		}
		loop {
			tokio::select! {_=rx4.changed()=>break,_=tokio::time::sleep(std::time::Duration::from_secs(30))=>{if rotation_state.recovery.permits_background() && crate::management::keys::rewrap_batch(&rotation_state).await.is_err(){eprintln!("credential_rewrap_unavailable");}}}
		}
	});
	let event_drain = state.clone();
	let admin = tokio::spawn(async move {
		axum::serve(management, crate::management::router(state).into_make_service_with_connect_info::<SocketAddr>())
			.with_graceful_shutdown(async move {
				let _ = rx2.changed().await;
			})
			.await
	});
	let (ops_stop, ops_done) = tokio::sync::oneshot::channel();
	let ops = tokio::spawn(async move {
		axum::serve(operations, operations_router)
			.with_graceful_shutdown(async move {
				let _ = ops_done.await;
			})
			.await
	});
	lifecycle.start();
	println!(
		"{}",
		serde_json::json!({"event":"operations_listening","managementReady":initial_ready,"s3Ready":initial_s3_ready,"stage":"P10"})
	);
	shutdown_signal(lab_stdin_shutdown).await;
	let deadline = lifecycle.begin_drain(config.shutdown.grace_period);
	event_drain.feed.drain();
	let _ = shutdown.send(true);
	let workers = vec![
		recovery_coordinator,
		recovery_monitor,
		observer,
		native_policy,
		observer_notifications,
		events,
		source_backpressure,
		foreground_publisher,
		foreground_observer,
		rotation,
		diagnostics,
		inventory,
		recovery,
		multipart,
		heartbeat,
	];
	let mut aborts: Vec<_> = workers.iter().map(tokio::task::JoinHandle::abort_handle).collect();
	aborts.extend(peer_workers.iter().map(tokio::task::JoinHandle::abort_handle));
	aborts.extend([s3_server.abort_handle(), admin.abort_handle(), ops.abort_handle()]);
	let native_force = native_shutdown.clone();
	let drained = tokio::time::timeout_at(deadline, async move {
		for worker in workers {
			worker.await.map_err(std::io::Error::other)?;
		}
		for worker in peer_workers {
			worker.await.map_err(std::io::Error::other)??;
		}
		while let Some(result) = repair_workers.join_next().await {
			result.map_err(std::io::Error::other)?;
		}
		s3_server.await.map_err(std::io::Error::other)??;
		let native_drained = native_shutdown.finish_native(deadline).await;
		admin.await.map_err(std::io::Error::other)??;
		if crate::state::instances::stop(&runtime_pool, site, instance).await.is_err() {
			// A status heartbeat is not an object commit. Its TTL expires even
			// when the database/transport has already gone away during shutdown.
			eprintln!("instance_stop_heartbeat_pending");
		}
		let _ = ops_stop.send(());
		ops.await.map_err(std::io::Error::other)??;
		Ok::<bool, std::io::Error>(native_drained)
	})
	.await;
	let outcome = match drained {
		Ok(Ok(true)) => super::lifecycle::DrainOutcome::Drained,
		Ok(Ok(false)) | Err(_) => {
			for task in &aborts {
				task.abort();
			}
			native_force.finish_native(deadline).await;
			super::lifecycle::DrainOutcome::DeadlineReached
		}
		Ok(Err(error)) => {
			for task in &aborts {
				task.abort();
			}
			return Err(error);
		}
	};
	lifecycle.stop();
	println!(
		"{}",
		serde_json::json!({"event":"shutdown_complete","outcome":outcome,"admittedRemaining":lifecycle.active()})
	);
	Ok(())
}

async fn writer_task(writer: bool, mut stop: tokio::sync::watch::Receiver<bool>, task: impl Future<Output = ()>) {
	if writer {
		task.await;
	} else {
		let _ = stop.changed().await;
	}
}

pub fn operations_router() -> axum::Router {
	Router::new().route("/livez", get(async || Json(serde_json::json!({"live": true})))).route(
		"/readyz",
		get(async || {
			(
				StatusCode::SERVICE_UNAVAILABLE,
				Json(serde_json::json!({
					"managementReady": false,
					"s3Ready": false,
					"stage": "P02",
					"reason": "Управление с авторизацией и объектный S3 gateway ещё не реализованы"
				})),
			)
		}),
	)
}

pub async fn serve_operations(address: SocketAddr, shutdown: impl Future<Output = ()> + Send + 'static) -> Result<(), std::io::Error> {
	let listener = tokio::net::TcpListener::bind(address).await?;
	println!(
		"{}",
		serde_json::json!({"event": "operations_listening", "address": listener.local_addr()?.to_string(),
        "managementReady": false, "s3Ready": false})
	);
	axum::serve(listener, operations_router()).with_graceful_shutdown(shutdown).await
}

pub async fn shutdown_signal(lab_stdin_shutdown: bool) {
	if !lab_stdin_shutdown {
		process_shutdown_signal().await;
		return;
	}
	let (closed, done) = tokio::sync::oneshot::channel();
	// Отдельный std thread не удерживает Tokio runtime при ручном Ctrl+C.
	std::thread::spawn(move || {
		use std::io::Read;
		let mut stdin = std::io::stdin().lock();
		let mut buffer = [0_u8; 256];
		loop {
			match stdin.read(&mut buffer) {
				Ok(0) | Err(_) => break,
				Ok(_) => {}
			}
		}
		let _ = closed.send(());
	});
	tokio::select! {
		_ = process_shutdown_signal() => {},
		_ = done => {},
	}
}

async fn process_shutdown_signal() {
	#[cfg(unix)]
	if let Ok(mut terminate) = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
		tokio::select! {
			_ = terminate.recv() => {},
			_ = tokio::signal::ctrl_c() => {},
		}
		return;
	}
	let _ = tokio::signal::ctrl_c().await;
}
