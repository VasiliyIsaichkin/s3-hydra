use super::support::Database;
use s3_hydra::{
	replication::{self as p, service::Service},
	runtime::config::{Config, PeerSite},
	state,
};
use std::time::Duration;

pub struct Server {
	pub target: PeerSite,
	stop: tokio::sync::watch::Sender<bool>,
	task: tokio::task::JoinHandle<std::io::Result<()>>,
}
impl Server {
	pub async fn start(db: &Database) -> Self {
		let config = Config::parse(&std::fs::read_to_string(std::env::var("HYDRA_STATE_TEST_CONFIG").unwrap()).unwrap()).unwrap();
		let recovery = state::recovery::Guard::new(db.context.installation, db.context.site, 0);
		recovery.observe(true).unwrap();
		let service = Service {
			context: db.context,
			config: config.replication.peer,
			pool: db.pool.clone(),
			absence: Duration::from_secs(14 * 86400),
			recovery,
			keyring: db.keyring.clone(),
		};
		let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
		let target = PeerSite {
			id: db.context.site,
			name: "owned-p13-donor".into(),
			endpoint: format!("https://localhost:{}", listener.local_addr().unwrap().port()),
		};
		let gate = p::identity::Gate::new(db.context, &service.config);
		let (stop, rx) = tokio::sync::watch::channel(false);
		let task = tokio::spawn(p::service::serve(listener, service.clone(), gate, rx));
		Self { target, stop, task }
	}
	pub async fn close(mut self) {
		self.stop.send(true).unwrap();
		tokio::time::timeout(Duration::from_secs(5), &mut self.task).await.unwrap().unwrap().unwrap();
	}
}
impl Drop for Server {
	fn drop(&mut self) {
		self.task.abort();
	}
}
