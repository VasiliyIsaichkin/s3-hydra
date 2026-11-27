use clap::Parser;
use s3_hydra::{
	management::Management,
	runtime::config::{CommandKind, Config},
	sources,
	state::database::Pools,
};
#[derive(Parser)]
struct Args {
	#[arg(long)]
	config: String,
	#[arg(long)]
	source: Option<uuid::Uuid>,
	#[arg(long)]
	operation: Option<uuid::Uuid>,
	#[arg(long)]
	resume: Option<uuid::Uuid>,
}
#[tokio::main]
async fn main() {
	let args = Args::parse();
	let result = Box::pin(run(args)).await;
	match result {
		Ok(value) => {
			println!("{value}");
			if value["status"] != "PASS" {
				std::process::exit(1);
			}
		}
		Err(_) => {
			eprintln!("source_probe_failed");
			std::process::exit(1);
		}
	}
}
async fn run(args: Args) -> Result<serde_json::Value, Box<dyn std::error::Error>> {
	let c = Config::parse(&std::fs::read_to_string(args.config)?)?.validate(CommandKind::Serve)?;
	let pools = Pools::new(&c.config.database, c.postgres_dsn.as_ref().ok_or("config")?)?;
	pools.check().await?;
	pools.check_identity(c.config.installation_id, c.config.site_id).await?;
	let state = Management::new(&c, pools.management).await?;
	if let Some(operation) = args.operation {
		for _ in 0..900 {
			let c = state.pool.get().await?;
			let row = c.query_one("SELECT report FROM source_operation WHERE id=$1", &[&operation]).await?;
			if let Some(report) = row.get::<_, Option<serde_json::Value>>(0) {
				return Ok(report);
			}
			drop(c);
			tokio::time::sleep(std::time::Duration::from_secs(1)).await;
		}
		return Err("operation_wait_timeout".into());
	}
	let source = args.source.ok_or("source_required")?;
	let result = tokio::spawn(async move { Box::pin(sources::service::diagnose(&state, source, args.resume)).await }).await?;
	Ok(match result {
		Ok(report) => report,
		Err(error) => {
			serde_json::json!({"status":"FAIL","error":{"code":error.code,"state":error.state}})
		}
	})
}
