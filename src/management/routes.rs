use serde::Deserialize;
use std::sync::OnceLock;

#[derive(Deserialize)]
struct Registry {
	operations: Vec<Route>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Route {
	pub operation_id: String,
	method: String,
	path: String,
	roles: Vec<String>,
	pub required_headers: Vec<String>,
}

impl Route {
	pub(super) fn anonymous(&self) -> bool {
		self.roles.iter().any(|role| role == "anonymous")
	}

	pub(super) fn allows(&self, full: bool) -> bool {
		let role = if full { "full_access" } else { "read_only" };
		self.roles.iter().any(|allowed| allowed == role)
	}
}

pub(super) fn lookup(method: &str, path: &str) -> Option<&'static Route> {
	static REGISTRY: OnceLock<Registry> = OnceLock::new();
	let registry = REGISTRY.get_or_init(|| {
		let mut registry: Registry =
			serde_json::from_str(include_str!("../../docs/contracts/P14-acceptance-cases.json")).expect("checked P14 management route contract");
		registry.operations.push(Route {
			operation_id: "getOverviewAttention".into(),
			method: "GET".into(),
			path: "/api/v1/overview/attention".into(),
			roles: vec!["full_access".into(), "read_only".into()],
			required_headers: Vec::new(),
		});
		registry
	});
	registry.operations.iter().find(|entry| {
		entry.method == method
			&& entry.path.split('/').count() == path.split('/').count()
			&& entry
				.path
				.split('/')
				.zip(path.split('/'))
				.all(|(expected, actual)| expected == actual || (expected.starts_with('{') && !actual.is_empty()))
	})
}

#[cfg(test)]
mod tests {
	use super::lookup;

	#[test]
	fn p15_attention_requires_a_session_and_allows_both_roles() {
		let path = "/api/v1/overview/attention";
		let route = lookup("GET", path).expect("the registered attention endpoint");
		assert_eq!(route.operation_id, "getOverviewAttention");
		assert!(!route.anonymous());
		assert!(route.allows(false));
		assert!(route.allows(true));
		assert!(lookup("POST", path).is_none());
		assert!(lookup("GET", "/api/v1/overview/unknown").is_none());
	}
}
