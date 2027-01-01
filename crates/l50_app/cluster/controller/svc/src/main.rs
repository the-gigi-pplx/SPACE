use clap::Parser;
use pplx_space_cluster_controller_server::{
    ClusterControllerConfig, DEFAULT_LEASE_NAMESPACE, SERVICE_NAME,
};

#[derive(Parser)]
#[command(
    name = "space-cluster-controller",
    about = "SPACE cluster controller: leader-elected reconciler set",
    version,
    disable_version_flag = true
)]
struct Cli {
    /// Print version.
    #[arg(short = 'v', long = "version", action = clap::ArgAction::Version)]
    _version: (),

    /// PostgreSQL connection string for the control-plane database.
    #[arg(long, env = "POSTGRES_CONNECTION_STRING", hide_env_values = true)]
    postgres_connection_string: String,

    /// Namespace of the leadership `Lease`; the downward-API pod namespace.
    #[arg(long, env = "POD_NAMESPACE", default_value = DEFAULT_LEASE_NAMESPACE)]
    pod_namespace: String,

    /// The reader level this pod is labelled with
    /// (`pplx_space_cluster_controller_server::reader_level::READER_LEVEL_FLAG`): the binary
    /// refuses to run at any other, so the label names the binary it runs.
    #[arg(long)]
    reader_level: Option<u32>,
}

impl From<Cli> for ClusterControllerConfig {
    fn from(cli: Cli) -> Self {
        let lease_namespace = match cli.pod_namespace.trim() {
            "" => DEFAULT_LEASE_NAMESPACE.to_string(),
            namespace => namespace.to_string(),
        };
        Self {
            database_url: cli.postgres_connection_string,
            lease_namespace,
        }
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    pplx_space_cluster_controller_server::reader_level::running_at(cli.reader_level)?;
    let telemetry = pplx_space_service_host::init_service(SERVICE_NAME)?;
    let shutdown_token = pplx_space_service_lifecycle::shutdown::shutdown_token();

    let result = pplx_space_cluster_controller_server::run(cli.into(), shutdown_token).await;
    pplx_space_service_host::shutdown_telemetry(telemetry).await;
    Ok(result?)
}
