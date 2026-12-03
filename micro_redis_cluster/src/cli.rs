//! Command-line options

use clap::Parser;

/// Options for starting the server.
#[derive(Parser, Debug)]
#[command(name = "micro-redis", about = "A small Redis-compatible server")]
pub struct Args {
    /// Address to bind to (use 0.0.0.0 to accept clients from other machines)
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,

    /// Port to listen on
    #[arg(short, long, default_value_t = 6379)]
    pub port: u16,

    /// The address other machines use to reach this node ("ip:port")
    #[arg(long)]
    pub advertise: Option<String>,

    /// Serve lone node (e.g. for benchmarking)
    #[arg(long)]
    pub standalone: bool,
}

impl Args {
    /// The address this node is known by in the ring
    pub fn advertised(&self) -> Result<String, String> {
        match &self.advertise {
            Some(addr) => Ok(addr.clone()),

            None if self.host == "0.0.0.0" || self.host == "::" => Err(format!(
                "binding {} needs --advertise <ip:port>, the address other machines use",
                self.host
            )),

            None => Ok(format!("{}:{}", self.host, self.port)),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_real_redis() {
        let args = Args::try_parse_from(["micro-redis"]).unwrap();
        assert_eq!(args.port, 6379);
        assert_eq!(args.host, "127.0.0.1");
    }

    #[test]
    fn port_and_host_can_be_set() {
        let args =
            Args::try_parse_from(["micro-redis", "--port", "7000", "--host", "0.0.0.0"]).unwrap();
        assert_eq!(args.port, 7000);
        assert_eq!(args.host, "0.0.0.0");
        assert_eq!(
            Args::try_parse_from(["micro-redis", "-p", "7001"])
                .unwrap()
                .port,
            7001
        );
    }

    #[test]
    fn the_advertised_address_defaults_to_host_and_port() {
        let args = Args::try_parse_from(["node", "--port", "7001"]).unwrap();
        assert_eq!(args.advertised(), Ok("127.0.0.1:7001".to_string()));
    }

    #[test]
    fn the_advertised_address_can_be_set() {
        let args = Args::try_parse_from([
            "node",
            "--host",
            "0.0.0.0",
            "--port",
            "7001",
            "--advertise",
            "192.168.1.20:7001",
        ])
        .unwrap();
        assert_eq!(args.advertised(), Ok("192.168.1.20:7001".to_string()));
    }

    #[test]
    fn binding_every_interface_requires_an_advertised_address() {
        let args = Args::try_parse_from(["node", "--host", "0.0.0.0", "--port", "7001"]).unwrap();
        assert!(args.advertised().is_err());
    }

    #[test]
    fn invalid_ports_are_rejected() {
        assert!(Args::try_parse_from(["micro-redis", "--port", "70000"]).is_err());
        assert!(Args::try_parse_from(["micro-redis", "--port", "abc"]).is_err());
    }
}
