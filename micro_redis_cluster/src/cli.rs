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
    fn invalid_ports_are_rejected() {
        assert!(Args::try_parse_from(["micro-redis", "--port", "70000"]).is_err());
        assert!(Args::try_parse_from(["micro-redis", "--port", "abc"]).is_err());
    }
}
