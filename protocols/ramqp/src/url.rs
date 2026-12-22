//! What a `ramqp://` URL's path means, by `url-format`:
//!
//! - `default`: `[/VHOST][/queue/NAME | /exchange/NAME[/KEY] | /topic/KEY]`. A single segment is the
//!   vhost, as in RabbitMQ's own URIs. After an alias, the path is always (the rest of) the
//!   destination.
//! - `legacy`: the path is the destination and a bare name is a queue, as pub read URLs before 1.2.
//! - `strict`: RabbitMQ's URI specification (<https://www.rabbitmq.com/docs/uri-spec>). The path is
//!   the vhost, one segment; destinations come from `--dest` or the `destination` setting.
//!
//! Segments are split before they're percent-decoded, so `%2F` is a `/` inside a name.

use pub_core::endpoint::{Source, decode};
use pub_core::{Endpoint, Result, bail_kind};

use crate::message::escape_exchange;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Format {
    Default,
    Legacy,
    Strict,
}

impl Format {
    fn of(ep: &Endpoint) -> Format {
        // Settings are validated before this: anything else has been reported.
        match ep.prop("url-format") {
            Some("legacy") => Format::Legacy,
            Some("strict") => Format::Strict,
            _ => Format::Default,
        }
    }
}

/// What the URL names; `None` leaves it to the settings.
#[derive(Debug, Default, PartialEq, Eq)]
struct Parts {
    vhost: Option<String>,
    destination: Option<String>,
}

fn parse(ep: &Endpoint) -> Result<Parts> {
    match Format::of(ep) {
        Format::Default => parse_default(ep),
        Format::Legacy => Ok(parse_legacy(ep)),
        Format::Strict => parse_strict(ep),
    }
}

fn parse_default(ep: &Endpoint) -> Result<Parts> {
    let mut own = ep
        .url_path
        .strip_prefix('/')
        .unwrap_or(&ep.url_path)
        .to_string();
    let mut typed = match ep.alias_path.as_str() {
        "/" => String::new(),
        p => p.to_string(),
    };
    // A `#` starts a URL's fragment, but in a destination it's a routing key's wildcard.
    if let Some(f) = &ep.fragment {
        let last = if typed.is_empty() {
            &mut own
        } else {
            &mut typed
        };
        last.push_str("%23");
        last.push_str(&f.replace('%', "%25"));
    }
    let (own, typed) = (own.as_str(), typed.as_str());

    let (vhost, rest) = if starts_destination(own) || (is_kind(own) && !typed.is_empty()) {
        (None, format!("/{own}"))
    } else {
        let (vhost, rest) = match own.find('/') {
            Some(i) => own.split_at(i),
            None => (own, ""),
        };
        // An empty segment is the default vhost: ramqp://host//queue/orders.
        let vhost = Some(decode(vhost)).filter(|v| !v.is_empty());
        (vhost, rest.to_string())
    };
    let rest = match (rest.as_str(), typed) {
        ("/", "") => String::new(),
        (_, "") => rest,
        _ => format!("{}{typed}", rest.trim_end_matches('/')),
    };

    if rest.is_empty() {
        if is_kind(own.trim_end_matches('/')) && own.ends_with('/') {
            bail_kind!(Usage, "'{}': no name after /{own}", ep.target);
        }
        if ep.fragment.is_some() {
            bail_kind!(Usage, "'{}': a # in a vhost must be written %23", ep.target);
        }
        return Ok(Parts {
            vhost,
            destination: None,
        });
    }
    let destination = match destination_in(&rest) {
        Some(d) => d,
        // A bare name after an alias is a queue.
        None if !typed.is_empty() && rest == typed => {
            format!("/queue/{}", decode(typed.trim_start_matches('/')))
        }
        None => bail_kind!(
            Usage,
            "'{}': expected /queue/NAME, /exchange/NAME/KEY or /topic/KEY after the vhost '{}', not '{rest}' (a / in a vhost is written %2F; url-format = legacy reads the path as before pub 1.2)",
            ep.target,
            vhost.as_deref().unwrap_or("/"),
        ),
    };
    Ok(Parts {
        vhost,
        destination: Some(destination),
    })
}

fn parse_legacy(ep: &Endpoint) -> Parts {
    let mut name = ep.path.clone();
    // Not destinations then: queues with a slash in their names.
    if name.starts_with("/queues/") || name.starts_with("/exchanges/") {
        name.insert_str(0, "/queue");
    }
    if let Some(frag) = &ep.fragment {
        name.push('#');
        name.push_str(frag);
    }
    Parts {
        vhost: None,
        destination: Some(name).filter(|n| !n.is_empty()),
    }
}

fn parse_strict(ep: &Endpoint) -> Result<Parts> {
    const HOW: &str =
        "name the destination with --dest or the 'destination' setting (url-format = strict)";
    if !matches!(ep.alias_path.as_str(), "" | "/") {
        bail_kind!(
            Usage,
            "'{}': nothing can follow the alias; {HOW}",
            ep.target
        );
    }
    let vhost = ep.url_path.strip_prefix('/');
    if vhost.is_some_and(|v| v.contains('/')) {
        bail_kind!(
            Usage,
            "'{}': the path is the vhost, one segment (a / in it is written %2F); {HOW}",
            ep.target
        );
    }
    if ep.fragment.is_some() {
        bail_kind!(Usage, "'{}': a # in a vhost must be written %23", ep.target);
    }
    // The specification tells an absent vhost (the default) from an empty one (`ramqp://host/`).
    Ok(Parts {
        vhost: vhost.map(decode),
        destination: None,
    })
}

fn is_kind(segment: &str) -> bool {
    ["queue", "queues", "exchange", "exchanges", "topic"]
        .iter()
        .any(|k| k.eq_ignore_ascii_case(segment))
}

/// `queue/NAME` and the like, with something in NAME.
fn starts_destination(path: &str) -> bool {
    path.split_once('/')
        .is_some_and(|(kind, name)| is_kind(kind) && !name.is_empty())
}

/// An undecoded `/queue/NAME`, `/exchange/NAME[/KEY]` or `/topic/KEY`, as a destination
/// [`Target::parse`](crate::message::Target::parse) reads.
fn destination_in(path: &str) -> Option<String> {
    let path = path.strip_prefix('/')?;
    if !starts_destination(path) {
        return None;
    }
    let (kind, name) = path.split_once('/')?;
    Some(match kind.to_ascii_lowercase().as_str() {
        "topic" => format!("/topic/{}", decode(name)),
        "queue" | "queues" => format!("/queue/{}", decode(name)),
        _ => match name.split_once('/') {
            Some((ex, key)) => {
                format!("/exchange/{}/{}", escape_exchange(&decode(ex)), decode(key))
            }
            None => format!("/exchange/{}", escape_exchange(&decode(name))),
        },
    })
}

/// Check the URL and move its vhost to the `vhost` setting. The command line wins over the path,
/// and so does a query typed after an alias; both beat the configuration.
pub fn apply(ep: &mut Endpoint) -> Result<()> {
    if ep.prop("verify") == Some("verify_none") {
        bail_kind!(
            Config,
            "verify=verify_none would turn off certificate checks; if you mean that, use --insecure or insecure=true"
        );
    }
    let Some(vhost) = parse(ep)?.vhost else {
        return Ok(());
    };
    match (ep.sources.get("vhost"), ep.prop("vhost")) {
        (Some(Source::CommandLine), _) => return Ok(()),
        (Some(Source::Url), Some(_)) if ep.alias.is_some() => return Ok(()),
        (Some(Source::Url), Some(set)) if set != vhost => bail_kind!(
            Usage,
            "'{}' names two vhosts: '{vhost}' in the path and '{set}' in the query",
            ep.target
        ),
        _ => {}
    }
    ep.props.insert("vhost".into(), vhost);
    ep.names.insert("vhost".into(), "vhost".into());
    ep.sources.insert("vhost".into(), Source::Url);
    Ok(())
}

/// The URL's destination, else the `destination` setting.
pub fn destination(ep: &Endpoint) -> Option<String> {
    parse(ep)
        .ok()
        .and_then(|p| p.destination)
        .or_else(|| ep.prop("destination").map(str::to_string))
}

pub fn no_destination_hint(ep: &Endpoint) -> Option<String> {
    match Format::of(ep) {
        Format::Legacy => None,
        Format::Strict => Some(
            "use --dest, or set 'destination' on the alias (with url-format = strict the URL only names the vhost)"
                .into(),
        ),
        Format::Default => {
            let vhost = parse(ep).ok()?.vhost.filter(|v| v != "/")?;
            let segment = ep.url_path.trim_matches('/');
            Some(format!(
                "'{vhost}' in the URL is the vhost. For a queue of that name, use {scheme}://HOST/queue/{segment}; for one in that vhost, {scheme}://HOST/{segment}/queue/NAME or --dest. (url-format = legacy reads the path as before pub 1.2)",
                scheme = ep.scheme,
            ))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use pub_core::Config;
    use pub_core::exit_code;

    fn read(ep: &mut Endpoint) -> Result<(String, String)> {
        apply(ep)?;
        Ok((
            ep.prop("vhost").unwrap_or("(default)").to_string(),
            destination(ep).unwrap_or_else(|| "-".into()),
        ))
    }

    fn url(format: &str, url: &str) -> Result<(String, String)> {
        let mut ep = Endpoint::parse(url).unwrap();
        ep.set_prop("url-format", format);
        read(&mut ep)
    }

    /// `target` through an alias `p` for `base`.
    fn alias(format: &str, base: &str, target: &str) -> Result<(String, String)> {
        let text = format!("[alias \"p\"]\n\turl = \"{base}\"\n\turl-format = {format}\n");
        let cfg = Config {
            entries: pub_core::config::parse(&text, std::path::Path::new("t")).unwrap(),
            ..Default::default()
        };
        read(&mut Endpoint::resolve(target, &cfg).unwrap())
    }

    fn check(got: Result<(String, String)>, vhost: &str, dest: &str, what: &str) {
        let got = got.unwrap_or_else(|e| panic!("{what}: {e:#}"));
        assert_eq!((got.0.as_str(), got.1.as_str()), (vhost, dest), "{what}");
    }

    #[test]
    fn default_format() {
        for (u, vhost, dest) in [
            ("ramqp://h", "(default)", "-"),
            ("ramqp://h/", "(default)", "-"),
            ("ramqp://h//", "(default)", "-"),
            ("ramqp://h/%2F", "/", "-"),
            ("ramqp://h/v1", "v1", "-"),
            ("ramqp://h/v1/", "v1", "-"),
            ("ramqp://h/queue", "queue", "-"),
            ("ramqp://h/prod%2Feu", "prod/eu", "-"),
            ("ramqp://h/v1/queue/orders", "v1", "/queue/orders"),
            ("ramqp://h/v1/queues/orders", "v1", "/queue/orders"),
            ("ramqp://h/queue/orders", "(default)", "/queue/orders"),
            ("ramqp://h//queue/orders", "(default)", "/queue/orders"),
            ("ramqp://h/%2F/queue/orders", "/", "/queue/orders"),
            ("ramqp://h/queue/orders/", "(default)", "/queue/orders/"),
            ("ramqp://h/v1/topic/a.#%25/b", "v1", "/topic/a.#%/b"),
            ("ramqp://h/queue/a%2Fb", "(default)", "/queue/a/b"),
            ("ramqp://h/v1/exchange/ev", "v1", "/exchange/ev"),
            (
                "ramqp://h/v1/exchanges/ev/o.new",
                "v1",
                "/exchange/ev/o.new",
            ),
            (
                "ramqp://h/exchange/a%2Fb/k/1",
                "(default)",
                "/exchange/a%2Fb/k/1",
            ),
            ("ramqp://h/prod%2Feu/topic/eu.%23", "prod/eu", "/topic/eu.#"),
            ("ramqp://h/v1/topic/eu.#", "v1", "/topic/eu.#"),
            ("ramqp://h/v1/topic/#", "v1", "/topic/#"),
            ("ramqp://h/queue/orders?vhost=v2", "v2", "/queue/orders"),
            ("ramqp://h/v1/queue/orders?vhost=v1", "v1", "/queue/orders"),
            ("ramqp://h/v1?destination=/queue/q", "v1", "/queue/q"),
        ] {
            check(url("default", u), vhost, dest, u);
        }
        for bad in [
            "ramqp://h/v1/orders",
            "ramqp://h/v1/queue",
            "ramqp://h/v1/queue/",
            "ramqp://h/queue/",
            "ramqp://h/a/b/c",
            "ramqp://h/v1#x",
            "ramqp://h/v1/queue/orders?vhost=v2",
        ] {
            let e = url("default", bad).expect_err(bad);
            assert_eq!(exit_code(&e), 2, "{bad}: {e:#}");
        }
    }

    #[test]
    fn legacy_format() {
        for (u, dest) in [
            ("ramqp://h", "-"),
            ("ramqp://h/", "-"),
            ("ramqp://h/orders", "/orders"),
            ("ramqp://h/orders/eu", "/orders/eu"),
            ("ramqp://h/queue/orders", "/queue/orders"),
            ("ramqp://h/queues/orders", "/queue/queues/orders"),
            ("ramqp://h/topic/audit.#", "/topic/audit.#"),
        ] {
            check(url("legacy", u), "(default)", dest, u);
        }
        check(
            url("legacy", "ramqp://h/orders?vhost=v1"),
            "v1",
            "/orders",
            "vhost setting",
        );
        check(
            alias("legacy", "ramqp://h/queue", "p/orders"),
            "(default)",
            "/queue/orders",
            "alias",
        );
    }

    #[test]
    fn strict_format() {
        for (u, vhost, dest) in [
            ("ramqp://h", "(default)", "-"),
            ("ramqp://h/", "", "-"),
            ("ramqp://h/%2f", "/", "-"),
            ("ramqp://h/v%2fhost", "v/host", "-"),
            ("ramqp://h/queue?destination=/queue/q", "queue", "/queue/q"),
        ] {
            check(url("strict", u), vhost, dest, u);
        }
        for bad in ["ramqp://h/v1/queue/q", "ramqp://h/v1/", "ramqp://h/v1#x"] {
            let e = url("strict", bad).expect_err(bad);
            assert_eq!(exit_code(&e), 2, "{bad}: {e:#}");
        }
        check(alias("strict", "ramqp://h/v1", "p"), "v1", "-", "alias");
        assert!(alias("strict", "ramqp://h/v1", "p/queue/q").is_err());
    }

    #[test]
    fn the_path_after_an_alias_is_the_destination() {
        for (base, target, vhost, dest) in [
            ("ramqp://h/v1", "p", "v1", "-"),
            ("ramqp://h/v1", "p/", "v1", "-"),
            ("ramqp://h/v1", "p/queue/orders", "v1", "/queue/orders"),
            ("ramqp://h/v1/", "p/queue/orders", "v1", "/queue/orders"),
            ("ramqp://h", "p/queue/orders", "(default)", "/queue/orders"),
            ("ramqp://h", "p/orders", "(default)", "/queue/orders"),
            ("ramqp://h/v1", "p/orders", "v1", "/queue/orders"),
            ("ramqp://h/v1", "p/orders/eu", "v1", "/queue/orders/eu"),
            (
                "ramqp://h",
                "p/exchange/audit/eu.%23",
                "(default)",
                "/exchange/audit/eu.#",
            ),
            ("ramqp://h/v1", "p/topic/eu.#", "v1", "/topic/eu.#"),
            (
                "ramqp://h/v1/exchange/ev",
                "p/o.new",
                "v1",
                "/exchange/ev/o.new",
            ),
            ("ramqp://h/queue", "p/orders", "(default)", "/queue/orders"),
            ("ramqp://h/v1/queue", "p/orders", "v1", "/queue/orders"),
            ("ramqp://h/v1", "p/queue/q?vhost=v2", "v2", "/queue/q"),
        ] {
            check(
                alias("default", base, target),
                vhost,
                dest,
                &format!("{base} + {target}"),
            );
        }
    }

    #[test]
    fn the_command_line_wins_over_the_path() {
        let mut ep = Endpoint::parse("ramqp://h/v1/queue/q").unwrap();
        ep.set_prop("vhost", "v2");
        assert_eq!(read(&mut ep).unwrap(), ("v2".into(), "/queue/q".into()));
    }

    #[test]
    fn verify_none_is_refused() {
        assert!(url("default", "ramqps://h/v1?verify=verify_peer").is_ok());
        let e = url("strict", "ramqps://h/v1?verify=verify_none").unwrap_err();
        assert!(e.to_string().contains("--insecure"), "{e:#}");
    }
}
