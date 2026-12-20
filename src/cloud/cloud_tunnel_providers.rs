//! Registered SSH tunnel providers and their trusted hostnames.
use p_999k::old_names::file;
use serde_json::Value;
use std::path::Path;
use tokio::process::Command;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Provider {
    pub(crate) name: &'static str,
    domain_suffix: &'static str,
    destination: &'static str,
    identity_file: &'static str,
    known_hosts_file: &'static str,
}

impl Provider {
    pub(super) const TUNNL: Self = Self {
        name: "tunnl",
        domain_suffix: ".tunnl.gg",
        destination: "stable@proxy.tunnl.gg",
        identity_file: "999k-cloud-tunnel-ed25519",
        known_hosts_file: "999k-cloud-tunnel-known_hosts",
    };

    pub(crate) fn named(name: &str) -> Option<Self> {
        [Self::TUNNL]
            .into_iter()
            .find(|provider| provider.name == name)
    }

    pub(crate) fn check_local_files(self, home: &Path) -> Result<(), &'static str> {
        for name in [self.identity_file, self.known_hosts_file] {
            p_999k::private_file::open_private_file(&file(home, name))
                .map_err(|_| "unsafe_private_path")?;
        }
        Ok(())
    }

    pub(crate) fn stable_origin(self, value: &Value) -> Result<Option<String>, &'static str> {
        if value["event"] != "tunnel" {
            return Ok(None);
        }
        let raw = value["url"]
            .as_str()
            .ok_or("unexpected_stable_url")?
            .trim_end_matches('/');
        self.parse_origin(raw).ok_or("unexpected_stable_url")?;
        if value["stable"] != true {
            return Err("unexpected_stable_url");
        }
        Ok(Some(raw.to_owned()))
    }

    pub(super) fn parse_origin(self, raw: &str) -> Option<url::Url> {
        let url = url::Url::parse(raw).ok()?;
        (url.scheme() == "https"
            && url
                .host_str()
                .is_some_and(|host| host.ends_with(self.domain_suffix))
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none()
            && url.path() == "/"
            && url.port().is_none())
        .then_some(url)
    }

    pub(crate) fn ssh_command(self, home: &Path, port: u16) -> Command {
        let mut command = Command::new("/usr/bin/ssh");
        command
            .args(["-F", "/dev/null", "-n", "-T", "-i"])
            .arg(file(home, self.identity_file));
        command.arg("-o").arg(format!(
            "UserKnownHostsFile={}",
            file(home, self.known_hosts_file).display()
        ));
        for option in [
            "GlobalKnownHostsFile=/dev/null",
            "StrictHostKeyChecking=yes",
            "HostKeyAlgorithms=ssh-ed25519",
            "IdentityAgent=none",
            "IdentitiesOnly=yes",
            "PubkeyAuthentication=yes",
            "PasswordAuthentication=no",
            "KbdInteractiveAuthentication=no",
            "GSSAPIAuthentication=no",
            "HostbasedAuthentication=no",
            "PreferredAuthentications=publickey",
            "BatchMode=yes",
            "ExitOnForwardFailure=yes",
            "ConnectTimeout=15",
            "ServerAliveInterval=30",
            "ServerAliveCountMax=3",
            "LogLevel=ERROR",
        ] {
            command.args(["-o", option]);
        }
        command.args([
            "-R",
            &format!("80:127.0.0.1:{port}"),
            self.destination,
            &format!("host=127.0.0.1:{port}"),
            "output=json",
        ]);
        command
    }
}

#[cfg(test)]
mod tests {
    use super::{super::handoff_origin, Provider};
    use serde_json::{Value, json};
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
        path::{Path, PathBuf},
    };

    // Each row: queue, SSH identity and pinned host keys, in one spelling of a home.
    const CURRENT: [&str; 3] = [
        "999k-cloud-queue.sqlite3",
        "999k-cloud-tunnel-ed25519",
        "999k-cloud-tunnel-known_hosts",
    ];
    const LEGACY: [&str; 3] = [
        "pigeonmq-cloud-queue.sqlite3",
        "pigeonmq-cloud-tunnel-ed25519",
        "pigeonmq-cloud-tunnel-known_hosts",
    ];

    fn mode(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    fn private(path: &Path) {
        fs::write(path, "synthetic").unwrap();
        mode(path, 0o600);
    }

    fn home(names: &[&str]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        mode(dir.path(), 0o700);
        for name in names {
            private(&dir.path().join(name));
        }
        dir
    }

    fn entries(home: &Path) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(home)
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    // Build the command and read its two input paths. Nothing is spawned.
    fn ssh_inputs(home: &Path) -> [PathBuf; 2] {
        let command = Provider::TUNNL.ssh_command(home, 1);
        let args: Vec<_> = command
            .as_std()
            .get_args()
            .map(|arg| arg.to_str().unwrap())
            .collect();
        let identity = args.iter().position(|arg| *arg == "-i").unwrap() + 1;
        let known_hosts = args
            .iter()
            .find_map(|arg| arg.strip_prefix("UserKnownHostsFile="))
            .unwrap();
        [args[identity].into(), known_hosts.into()]
    }

    #[test]
    fn recovery_loop_tunnel_preflight_follows_the_home_spelling() {
        for (names, other) in [(CURRENT, LEGACY), (LEGACY, CURRENT)] {
            let dir = home(&names);
            let inputs = [dir.path().join(names[1]), dir.path().join(names[2])];
            let sibling = home(&names);
            let check = || Provider::TUNNL.check_local_files(dir.path());
            let refused_twice = || {
                let before = entries(dir.path());
                for _ in 0..2 {
                    assert_eq!(check(), Err("unsafe_private_path"), "{names:?}");
                }
                assert_eq!(entries(dir.path()), before);
            };
            let recovered_twice = || {
                for _ in 0..2 {
                    assert_eq!(check(), Ok(()), "{names:?}");
                }
                assert_eq!(ssh_inputs(dir.path()), inputs);
            };
            recovered_twice();

            for input in &inputs {
                // An interrupted copy left the input under a partial name.
                let partial = input.with_extension("partial");
                fs::rename(input, &partial).unwrap();
                refused_twice();
                // The other spelling is not a fallback: the queue still decides.
                let decoy = dir.path().join(if input == &inputs[0] {
                    other[1]
                } else {
                    other[2]
                });
                private(&decoy);
                refused_twice();
                fs::remove_file(&decoy).unwrap();
                fs::rename(&partial, input).unwrap();
                recovered_twice();

                mode(input, 0o640);
                refused_twice();
                mode(input, 0o600);

                let linked = input.with_extension("linked");
                fs::hard_link(input, &linked).unwrap();
                refused_twice();
                fs::remove_file(&linked).unwrap();

                fs::rename(input, &partial).unwrap();
                symlink(&partial, input).unwrap();
                refused_twice();
                fs::remove_file(input).unwrap();
                fs::create_dir(input).unwrap();
                refused_twice();
                fs::remove_dir(input).unwrap();
                fs::rename(&partial, input).unwrap();
                recovered_twice();
            }

            mode(dir.path(), 0o750);
            refused_twice();
            mode(dir.path(), 0o700);
            recovered_twice();

            assert_eq!(entries(sibling.path()), entries(dir.path()));
            assert_eq!(Provider::TUNNL.check_local_files(sibling.path()), Ok(()));
            for name in names {
                let path = sibling.path().join(name);
                assert_eq!(fs::read_to_string(&path).unwrap(), "synthetic");
                assert_eq!(
                    fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                    0o600
                );
            }
        }
    }

    #[test]
    fn handoff_requires_a_connected_registered_provider_and_its_origin() {
        let mut state = json!({"state":"local_ready","tunnel":"externally_managed","public_origin_source":"configured","public_origin":"https://fixture.tunnl.gg/","remote_verified":false});
        assert_eq!(handoff_origin(&state), None);

        state["state"] = json!("connected");
        state["tunnel"] = json!("connected");
        assert_eq!(handoff_origin(&state), None);

        state
            .as_object_mut()
            .unwrap()
            .remove("public_origin_source");
        let expected = Some("https://fixture.tunnl.gg".into());
        // Before provider identity was persisted, tunnl was the only built-in provider.
        assert_eq!(handoff_origin(&state), expected);

        for invalid in [json!("external"), json!("unregistered"), Value::Null] {
            state["tunnel_provider"] = invalid;
            assert_eq!(handoff_origin(&state), None);
        }
        state["tunnel_provider"] = json!("tunnl");
        assert_eq!(handoff_origin(&state), expected);
        state["public_origin"] = json!("https://p999k.example/");
        assert_eq!(handoff_origin(&state), None);
    }
}
