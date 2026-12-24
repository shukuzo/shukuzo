//! Chain specification, peer identity and authority key commands.

use std::fs;
use std::io::{self, Write};
use std::os::unix::fs::OpenOptionsExt as _;
use std::path::{Path, PathBuf};

use sc_network::config::{NodeKeyConfig, Secret, ed25519};
use sc_service::config::KeystoreConfig;
use sc_service::{Error, KeystoreContainer};
use sp_core::crypto::{ExposeSecret as _, KeyTypeId, SecretString, Zeroize as _};

use crate::cli::options::{Kind, Misuse, Reader, Token, UsageError};
use crate::cli::{Keystore, Location, NodeKey};
use crate::service;

#[derive(Debug)]
pub enum Scheme {
    Sr25519,
    Ed25519,
    Ecdsa,
}

#[derive(Debug)]
pub enum Destination {
    Network,
    File(PathBuf),
    Output,
}

#[derive(Debug)]
pub enum Action {
    Build { raw: bool, bootnode: bool, node_key: NodeKey },
    Generate { destination: Destination, binary: bool },
    Insert { scheme: Scheme, uri: SecretString, key: KeyTypeId, keystore: Keystore },
    Purge { yes: bool },
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum KeyCommand {
    Insert,
    GenerateNodeKey,
}

#[derive(Default)]
pub(crate) struct Arguments {
    raw: Option<()>,
    disable: Option<()>,
    yes: Option<()>,
    command: Option<KeyCommand>,
    file: Option<PathBuf>,
    default_base: Option<()>,
    binary: Option<()>,
    scheme: Option<Scheme>,
    uri: Option<SecretString>,
    key: Option<KeyTypeId>,
}

impl Arguments {
    pub(crate) fn insert(&self) -> bool {
        self.command == Some(KeyCommand::Insert)
    }

    pub(crate) fn read<'arguments>(
        &mut self,
        reader: &mut Reader<'arguments>,
        token: &Token<'arguments>,
        kind: Kind,
    ) -> Result<bool, UsageError> {
        let (name, inline) = match *token {
            Token::Positional(word) if kind == Kind::Key && self.command.is_none() => {
                self.command = match word.to_str() {
                    Some("insert") => Some(KeyCommand::Insert),
                    Some("generate-node-key") => Some(KeyCommand::GenerateNodeKey),
                    _ => return Ok(false),
                };
                return Ok(true);
            }
            Token::Long { name, value } => (name, value),
            Token::Short { letter: 'y', value } if kind == Kind::Purge => {
                reader.flag("-y", value)?;
                reader.once(&mut self.yes, "-y", ())?;
                return Ok(true);
            }
            Token::Short { letter: _, value: _ } | Token::Positional(_) => return Ok(false),
        };
        let option = format!("--{name}");
        let flag = match (kind, self.command, name) {
            (Kind::Build, _, "raw") => &mut self.raw,
            (Kind::Build, _, "disable-default-bootnode") => &mut self.disable,
            (Kind::Key, Some(KeyCommand::GenerateNodeKey), "bin") => &mut self.binary,
            (Kind::Key, Some(KeyCommand::GenerateNodeKey), "default-base-path") => {
                &mut self.default_base
            }
            (Kind::Key, Some(KeyCommand::GenerateNodeKey), "file") => {
                let path = PathBuf::from(reader.value(&option, inline)?);
                reader.once(&mut self.file, &option, path)?;
                return Ok(true);
            }
            (Kind::Key, Some(KeyCommand::Insert), _) => {
                return self.authority(reader, &option, inline);
            }
            _ => return Ok(false),
        };
        reader.flag(&option, inline)?;
        reader.once(flag, &option, ())?;
        Ok(true)
    }

    pub(crate) fn action(
        self,
        reader: &Reader<'_>,
        kind: Kind,
        base: Option<&Path>,
        node_key: NodeKey,
        keystore: Keystore,
    ) -> Result<Action, UsageError> {
        if kind == Kind::Build {
            return Ok(Action::Build {
                node_key,
                raw: self.raw.is_some(),
                bootnode: self.disable.is_none(),
            });
        }
        if kind == Kind::Purge {
            return Ok(Action::Purge { yes: self.yes.is_some() });
        }
        if self.insert() {
            let Some(scheme) = self.scheme else {
                return Err(reader.misuse(Misuse::Missing("--scheme")));
            };
            let Some(uri) = self.uri else { return Err(reader.misuse(Misuse::Missing("--suri"))) };
            let Some(key) = self.key else {
                return Err(reader.misuse(Misuse::Missing("--key-type")));
            };
            return Ok(Action::Insert { scheme, uri, key, keystore });
        }
        if self.command.is_none() {
            return Err(reader.misuse(Misuse::Missing("insert or generate-node-key")));
        }
        let base = base.is_some();
        let destination = match (base, self.default_base, self.file) {
            (true, Some(()), _) => {
                return Err(reader.misuse(Misuse::Conflict {
                    first: "--base-path",
                    second: "--default-base-path",
                }));
            }
            (true, None, Some(_)) | (false, Some(()), Some(_)) => {
                return Err(reader.misuse(Misuse::Conflict {
                    first: if base { "--base-path" } else { "--default-base-path" },
                    second: "--file",
                }));
            }
            (true, None, None) | (false, Some(()), None) => Destination::Network,
            (false, None, Some(path)) => Destination::File(path),
            (false, None, None) => Destination::Output,
        };
        Ok(Action::Generate { destination, binary: self.binary.is_some() })
    }

    fn authority<'arguments>(
        &mut self,
        reader: &mut Reader<'arguments>,
        option: &str,
        inline: Option<&'arguments str>,
    ) -> Result<bool, UsageError> {
        match option {
            "--scheme" => {
                let value = reader.string(option, inline)?;
                let scheme = match value.to_ascii_lowercase().as_str() {
                    "sr25519" => Scheme::Sr25519,
                    "ed25519" => Scheme::Ed25519,
                    "ecdsa" => Scheme::Ecdsa,
                    _ => {
                        return Err(reader.invalid(
                            option,
                            value.as_ref(),
                            "Sr25519, Ed25519 or Ecdsa",
                        ));
                    }
                };
                reader.once(&mut self.scheme, option, scheme)?;
            }
            "--suri" => {
                let value = reader.string(option, inline)?;
                reader.once(&mut self.uri, option, SecretString::new(String::from(value)))?;
            }
            "--key-type" => {
                let value = reader.string(option, inline)?;
                let Ok(key) = KeyTypeId::try_from(value) else {
                    return Err(reader.invalid(option, value.as_ref(), "a four-byte key type"));
                };
                reader.once(&mut self.key, option, key)?;
            }
            _ => return Ok(false),
        }
        Ok(true)
    }
}

impl Action {
    /// Runs a maintenance command against the service's configured paths.
    pub fn run(
        &self,
        location: &Location,
        handle: tokio::runtime::Handle,
        wasm: Option<&std::ffi::OsStr>,
        input: &mut dyn io::Read,
        errors: &mut dyn Write,
        output: &mut dyn Write,
    ) -> Result<(), Box<Error>> {
        match self {
            Self::Build { raw, bootnode, node_key } => {
                let mut run = location.run();
                run.node_key = node_key.clone();
                let (config, document) = run.load(handle, wasm).map_err(application)?;
                let peer = if *bootnode && config.chain_spec.boot_nodes().is_empty() {
                    if matches!(node_key, NodeKey::Default) {
                        service::data_path(config.base_path.path(), &config.data_path)
                            .map_err(Error::from)?;
                    }
                    let key =
                        config.network.node_key.clone().into_keypair().map_err(Error::from)?;
                    Some(format!(
                        "/ip4/127.0.0.1/tcp/{}/p2p/{}",
                        crate::cli::P2P_PORT,
                        key.public().to_peer_id()
                    ))
                } else {
                    None
                };
                let executor = if *raw {
                    Some(service::executor(&config.executor, None).map_err(application)?)
                } else {
                    None
                };
                document.write(executor.as_ref(), peer, output).map_err(application)?;
            }
            Self::Insert { scheme, uri, key, keystore } => {
                insert(location, keystore, *key, uri, scheme)?;
            }
            Self::Generate { destination, binary } => {
                let key = ed25519::SecretKey::generate();
                let mut bytes = if *binary {
                    Vec::from(key.to_bytes())
                } else {
                    hex::encode(key.to_bytes()).into_bytes()
                };
                write_key(location, destination, &bytes, output)?;
                bytes.zeroize();
                let pair = NodeKeyConfig::Ed25519(Secret::Input(key))
                    .into_keypair()
                    .map_err(Error::from)?;
                writeln!(errors, "{}", pair.public().to_peer_id()).map_err(Error::from)?;
            }
            Self::Purge { yes } => {
                let data = location.data_path().map_err(application)?;
                purge(&data, if *yes { None } else { Some(input) }, output)?;
            }
        }
        Ok(())
    }
}

fn insert(
    location: &Location,
    keystore: &Keystore,
    key: KeyTypeId,
    uri: &SecretString,
    scheme: &Scheme,
) -> Result<(), Box<Error>> {
    let (path, password) = crate::cli::keystore(keystore, || {
        Ok(location.data_path()?.join(crate::cli::KEYSTORE_DIRECTORY))
    })
    .map_err(application)?;
    let secret_password = password.as_ref().map(|value| value.expose_secret().as_str());
    let file = Path::new(uri.expose_secret());
    let source;
    let secret = if file.is_file() {
        source = crate::cli::read_password(file).map_err(application)?;
        source.expose_secret().trim_end_matches(['\r', '\n'])
    } else {
        uri.expose_secret().as_str()
    };
    let public = match scheme {
        Scheme::Sr25519 => public::<sp_core::sr25519::Pair>(secret, secret_password)?,
        Scheme::Ed25519 => public::<sp_core::ed25519::Pair>(secret, secret_password)?,
        Scheme::Ecdsa => public::<sp_core::ecdsa::Pair>(secret, secret_password)?,
    };
    KeystoreContainer::new(&KeystoreConfig::Path { path, password })?
        .keystore()
        .insert(key, secret, &public)
        .map_err(|()| Error::from("keystore refused the key"))?;
    Ok(())
}

fn public<P: sp_core::Pair>(uri: &str, password: Option<&str>) -> Result<Vec<u8>, Box<Error>> {
    let pair = P::from_string(uri, password).map_err(application)?;
    Ok(Vec::from(pair.public().as_ref()))
}

fn application<E: core::error::Error + Send + Sync + 'static>(error: E) -> Box<Error> {
    Box::new(Error::Application(Box::new(error)))
}

fn write_key(
    location: &Location,
    destination: &Destination,
    bytes: &[u8],
    output: &mut dyn Write,
) -> Result<(), Box<Error>> {
    let mut options = fs::OpenOptions::new();
    let _ = options.write(true).mode(0o600);
    let mut file = match destination {
        Destination::Output => {
            output.write_all(bytes).map_err(Error::from)?;
            return Ok(());
        }
        Destination::File(path) => options.create(true).truncate(true).open(path),
        Destination::Network => {
            let directory =
                location.data_path().map_err(application)?.join(crate::cli::NETWORK_DIRECTORY);
            fs::create_dir_all(&directory).map_err(Error::from)?;
            options.create_new(true).open(directory.join(crate::cli::NODE_KEY_FILE))
        }
    }
    .map_err(Error::from)?;
    file.write_all(bytes).map_err(Error::from)?;
    Ok(())
}

fn purge(
    data: &Path,
    input: Option<&mut dyn io::Read>,
    output: &mut dyn Write,
) -> Result<(), Box<Error>> {
    let path = service::store_directory(data);
    let history = crate::history::directory(data);
    if let Some(input) = input {
        write!(output, "Remove {} and {}? [y/N] ", path.display(), history.display())
            .map_err(Error::from)?;
        output.flush().map_err(Error::from)?;
        let mut answer = [0];
        if input.read(&mut answer).map_err(Error::from)? == 0
            || !answer[0].eq_ignore_ascii_case(&b'y')
        {
            writeln!(output, "Aborted").map_err(Error::from)?;
            return Ok(());
        }
    }
    let lock = match fs::File::open(&path) {
        Ok(file) => {
            file.try_lock().map_err(|error| match error {
                fs::TryLockError::WouldBlock => {
                    Error::from("the store is in use by a running node")
                }
                fs::TryLockError::Error(error) => Error::from(error),
            })?;
            Some(file)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(Box::new(Error::from(error))),
    };
    let removed = match fs::remove_dir_all(&history) {
        Ok(()) => true,
        Err(error) if error.kind() == io::ErrorKind::NotFound => false,
        Err(error) => return Err(Box::new(Error::from(error))),
    };
    if lock.is_some() {
        fs::remove_dir_all(&path).map_err(Error::from)?;
        writeln!(output, "{} removed.", path.display()).map_err(Error::from)?;
    } else {
        writeln!(output, "{} did not exist.", path.display()).map_err(Error::from)?;
    }
    if removed {
        writeln!(output, "{} removed.", history.display()).map_err(Error::from)?;
    }
    Ok(())
}
