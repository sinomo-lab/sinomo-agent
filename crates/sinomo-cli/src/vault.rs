use sinomo_runtime::{
    api::vault::{Item, ItemRef, OperatorCommand, Recipient, SecretValue},
    cli_registry::{
        CliCommandError, CliCommandHandler, CliOptionSpec, CliCommandMatches, CliCommandPolicy,
        CliCommandSpec, CliParseError, CliPositionalSpec, CliValueSpec, DeclarativeCommandHandler,
    },
    core::Id,
    local::SinomoDataDir,
};
use std::collections::{BTreeMap, BTreeSet};

enum Command {
    Publish(ItemRef, Vec<Id>, bool),
    CancelPublication(ItemRef),
    Local(Box<Command>),
    DeviceUnlock,
    ConfigureUnlock {
        file: Option<std::path::PathBuf>,
        auto: bool,
    },
    DisableUnlock,
    RecoveryKey(std::path::PathBuf),
    Backup {
        file: std::path::PathBuf,
        recipient: String,
        refs: Vec<ItemRef>,
    },
    Restore {
        preview_only: bool,
        file: std::path::PathBuf,
        identity: std::path::PathBuf,
        destination: sinomo_client::vault::recovery::RestoreDestination,
    },
    SetField(ItemRef, String),
    ReplaceLogin(ItemRef),
    NewRecord(
        String,
        sinomo_runtime::api::vault::records::RecordKind,
        Vec<String>,
    ),
    Reveal(ItemRef, Option<String>),
    SetReveal(ItemRef, Id, bool),
    Recent(ItemRef),
    Reconcile(ItemRef, Id),
    ModuleApproval {
        module: String,
        artifact: String,
        recipient: Option<String>,
        previous: Option<String>,
    },
    RevokeModule(String),
    CutoverLocal(bool, Vec<sinomo_runtime::api::vault::ProviderBinding>),
    Cutover(Vec<sinomo_runtime::api::vault::ProviderBinding>),
    PrepareProvider {
        provider: String,
        account: String,
        source: String,
    },
    RetireFile {
        provider: String,
        account: String,
        legacy: bool,
        reference: ItemRef,
    },
    Init,
    Enroll,
    Unlock,
    Lock,
    Identity,
    List,
    WithdrawalDirectory,
    PrepareDevice(ItemRef, Id),
    DisableDevice(ItemRef),
    Withdraw(ItemRef, Id),
    Status(ItemRef),
    Rotate(ItemRef),
    Edit(ItemRef, sinomo_runtime::api::vault::ItemEdit),
    Put(String, Vec<String>),
    Grant(ItemRef, sinomo_runtime::api::vault::UseGrant),
    Delete(ItemRef),
    Sync(ItemRef, Id),
}

pub(super) fn handler() -> impl CliCommandHandler {
    DeclarativeCommandHandler::new("vault", CliCommandPolicy::local_capable(), spec, parse, run)
}

fn positional(name: &str) -> CliPositionalSpec {
    CliPositionalSpec::required(CliValueSpec::new(name, name))
}
fn spec() -> CliCommandSpec {
    let mut root=CliCommandSpec::new("vault", "manage encrypted cluster credentials on this node")
        .help_on_empty()
        .with_children([
            CliCommandSpec::new("publish","review and publish a local item to the current cluster")
                .with_positionals([positional("reference"),CliPositionalSpec::optional(CliValueSpec::new("additional-holder","NODE_ID")).repeatable()])
                .with_options([CliOptionSpec::flag("--preview","show the proposed publication without changing it")]),
            CliCommandSpec::new("cancel-publication","release an uncommitted publication after checking cluster authority").with_positionals([positional("reference")]),
            CliCommandSpec::new("device-unlock","unlock using the configured device or external key"),
            CliCommandSpec::new("configure-unlock","configure the OS key store or a private external key file").with_options([
                CliOptionSpec::value("--key-file","create a new external unlock file",CliValueSpec::new("path","ABSOLUTE_PATH")),
                CliOptionSpec::flag("--unattended","allow this node to unlock automatically at daemon start")]),
            CliCommandSpec::new("disable-unlock","withdraw OS or external-file unlock and keep passphrase access"),
            CliCommandSpec::new("recovery-key","create a separately held recovery identity and print its public recipient").with_positionals([positional("private-key-path")]),
            CliCommandSpec::new("backup","export selected owned items, or all owned items, to a new encrypted archive").with_positionals([
                positional("archive-path"),positional("public-recovery-recipient"),CliPositionalSpec::optional(CliValueSpec::new("item","VAULT_REFERENCE")).repeatable()]),
            CliCommandSpec::new("restore","review and restore a cluster archive on its approved node or import a legacy archive with --local").with_positionals([
                positional("archive-path"),positional("private-recovery-key-path"),CliPositionalSpec::optional(CliValueSpec::new("approved-destination-node","NODE_ID"))]).with_options([CliOptionSpec::flag("--preview","show the references and destination without restoring")]),
            CliCommandSpec::new("set-field","add or replace a private named field").with_positionals([positional("reference"),positional("field")]),
            CliCommandSpec::new("set-login","replace the username and password").with_positionals([positional("reference")]),
            CliCommandSpec::new("add-login","save a login for a protected billing endpoint").with_positionals([positional("label"),positional("https-endpoint")]),
            CliCommandSpec::new("add-note","save a private note").with_positionals([positional("label")]),
            CliCommandSpec::new("add-fields","save named private fields").with_positionals([positional("label"),positional("field").repeatable()]),
            CliCommandSpec::new("allow-reveal","authorize private human reveal on one current holder").with_positionals([positional("reference"),positional("node")]),
            CliCommandSpec::new("revoke-reveal","withdraw human reveal on one holder").with_positionals([positional("reference"),positional("node")]),
            CliCommandSpec::new("reveal","show one value on a private terminal").with_positionals([positional("reference")])
              .with_options([CliOptionSpec::value("--field","choose a named field, username, or password",CliValueSpec::new("name","FIELD"))]),
            CliCommandSpec::new("withdrawals","list this device's privately managed grants and replica permits"),
            CliCommandSpec::new("prepare-withdrawal-device","authorize an enrolled device to withdraw access to this item and deliver its private directory").with_positionals([positional("reference"),positional("node")]),
            CliCommandSpec::new("disable-withdrawal-device","withdraw this item's management delegation").with_positionals([positional("reference")]),
            CliCommandSpec::new("withdraw","withdraw the exact grant or replica permit shown in the private directory").with_positionals([positional("reference"),positional("permit")]),
            CliCommandSpec::new("reconcile","check a delegated operation receipt without repeating its submission").with_positionals([positional("reference"),positional("receipt")]),
            CliCommandSpec::new("recent","inspect recent credential operations on approved holders").with_positionals([positional("reference")]),
            CliCommandSpec::new("approve-module","authorize an exact active module image to create private credentials").with_positionals([positional("module"),positional("artifact-hash")])
                .with_options([CliOptionSpec::value("--isolated-recipient","public key held by the isolated module recipient",CliValueSpec::new("recipient","AGE_PUBLIC_KEY")), CliOptionSpec::value("--replace","extend the existing owner namespace to this approved replacement",CliValueSpec::new("previous","PREVIOUS_HASH"))]),
            CliCommandSpec::new("revoke-module","withdraw this node's vault access from a module image").with_positionals([positional("module")]),
            CliCommandSpec::new("bind-provider-file","verify and bind a prepared file credential, then retire its unchanged source once every dependent account is bound")
                .with_positionals([positional("provider"),positional("account"),positional("file-or-legacy-file"),positional("reference")]),
            CliCommandSpec::new("cutover-local-providers","publish verified local bindings and retire the selected original document")
                .with_positionals([positional("current-or-legacy"),CliPositionalSpec::optional(CliValueSpec::new("binding","PROVIDER/ACCOUNT=HOLDER/VAULT_REFERENCE")).repeatable()]),
            CliCommandSpec::new("cutover-providers","publish verified account bindings and require vault-aware Raft writers permanently")
                .with_positionals([CliPositionalSpec::optional(CliValueSpec::new("binding","PROVIDER/ACCOUNT=HOLDER/VAULT_REFERENCE")).repeatable()]),
            CliCommandSpec::new(
                "prepare-provider",
                "import the selected retained credential and verify its vault copy",
            )
            .with_positionals([
                positional("provider"),
                positional("account"),
                positional("source"),
            ]),
            CliCommandSpec::new("init", "initialize this node for the cluster vault"),
            CliCommandSpec::new(
                "enroll",
                "approve this node to hold credentials for its current cluster",
            ),
            CliCommandSpec::new(
                "identity",
                "show this enrolled node's public recipient information",
            ),
            CliCommandSpec::new("unlock", "unlock the local replica for approved operations"),
            CliCommandSpec::new("lock", "lock the local replica"),
            CliCommandSpec::new(
                "status",
                "show the synchronization and lock state of each replica",
            )
            .with_positionals([positional("reference")]),
            CliCommandSpec::new(
                "put",
                "store a private item on the approved recipients; enter its value at the terminal",
            )
            .with_positionals([
                positional("label"),
                CliPositionalSpec::optional(CliValueSpec::new(
                    "recipient",
                    "public JSON from vault identity",
                ))
                .repeatable(),
            ]),
            CliCommandSpec::new(
                "list",
                "list the items on this replica and review their grants",
            ),
            CliCommandSpec::new("approve", "approve a node as a replica of this item")
                .with_positionals([positional("reference"), positional("recipient")]),
            CliCommandSpec::new(
                "remove-replica",
                "withdraw a replica and rotate the item encryption key",
            )
            .with_positionals([positional("reference"), positional("node")]),
            CliCommandSpec::new("rename", "edit the item label")
                .with_positionals([positional("reference"), positional("label")]),
            CliCommandSpec::new("rotate", "replace the value from a protected terminal")
                .with_positionals([positional("reference")]),
            CliCommandSpec::new("revoke", "revoke an existing use grant")
                .with_options([CliOptionSpec::value(
                    "--operation",
                    "operation to authorize",
                    CliValueSpec::new("operation", "e.g. provider.openai.chat"),
                )])
                .with_positionals([
                    positional("reference"),
                    positional("source-node"),
                    positional("member-key"),
                    positional("workload"),
                    positional("endpoint"),
                ]),
            CliCommandSpec::new(
                "grant",
                "authorize an operation for a workload at its approved destination",
            )
            .with_options([CliOptionSpec::value(
                "--operation",
                "operation to authorize",
                CliValueSpec::new("operation", "e.g. provider.openai.chat"),
            ),CliOptionSpec::value("--lifetime","once, session or ongoing",CliValueSpec::new("lifetime","LIFETIME"))])
            .with_positionals([
                positional("reference"),
                positional("source-node"),
                positional("member-key"),
                positional("workload"),
                positional("endpoint"),
            ]),
            CliCommandSpec::new("delete", "revoke an item and remove its local ciphertext")
                .with_positionals([positional("reference")]),
            CliCommandSpec::new("sync", "synchronize an approved replica")
                .with_positionals([positional("reference"), positional("node")]),
        ]);
    for command in &mut root.children {
        if matches!(
            command.name.as_str(),
            "backup" | "restore"
        ) {
            command.options.push(CliOptionSpec::flag(
                "--local",
                "read a legacy local archive or back up items awaiting migration",
            ));
        }
    }
    root
}
fn parse(m: &CliCommandMatches) -> Result<Command, CliParseError> {
    let invalid = || CliParseError::Parse {
        detail: "invalid vault command or reference".into(),
    };
    let args = m.positionals();
    let reference = || ItemRef::parse(args.first().ok_or_else(invalid)?).ok_or_else(invalid);
    let command = match m.command_name() {
        "publish" => Command::Publish(
            reference()?,
            args[1..]
                .iter()
                .map(|s| Id::new(s).map_err(|_| invalid()))
                .collect::<Result<_, _>>()?,
            m.contains("--preview"),
        ),
        "cancel-publication" => Command::CancelPublication(reference()?),
        "withdrawals" => Command::WithdrawalDirectory,
        "prepare-withdrawal-device" => {
            Command::PrepareDevice(reference()?, args[1].parse().map_err(|_| invalid())?)
        }
        "disable-withdrawal-device" => Command::DisableDevice(reference()?),
        "withdraw" => Command::Withdraw(reference()?, args[1].parse().map_err(|_| invalid())?),
        "device-unlock" => Command::DeviceUnlock,
        "disable-unlock" => Command::DisableUnlock,
        "configure-unlock" => Command::ConfigureUnlock {
            file: m.value("--key-file").map(std::path::PathBuf::from),
            auto: m.contains("--unattended"),
        },
        "recovery-key" => Command::RecoveryKey(args.first().ok_or_else(invalid)?.into()),
        "backup" => Command::Backup {
            file: args.first().ok_or_else(invalid)?.into(),
            recipient: args.get(1).cloned().ok_or_else(invalid)?,
            refs: args
                .iter()
                .skip(2)
                .map(|s| ItemRef::parse(s).ok_or_else(invalid))
                .collect::<Result<_, _>>()?,
        },
        "restore" => Command::Restore {
            preview_only: m.contains("--preview"),
            file: args.first().ok_or_else(invalid)?.into(),
            identity: args.get(1).ok_or_else(invalid)?.into(),
            destination: match (m.contains("--local"),args.get(2)) {
                (true,None)=> sinomo_client::vault::recovery::RestoreDestination::Local,
                (false,Some(node))=> Id::new(node).map_err(|_|invalid())?.into(),
                _=>return Err(CliParseError::Parse{detail:"Cluster restore requires a destination node ID. Use --local without a node ID for a local archive.".into()}),
            },
        },
        "set-field" => Command::SetField(reference()?, args.get(1).cloned().ok_or_else(invalid)?),
        "set-login" => Command::ReplaceLogin(reference()?),
        "reveal" => Command::Reveal(reference()?, m.value("--field").map(str::to_owned)),
        "allow-reveal" | "revoke-reveal" => Command::SetReveal(
            reference()?,
            Id::new(&args[1]).map_err(|_| invalid())?,
            m.command_name() == "allow-reveal",
        ),
        "reconcile" => Command::Reconcile(reference()?, args[1].parse().map_err(|_| invalid())?),
        "recent" => Command::Recent(reference()?),
        "add-login" | "add-note" | "add-fields" => {
            use sinomo_runtime::api::vault::records::RecordKind;
            let label = args.first().cloned().ok_or_else(invalid)?;
            let kind = match m.command_name() {
                "add-login" => RecordKind::Login {
                    endpoint: args.get(1).cloned().ok_or_else(invalid)?,
                },
                "add-fields" => RecordKind::Fields,
                _ => RecordKind::Note,
            };
            Command::NewRecord(label, kind, args[1..].to_vec())
        }
        "approve-module" => Command::ModuleApproval {
            module: args.first().cloned().ok_or_else(invalid)?,
            artifact: args.get(1).cloned().ok_or_else(invalid)?,
            recipient: m.value("--isolated-recipient").map(str::to_owned),
            previous: m.value("--replace").map(str::to_owned),
        },
        "revoke-module" => Command::RevokeModule(args.first().cloned().ok_or_else(invalid)?),
        "cutover-providers" | "cutover-local-providers" => {
            let (local, values) = if m.command_name() == "cutover-local-providers" {
                (
                    Some(match args.first().map(String::as_str) {
                        Some("current") => false,
                        Some("legacy") => true,
                        _ => return Err(invalid()),
                    }),
                    &args[1..],
                )
            } else {
                (None, &args[..])
            };
            let bindings = values
                .iter()
                .map(|arg| {
                    let (account, target) = arg.split_once('=').ok_or_else(invalid)?;
                    let (provider, account) = account.split_once('/').ok_or_else(invalid)?;
                    let (holder, reference) = target.split_once('/').ok_or_else(invalid)?;
                    Ok(sinomo_runtime::api::vault::ProviderBinding {
                        provider: provider.into(),
                        account: account.into(),
                        holder: holder.parse().map_err(|_| invalid())?,
                        reference: ItemRef::parse(reference).ok_or_else(invalid)?,
                    })
                })
                .collect::<Result<_, CliParseError>>()?;
            match local {
                Some(legacy) => Command::CutoverLocal(legacy, bindings),
                None => Command::Cutover(bindings),
            }
        }
        "bind-provider-file" => {
            let [provider, account, source, reference] = args else {
                return Err(invalid());
            };
            if sinomo_runtime::api::vault::ApiKeyProvider::from_id(provider).is_none()
                && !matches!(sinomo_runtime::api::vault::RenewalProtocol::from_provider(provider),Some(p) if p!=sinomo_runtime::api::vault::RenewalProtocol::GoogleCloud)
            {
                return Err(invalid());
            }
            Command::RetireFile {
                provider: provider.clone(),
                account: sinomo_runtime::api::lm::normalize_provider_account_name(Some(account)),
                legacy: match source.as_str() {
                    "file" => false,
                    "legacy-file" => true,
                    _ => return Err(invalid()),
                },
                reference: ItemRef::parse(reference).ok_or_else(invalid)?,
            }
        }
        "prepare-provider" => Command::PrepareProvider {
            provider: if sinomo_runtime::api::vault::ApiKeyProvider::from_id(&args[0]).is_some()
                || sinomo_runtime::api::vault::RenewalProtocol::from_provider(&args[0]).is_some()
            {
                args[0].clone()
            } else {
                return Err(invalid());
            },
            account: args[1].clone(),
            source: match args[2].as_str() {
                "account" | "local-account" | "legacy-account" | "file" | "legacy-file"
                | "environment" => args[2].clone(),
                _ => {
                    return Err(CliParseError::Parse {
                        detail: "select account, file, legacy-file, or environment".into(),
                    });
                }
            },
        },
        "init" => Command::Init,
        "enroll" => Command::Enroll,
        "unlock" => Command::Unlock,
        "lock" => Command::Lock,
        "identity" => Command::Identity,
        "put" => Command::Put(
            args.first().ok_or_else(invalid)?.clone(),
            args[1..].to_vec(),
        ),
        "list" => Command::List,
        "status" => Command::Status(reference()?),
        "rotate" => Command::Rotate(reference()?),
        "rename" => Command::Edit(
            reference()?,
            sinomo_runtime::api::vault::ItemEdit::Rename(args[1].clone()),
        ),
        "remove-replica" => Command::Edit(
            reference()?,
            sinomo_runtime::api::vault::ItemEdit::Remove {
                node: args[1].parse().map_err(|_| invalid())?,
            },
        ),
        "approve" => {
            let (node, recipient) = serde_json::from_str(&args[1]).map_err(|_| invalid())?;
            Command::Edit(
                reference()?,
                sinomo_runtime::api::vault::ItemEdit::Approve { node, recipient },
            )
        }
        "revoke" | "grant" => {
            let grant = sinomo_runtime::api::vault::UseGrant {
                lifetime: sinomo_runtime::api::vault::records::GrantLifetime::from_choice(
                    m.value("--lifetime").unwrap_or("ongoing"),
                )
                .ok_or_else(invalid)?,
                source: sinomo_runtime::api::vault::GrantSource::node(args[1].parse().map_err(|_| invalid())?, args[2].clone()),
                workload: args[3].clone(),
                destination: args[4].clone(),
                operation: m
                    .value("--operation")
                    .unwrap_or("provider.deepseek.chat")
                    .into(),
            };
            if m.command_name() == "grant" {
                Command::Grant(reference()?, grant)
            } else {
                Command::Edit(
                    reference()?,
                    sinomo_runtime::api::vault::ItemEdit::Revoke(grant),
                )
            }
        }
        "delete" => Command::Delete(reference()?),
        "sync" => Command::Sync(
            reference()?,
            args.get(1)
                .ok_or_else(invalid)?
                .parse()
                .map_err(|_| invalid())?,
        ),
        _ => return Err(invalid()),
    };
    Ok(if m.contains("--local") {
        Command::Local(Box::new(command))
    } else {
        command
    })
}

pub(super) fn prompt(message: &str) -> Result<SecretValue, CliCommandError> {
    rpassword::prompt_password(message)
        .map(SecretValue::new)
        .map_err(|_| CliCommandError::new("a protected terminal is required"))
}

pub(super) fn operator_passphrase(data: &SinomoDataDir) -> Result<SecretValue, CliCommandError> {
    if sinomo_client::vault::requires_passphrase(data).map_err(CliCommandError::new)? {
        prompt("Vault passphrase: ")
    } else {
        Ok(SecretValue::new(String::new()))
    }
}

fn run(command: Command) -> Result<(), CliCommandError> {
    let data =
        SinomoDataDir::from_env_or_home().map_err(|e| CliCommandError::new(e.to_string()))?;
    if let Command::RecoveryKey(path) = &command {
        let public = sinomo_client::vault::recovery::create_recovery_identity(&data, path)
            .map_err(CliCommandError::new)?;
        println!("{public}");
        return Ok(());
    }
    if matches!(command, Command::DeviceUnlock) {
        sinomo_client::vault::platform::unlock(&data).map_err(CliCommandError::new)?;
        println!("Vault unlocked.");
        return Ok(());
    }
    let passphrase = operator_passphrase(&data)?;
    let (command, local) = match command {
        Command::Local(inner) => (*inner, true),
        other => (other, false),
    };
    let action = match command {
        Command::Local(_) => unreachable!(),
        Command::RecoveryKey(_) | Command::DeviceUnlock => unreachable!(),
        Command::ConfigureUnlock { file, auto } => {
            sinomo_client::vault::platform::configure(&data, passphrase, file.as_deref(), auto)
                .map_err(CliCommandError::new)?;
            println!("Unlock method verified and enabled.");
            return Ok(());
        }
        Command::DisableUnlock => {
            sinomo_client::vault::platform::disable(&data, passphrase)
                .map_err(CliCommandError::new)?;
            println!("Unlock method disabled.");
            return Ok(());
        }
        Command::Backup {
            file,
            recipient,
            refs,
        } => {
            use sinomo_client::vault::recovery;
            let export = if local {
                recovery::backup_local
            } else {
                recovery::backup
            };
            export(&data, passphrase, &file, recipient, refs).map_err(CliCommandError::new)?;
            println!("Encrypted backup written.");
            return Ok(());
        }
        Command::Restore {
            file,
            identity,
            destination,
            preview_only,
        } => {
            use sinomo_client::vault::recovery;
            let key = recovery::read_identity(&data, &identity).map_err(CliCommandError::new)?;
            let preview = recovery::preview_restore(
                &data,
                SecretValue::new(passphrase.expose_secret().into()),
                &file,
                key,
                destination.clone(),
            )
            .map_err(CliCommandError::new)?;
            if preview_only {
                write_restore_preview(&mut std::io::stdout().lock(), &preview, local)?;
                return Ok(());
            }
            write_restore_preview(&mut private_terminal()?, &preview, local)?;
            if preview.items.iter().all(|item| item.already_restored) {
                for item in preview.items {
                    println!("{} -> {}", item.source.encode(), item.replacement.encode());
                }
                return Ok(());
            }
            if prompt("Type RESTORE to approve: ")?.expose_secret() != "RESTORE" {
                println!("Restore cancelled.");
                return Ok(());
            }
            let key = recovery::read_identity(&data, &identity).map_err(CliCommandError::new)?;
            let reply = recovery::confirm_restore(
                &data,
                passphrase,
                &file,
                key,
                destination,
                preview.review,
            )
            .map_err(CliCommandError::new)?;
            for (prior, new) in reply.restored {
                println!("{} -> {}", prior.encode(), new.encode());
            }
            return Ok(());
        }

        Command::CancelPublication(reference) => OperatorCommand::CancelPublication { reference },
        Command::Publish(reference, additional_holders, preview) => {
            use std::io::Write;
            let review = sinomo_client::vault::manage(
                &data,
                SecretValue::new(passphrase.expose_secret().into()),
                OperatorCommand::PreviewPublication {
                    reference,
                    additional_holders,
                },
            )
            .map_err(CliCommandError::new)?
            .publication
            .ok_or_else(|| CliCommandError::new("Missing publication review"))?;
            let mut out = private_terminal()?;
            writeln!(
                out,
                "Item {} · {} · revision {}\nCluster {}",
                serde_json::to_string(&review.label)
                    .map_err(|_| CliCommandError::new("Invalid label"))?,
                review.reference.encode(),
                review.revision,
                review.cluster
            )
            .map_err(|e| CliCommandError::new(e.to_string()))?;
            for (node, holder) in &review.holders {
                writeln!(out, "Holder {node} · {}", holder.wrapping_key)
                    .map_err(|e| CliCommandError::new(e.to_string()))?;
            }
            if preview || prompt("Type PUBLISH to approve: ")?.expose_secret() != "PUBLISH" {
                return Ok(());
            }
            OperatorCommand::PublishLocal { review }
        }
        Command::SetField(reference, name) => OperatorCommand::Edit {
            reference,
            change: sinomo_runtime::api::vault::ItemEdit::SetField {
                name,
                value: prompt("Private field value: ")?,
            },
        },
        Command::ReplaceLogin(reference) => OperatorCommand::Edit {
            reference,
            change: sinomo_runtime::api::vault::ItemEdit::ReplaceLogin(
                sinomo_runtime::api::vault::records::LoginValue {
                    username: prompt("Username: ")?,
                    password: prompt("Password: ")?,
                },
            ),
        },
        Command::Reveal(reference, Some(field)) => {
            OperatorCommand::RevealField { reference, field }
        }
        Command::Reveal(reference, None) => OperatorCommand::Reveal { reference },
        Command::SetReveal(reference, node, allow) => {
            let reply = sinomo_client::vault::manage(
                &data,
                SecretValue::new(passphrase.expose_secret().into()),
                OperatorCommand::Library,
            )
            .map_err(CliCommandError::new)?;
            let item = reply
                .items
                .iter()
                .find(|i| i.reference == reference && i.owned_here && i.holders.contains(&node))
                .ok_or_else(|| {
                    CliCommandError::new("Choose a current holder on the item owner.")
                })?;
            OperatorCommand::SetReveal {
                reference,
                node,
                revision: item.revision,
                allow,
            }
        }
        Command::Reconcile(reference, receipt) => {
            OperatorCommand::ReconcileRecord { reference, receipt }
        }
        Command::Recent(reference) => OperatorCommand::Recent { reference },
        Command::NewRecord(label, kind, names) => {
            use sinomo_runtime::api::vault::records::{RecordKind, LoginValue, PrivateFields};
            let value = match &kind {
                RecordKind::Note => prompt("Private note: ")?,
                RecordKind::Login { .. } => SecretValue::new(
                    serde_json::to_string(&LoginValue {
                        username: prompt("Username: ")?,
                        password: prompt("Password: ")?,
                    })
                    .map_err(|_| CliCommandError::new("Invalid login"))?,
                ),
                RecordKind::Fields => {
                    let mut fields = PrivateFields::new();
                    for name in names {
                        if !sinomo_runtime::api::vault::records::valid_field(&name)
                            || fields.contains_key(&name)
                        {
                            return Err(CliCommandError::new(
                                "Field names must be unique and use letters, numbers, underscores or hyphens.",
                            ));
                        }
                        let value = prompt(&format!("{name}: "))?;
                        fields.insert(name, value);
                    }
                    SecretValue::new(
                        serde_json::to_string(&fields)
                            .map_err(|_| CliCommandError::new("Invalid private fields"))?,
                    )
                }
            };
            OperatorCommand::Create {
                item: Item {
                    record: Some(kind),
                    module_owner: None,
                    renewal: None,
                    label,
                    value,
                    grants: Default::default(),
                },
                recipients: Default::default(),
            }
        }

        Command::RetireFile {
            provider,
            account,
            legacy,
            reference,
        } => {
            let retired = sinomo_lm::vault::files::bind_and_retire(
                &data,
                &provider,
                legacy,
                &reference,
                |expected| {
                    sinomo_client::vault::manage(
                        &data,
                        passphrase,
                        OperatorCommand::BindRetainedProvider {
                            provider: provider.clone(),
                            account,
                            reference: reference.clone(),
                            legacy,
                            expected,
                        },
                    )
                    .map(|r| r.may_retire_source)
                },
            )
            .map_err(CliCommandError::new)?;
            println!(
                "{}",
                if retired {
                    "Provider binding published and selected source retired."
                } else {
                    "Binding published. Other accounts still require the retained source."
                }
            );
            return Ok(());
        }
        Command::ModuleApproval {
            module,
            artifact,
            recipient,
            previous,
        } => OperatorCommand::ApproveModule {
            module,
            artifact,
            recipient,
            previous,
        },
        Command::RevokeModule(module) => OperatorCommand::RevokeModule { module },
        Command::PrepareProvider {
            provider,
            account,
            source,
        } => prepare_provider(&data, &passphrase, provider, &account, &source)?,
        Command::CutoverLocal(legacy, bindings) => {
            OperatorCommand::CutoverLocalProviders { legacy, bindings }
        }
        Command::Cutover(bindings) => OperatorCommand::CutoverProviders { bindings },
        Command::Init => OperatorCommand::Identity,
        Command::Enroll => OperatorCommand::Enroll,
        Command::Unlock => OperatorCommand::Unlock,
        Command::Lock => OperatorCommand::Lock,
        Command::Identity => OperatorCommand::Identity,
        Command::WithdrawalDirectory => OperatorCommand::WithdrawalDirectory,
        Command::PrepareDevice(reference, node) => {
            let reply = sinomo_client::vault::manage(
                &data,
                SecretValue::new(passphrase.expose_secret().into()),
                OperatorCommand::CheckEnrollment { node: node.clone() },
            )
            .map_err(CliCommandError::new)?;
            if reply.node.as_ref() != Some(&node) {
                return Err(CliCommandError::new("Enrollment changed"));
            }
            OperatorCommand::PrepareWithdrawalDevice {
                reference,
                node,
                recipient: reply
                    .recipient
                    .ok_or_else(|| CliCommandError::new("Missing signed enrollment"))?,
            }
        }
        Command::DisableDevice(reference) => OperatorCommand::DisableWithdrawalDevice { reference },
        Command::Withdraw(reference, permit) => {
            OperatorCommand::WithdrawPermit { reference, permit }
        }
        Command::List => OperatorCommand::List,
        Command::Status(reference) => OperatorCommand::PlacementStatus { reference },
        Command::Rotate(reference) => OperatorCommand::Edit {
            reference,
            change: sinomo_runtime::api::vault::ItemEdit::Rotate(prompt("New private value: ")?),
        },
        Command::Edit(reference, change) => OperatorCommand::Edit { reference, change },
        Command::Grant(reference, grant) => OperatorCommand::Grant { reference, grant },
        Command::Delete(reference) => OperatorCommand::Delete { reference },
        Command::Sync(reference, target) => OperatorCommand::Sync { reference, target },
        Command::Put(label, recipients) => {
            let mut approved = BTreeMap::new();
            for encoded in recipients {
                let (node, recipient): (Id, Recipient) =
                    serde_json::from_str(&encoded).map_err(|_| {
                        CliCommandError::new("expected a public recipient from vault identity")
                    })?;
                if approved.insert(node, recipient).is_some() {
                    return Err(CliCommandError::new("duplicate recipient node"));
                }
            }
            let value = prompt("Private value: ")?;
            OperatorCommand::Create {
                item: Item {
                    record: None,
                    module_owner: None,
                    renewal: None,
                    label,
                    value,
                    grants: BTreeSet::new(),
                },
                recipients: approved,
            }
        }
    };
    let directory = matches!(action, OperatorCommand::WithdrawalDirectory);
    let status = match &action {
        OperatorCommand::PlacementStatus { reference } => Some(reference.encode()),
        _ => None,
    };
    let list = matches!(action, OperatorCommand::List);
    let recent = matches!(action, OperatorCommand::Recent { .. });
    let reply =
        sinomo_client::vault::manage(&data, passphrase, action).map_err(CliCommandError::new)?;
    if let Some(receipt) = reply.record_receipt {
        println!(
            "{}",
            serde_json::to_string_pretty(&receipt)
                .map_err(|_| CliCommandError::new("Invalid record receipt."))?
        );
        return Ok(());
    }
    if let Some(value) = reply.revealed {
        return show_private(value);
    }
    if recent {
        println!("{}",serde_json::to_string_pretty(&serde_json::json!({"events":reply.recent,"unavailable_nodes":reply.missing_audit_nodes})).map_err(|_|CliCommandError::new("Invalid vault audit"))?);
        return Ok(());
    }
    if directory {
        let rows = reply
            .directories
            .iter()
            .map(|d| {
                serde_json::json!({
                    "reference":d.reference.encode(),
                    "label":d.label,
                    "revision":d.revision,
                    "awaiting_descriptions":d.undescribed_grants,
                    "withdrawal_device":d.manager,
                    "grants":d.grants,
                    "replicas":d.replicas
                })
            })
            .collect::<Vec<_>>();
        println!(
            "{}",
            serde_json::to_string_pretty(&rows)
                .map_err(|_| CliCommandError::new("Invalid withdrawal directory"))?
        );
        return Ok(());
    }
    if let Some(reference) = status {
        if !reply.cleanup.is_empty()
            && let Ok((config, _)) = sinomo_lm::vault::provider_configuration(&data)
        {
            let accounts = config
                .accounts
                .iter()
                .filter(|a| a.credential_ref.as_ref() == Some(&reference))
                .map(|a| format!("{} ({})", a.provider, a.account))
                .collect::<Vec<_>>();
            if !accounts.is_empty() {
                println!(
                    "If the device was lost, review upstream credential rotation and session revocation for {}.",
                    accounts.join(", ")
                );
            }
        }
        if reply.rekey_pending {
            println!("Access removed. Re-encryption pending.");
        }
        for row in reply.cleanup {
            println!(
                "{} · through revision {} · {}",
                row.removal.node,
                row.removal.through,
                if row.confirmed {
                    "cleanup confirmed"
                } else {
                    "cleanup pending"
                }
            );
        }

        for (node, status) in reply.replicas {
            println!(
                "{node} {}",
                match status {
                    sinomo_runtime::api::vault::ReplicaState::Current(_) => "current",
                    sinomo_runtime::api::vault::ReplicaState::Pending => "pending",
                    sinomo_runtime::api::vault::ReplicaState::Locked => "locked",
                    sinomo_runtime::api::vault::ReplicaState::Unavailable => "unavailable",
                }
            );
        }
    } else if list {
        println!(
            "{}",
            serde_json::to_string_pretty(&reply.items)
                .map_err(|_| CliCommandError::new("invalid vault item list"))?
        );
    } else if let Some(reference) = reply.reference {
        println!("{}", reference.encode());
    } else if let (Some(node), Some(recipient)) = (reply.node, reply.recipient) {
        println!(
            "{}",
            serde_json::to_string(&(node, recipient))
                .map_err(|_| CliCommandError::new("invalid vault recipient"))?
        );
    }
    Ok(())
}

fn prepare_provider(
    data: &SinomoDataDir,
    passphrase: &SecretValue,
    provider: String,
    account: &str,
    source: &str,
) -> Result<OperatorCommand, CliCommandError> {
    use sinomo_runtime::api::vault::{ProviderImportLocation, ProviderImportSource};
    let fail = |e: super::CliError| CliCommandError::new(e.to_string());
    let config = if matches!(source, "local-account" | "legacy-account") {
        let path = if source == "legacy-account" {
            data.root().join("config/models.json")
        } else {
            sinomo_lm::model_config_definition()
                .map_err(|e| CliCommandError::new(e.to_string()))?
                .local_path(data)
        };
        let raw = sinomo_runtime::core::storage::durable_file::read_optional_object_file_bytes(
            &path,
            16 * 1024 * 1024,
        )
        .map_err(|_| CliCommandError::new("Cannot inspect retained account settings."))?
        .ok_or_else(|| CliCommandError::new("No retained account settings."))?;
        let v: serde_json::Value = serde_json::from_slice(&raw)
            .map_err(|_| CliCommandError::new("Invalid retained account settings."))?;
        serde_json::from_value(if v.get("key").is_some() {
            v.get("value")
                .cloned()
                .ok_or_else(|| CliCommandError::new("Invalid retained configuration"))?
        } else {
            v
        })
        .map_err(|_| CliCommandError::new("Invalid retained accounts."))?
    } else {
        super::load_model_config_for_node(data).map_err(fail)?.0
    };
    let account_name = sinomo_lm::normalize_provider_account_name(Some(account));
    let existing = config
        .accounts
        .iter()
        .find(|a| a.provider == provider.as_str() && a.account == account_name);
    if existing.is_some_and(|a| a.credential_ref.is_some()) {
        return Err(CliCommandError::new("account already has a vault binding"));
    }
    let (value, location) = match source {
        "account" | "local-account" | "legacy-account" => {
            let key = existing
                .and_then(|a| a.api_key.as_ref())
                .filter(|v| !v.is_empty())
                .ok_or_else(|| CliCommandError::new("account has no retained inline credential"))?;
            let location = if source == "account" && super::model_config_uses_cluster(data) {
                ProviderImportLocation::ClusterAccount
            } else if source == "legacy-account" {
                ProviderImportLocation::LegacyLocalAccount
            } else {
                ProviderImportLocation::LocalAccount
            };
            (SecretValue::new(key.clone()), location)
        }
        "environment" => {
            let (key, _) =
                sinomo_lm::provider_api_key_from_env(provider.as_str()).ok_or_else(|| {
                    CliCommandError::new(
                        "No credential is set in this provider's supported environment variables.",
                    )
                })?;
            (SecretValue::new(key), ProviderImportLocation::Environment)
        }
        "file" | "legacy-file" => {
            let legacy = source == "legacy-file";
            let key =
                sinomo_lm::vault::files::read_selected(data, &provider, legacy).map_err(|_| {
                    CliCommandError::new("selected provider file has no readable credential")
                })?;
            (
                key,
                if legacy {
                    ProviderImportLocation::LegacyCredentialFile
                } else {
                    ProviderImportLocation::CredentialFile
                },
            )
        }
        _ => return Err(CliCommandError::new("invalid import source")),
    };
    let identity = sinomo_client::vault::manage(
        data,
        SecretValue::new(passphrase.expose_secret().to_owned()),
        OperatorCommand::Identity,
    )
    .map_err(CliCommandError::new)?;
    let node = identity
        .node
        .ok_or_else(|| CliCommandError::new("enroll the local vault first"))?;
    let recipient = identity
        .recipient
        .ok_or_else(|| CliCommandError::new("missing enrolled key"))?;
    let model = sinomo_lm::effective_model_name(
        &provider,
        existing
            .and_then(|a| a.default_model.as_deref())
            .unwrap_or(sinomo_lm::PROVIDER_DEFAULT_MODEL),
    );
    let renewal = sinomo_runtime::api::vault::RenewalProtocol::from_provider(&provider);
    let grants = if let Some(p) = renewal {
        let base = existing
            .and_then(|a| a.api_base_url.clone())
            .map(Ok)
            .unwrap_or_else(|| sinomo_lm::vault::oauth_base(p))
            .map_err(|_| CliCommandError::new("Unsupported OAuth issuer."))?;
        sinomo_runtime::api::vault::provider_use_grants(
            &node,
            &recipient.member_key,
            sinomo_lm::vault::oauth_grants(p, &base, &model),
        )
    } else {
        let p = sinomo_runtime::api::vault::ApiKeyProvider::from_id(&provider)
            .ok_or_else(|| CliCommandError::new("Unsupported provider."))?;
        let base = existing
            .and_then(|a| a.api_base_url.clone())
            .unwrap_or_else(|| sinomo_lm::vault::api_key_provider_base(p));
        sinomo_lm::vault::account_grants(p, &base, &model, &node, &recipient.member_key)
    };
    Ok(OperatorCommand::ImportProvider {
        source: ProviderImportSource {
            provider: provider.as_str().into(),
            account: account_name.clone(),
            location,
        },
        item: Item {
            record: None,
            module_owner: None,
            renewal,
            label: format!("{} {account_name}", provider.as_str()),
            value,
            grants,
        },
        recipients: [(node, recipient)].into(),
    })
}

fn private_terminal() -> Result<std::fs::File, CliCommandError> {
    let terminal = if cfg!(windows) { "CONOUT$" } else { "/dev/tty" };
    std::fs::OpenOptions::new()
        .write(true)
        .open(terminal)
        .map_err(|_| CliCommandError::new("An interactive terminal is required."))
}

fn write_restore_preview(
    out: &mut impl std::io::Write,
    preview: &sinomo_runtime::api::vault::RestorePreview,
    local: bool,
) -> Result<(), CliCommandError> {
    let mut write = || -> std::io::Result<()> {
        writeln!(out, "Restore preview for node {}", preview.node)?;
        for item in &preview.items {
            writeln!(
                out,
                "{} {:?}\n  {} -> {}",
                if item.already_restored {
                    "Already restored"
                } else if local {
                    "Copy"
                } else {
                    "Retire"
                },
                item.label,
                item.source.encode(),
                item.replacement.encode()
            )?;
        }
        if preview.items.iter().any(|item| !item.already_restored) {
            if local {
                writeln!(
                    out,
                    "New cluster items will be held on this node with no use grants."
                )?;
            } else {
                writeln!(
                    out,
                    "New replacements are held on this node with no use grants."
                )?;
            }
        }
        out.flush()
    };
    write().map_err(|_| CliCommandError::new("Cannot display the restore preview."))
}

fn show_private(value: SecretValue) -> Result<(), CliCommandError> {
    use crossterm::{
        event::{self, Event, KeyCode, KeyModifiers},
        terminal,
    };
    use std::{
        io::Write,
        time::{Duration, Instant},
    };
    struct Screen(std::fs::File);
    impl Drop for Screen {
        fn drop(&mut self) {
            let _ = self
                .0
                .write_all(b"\x1b[2J\x1b[?1004l\x1b[?1049l")
                .and_then(|_| self.0.flush());
            let _ = crossterm::terminal::disable_raw_mode();
        }
    }

    let out = private_terminal()?;
    terminal::enable_raw_mode()
        .map_err(|_| CliCommandError::new("A private interactive terminal is required."))?;
    let mut screen = Screen(out);
    let displayed = zeroize::Zeroizing::new(
        serde_json::to_string(value.expose_secret())
            .map_err(|_| CliCommandError::new("Invalid private value."))?,
    );
    let display = || CliCommandError::new("Cannot display the private value.");
    write!(
        screen.0,
        "\x1b[?1049h\x1b[?1004h\x1b[2J{}\r\nPress Enter to hide. This value closes in 30 seconds.",
        displayed.as_str()
    )
    .and_then(|_| screen.0.flush())
    .map_err(|_| display())?;
    let deadline = Instant::now() + Duration::from_secs(30);
    while let Some(remaining) = deadline.checked_duration_since(Instant::now()) {
        if !event::poll(remaining).map_err(|_| display())? {
            break;
        }
        match event::read().map_err(|_| display())? {
            Event::FocusLost => break,
            Event::Key(k)
                if matches!(k.code, KeyCode::Enter | KeyCode::Esc)
                    || (k.code == KeyCode::Char('c')
                        && k.modifiers.contains(KeyModifiers::CONTROL)) =>
            {
                break;
            }
            _ => (),
        }
    }
    Ok(())
}

#[cfg(test)]
mod migration_cli_tests {
    use super::*;
    #[test]
    fn retained_file_binding_parses_both_key_and_subscription_accounts() {
        let reference = ItemRef {
            item: Id::generate(),
            owner_key: [4; 32],
        };
        for (provider, source, expected) in
            [("openai", "file", false), ("claude", "legacy-file", true)]
        {
            let args = vec![
                "bind-provider-file".into(),
                provider.into(),
                "work".into(),
                source.into(),
                reference.encode(),
            ];
            let command =
                sinomo_runtime::cli_registry::parse_command_args(spec(), &args, parse).unwrap();
            assert!(
                matches!(command,Command::RetireFile{reference:r,legacy,..} if r==reference && legacy==expected)
            );
        }
    }
}
