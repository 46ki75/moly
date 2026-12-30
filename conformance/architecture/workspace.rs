//! Repository dependency boundaries are part of the architectural contract.
use serde_json::{Value, json};
use std::{collections::BTreeSet, path::Path, process::Command};

#[test]
fn application_hosts_share_mpp_sdk_without_linking_executables()
-> Result<(), Box<dyn std::error::Error>> {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let output = Command::new(env!("CARGO"))
        .args([
            "metadata",
            "--locked",
            "--offline",
            "--no-deps",
            "--format-version",
            "1",
        ])
        .current_dir(root)
        .output()?;
    assert!(
        output.status.success(),
        "cargo metadata failed: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    let metadata: Value = serde_json::from_slice(&output.stdout)?;
    let packages = metadata["packages"].as_array().ok_or("missing packages")?;
    let names: BTreeSet<_> = packages.iter().filter_map(|p| p["name"].as_str()).collect();
    assert_eq!(
        names,
        BTreeSet::from([
            "moly",
            "moly-client",
            "moly-protocol",
            "moly-server",
            "moly-store",
            "moly-store-client",
            "moly-provider-client",
            "moly-provider-openai",
            "moly-provider-openai-codex"
        ])
    );
    for (role, expected) in [
        ("moly", vec!["moly-client", "moly-provider-client"]),
        ("moly-client", vec!["moly-protocol"]),
        (
            "moly-server",
            vec!["moly-protocol", "moly-provider-client", "moly-store-client"],
        ),
        ("moly-provider-client", vec!["moly-protocol"]),
        ("moly-store", vec!["moly-protocol"]),
        ("moly-store-client", vec!["moly-protocol"]),
        ("moly-provider-openai", vec!["moly-protocol"]),
        ("moly-provider-openai-codex", vec!["moly-protocol"]),
        ("moly-protocol", vec![]),
    ] {
        let package = packages
            .iter()
            .find(|p| p["name"] == role)
            .ok_or("missing role")?;
        let dependencies = package["dependencies"]
            .as_array()
            .ok_or("missing dependencies")?;
        let local: Vec<_> = dependencies
            .iter()
            .filter(|d| !d["path"].is_null())
            .filter_map(|d| d["name"].as_str())
            .collect();
        assert_eq!(
            local, expected,
            "{role} must preserve role boundaries, including test dependencies"
        );
        if role == "moly-server" {
            assert!(
                dependencies
                    .iter()
                    .any(|d| d["name"] == "moly-store-client" && d["kind"] == "dev"),
                "Store integration is confined to Agent Server conformance"
            );
        }
        let targets = package["targets"].as_array().ok_or("missing targets")?;
        let provider = matches!(role, "moly-provider-openai" | "moly-provider-openai-codex");
        if matches!(role, "moly" | "moly-server" | "moly-store") || provider {
            assert!(
                targets
                    .iter()
                    .any(|target| target["kind"] == json!(["bin"]) && target["name"] == role)
            );
            assert!(
                targets
                    .iter()
                    .all(|target| target["crate_types"] == json!(["bin"])),
                "application roles must stay binary-only"
            );
        } else {
            assert!(
                targets
                    .iter()
                    .any(|target| target["kind"] == json!(["lib"]))
            );
        }
        if !provider {
            assert!(
                !dependencies.iter().any(|d| matches!(
                    d["name"].as_str(),
                    Some(
                        "reqwest"
                            | "http"
                            | "hyper"
                            | "hyper-util"
                            | "h2"
                            | "ureq"
                            | "surf"
                            | "awc"
                            | "isahc"
                    )
                )),
                "model HTTP belongs behind the Provider protocol, not in Server or Client"
            );
        }
        if role == "moly-protocol" {
            assert!(
                !dependencies
                    .iter()
                    .any(|d| matches!(d["name"].as_str(), Some("tokio" | "interprocess"))),
                "protocol must not become a transport runtime"
            );
        }
    }
    Ok(())
}
