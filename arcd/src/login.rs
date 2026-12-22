use crate::dirs::DataDirs;
use anyhow::{Context as _, Result};
use arc_core::provider::codex::auth::{
    DEFAULT_AUTH_ENDPOINT, DEVICE_CODE_TIMEOUT, request_device_code, wait_for_device_approval,
};
use arc_core::secrets::Secrets;

pub const CREDENTIAL: &str = "codex";

pub async fn codex(dirs: &DataDirs) -> Result<()> {
    dirs.create()
        .with_context(|| format!("preparing {}", dirs.root().display()))?;
    let secrets = Secrets::new(dirs.secrets());
    let http = reqwest::Client::new();

    let device = request_device_code(&http, DEFAULT_AUTH_ENDPOINT)
        .await
        .context("requesting a device code")?;
    println!("Open {} and enter the code:", device.verification_url);
    println!();
    println!("    {}", device.user_code);
    println!();
    println!(
        "Waiting for approval (the code expires in {} minutes)...",
        DEVICE_CODE_TIMEOUT.as_secs() / 60
    );

    let credential =
        wait_for_device_approval(&http, DEFAULT_AUTH_ENDPOINT, &device, DEVICE_CODE_TIMEOUT)
            .await
            .context("waiting for the device code to be approved")?;
    secrets
        .write(CREDENTIAL, &credential.to_json())
        .context("saving the Codex credential")?;
    println!(
        "Signed in. Credential saved to {}; restart arcd to use it.",
        secrets.path(CREDENTIAL).display()
    );
    Ok(())
}
